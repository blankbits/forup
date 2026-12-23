"""Run control plane for starting, monitoring, pausing, resuming, and deleting ingest runs.

Stores lock-free run state under `<FORUP_STORAGE_URI>/_meta/_runs/<run_id>/`:
- `run.json`                 Run specification, CLI command, control flag (`run|pause|cancel`),
                             execution handle (Cloud Run execution name or local PID), status.
- `shards/shard-NNNN.json`   Per-shard progress counters, current file/phase, and recent events.

Execution backends:
- `cloud_run`: Cloud Run Jobs v2 REST API (native ADC via `google.auth.default()`).
- `local`:     Detached subprocess running `python -m massive_ingest.cli ingest ...`.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import uuid
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol

from massive_ingest.config import DEFAULT_DATASETS, PipelineConfig, RunControlConfig
from massive_ingest.storage import StorageBackend, create_storage_backend
from massive_ingest.universe import (
    normalize_symbols,
    normalize_universe_names,
    parse_dates_spec,
)

logger = logging.getLogger(__name__)

RUNS_PREFIX = "_meta/_runs"
_MAX_RECENT_EVENTS = 25
_MAX_MERGED_EVENTS = 60
_RUN_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{3,63}$")

ACTIVE_STATUSES = frozenset({"queued", "running", "pausing"})
RESUMABLE_STATUSES = frozenset({"paused", "failed", "cancelled"})


def _utc_now() -> str:
    return dt.datetime.now(dt.UTC).isoformat()


def run_dir_prefix(run_id: str) -> str:
    return f"{RUNS_PREFIX}/{run_id}"


def run_record_path(run_id: str) -> str:
    return f"{RUNS_PREFIX}/{run_id}/run.json"


def shard_prefix(run_id: str) -> str:
    return f"{RUNS_PREFIX}/{run_id}/shards/"


def shard_progress_path(run_id: str, shard_index: int) -> str:
    return f"{RUNS_PREFIX}/{run_id}/shards/shard-{shard_index:04d}.json"


def validate_run_id(run_id: str) -> str:
    cleaned = run_id.strip().lower()
    if not _RUN_ID_RE.match(cleaned):
        raise ValueError(f"Invalid run_id {run_id!r}")
    return cleaned


def generate_run_id() -> str:
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%d-%H%M%S")
    return f"run-{stamp}-{uuid.uuid4().hex[:6]}"


@dataclass(frozen=True)
class RunSpec:
    datasets: tuple[str, ...]
    universes: tuple[str, ...] = ()
    symbols: tuple[str, ...] = ()
    dates: tuple[str, ...] = ()
    start_date: str | None = None
    end_date: str | None = None
    tasks: int = 1
    workers: int = 1
    force: bool = False
    keep_bronze: bool = False
    carry_forward_latest: bool = True
    dry_run: bool = False
    name: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "datasets": list(self.datasets),
            "universes": list(self.universes),
            "symbols": list(self.symbols),
            "dates": list(self.dates),
            "start_date": self.start_date,
            "end_date": self.end_date,
            "tasks": self.tasks,
            "workers": self.workers,
            "force": self.force,
            "keep_bronze": self.keep_bronze,
            "carry_forward_latest": self.carry_forward_latest,
            "dry_run": self.dry_run,
            "name": self.name,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunSpec:
        return cls(
            datasets=tuple(str(x) for x in (data.get("datasets") or DEFAULT_DATASETS)),
            universes=tuple(str(x) for x in (data.get("universes") or ())),
            symbols=tuple(str(x) for x in (data.get("symbols") or ())),
            dates=tuple(str(x) for x in (data.get("dates") or ())),
            start_date=str(data["start_date"]) if data.get("start_date") else None,
            end_date=str(data["end_date"]) if data.get("end_date") else None,
            tasks=max(1, int(data.get("tasks", 1))),
            workers=max(1, int(data.get("workers", 1))),
            force=bool(data.get("force", False)),
            keep_bronze=bool(data.get("keep_bronze", False)),
            carry_forward_latest=bool(data.get("carry_forward_latest", True)),
            dry_run=bool(data.get("dry_run", False)),
            name=str(data.get("name") or ""),
        )


def validate_and_normalize_spec(spec: RunSpec) -> RunSpec:
    datasets = tuple(dict.fromkeys(d.strip("/") for d in spec.datasets if d.strip()))
    if not datasets:
        raise ValueError("Select at least one dataset to ingest.")

    universes = normalize_universe_names(spec.universes)
    symbols = normalize_symbols(spec.symbols)

    start_d = dt.date.fromisoformat(spec.start_date) if spec.start_date else None
    end_d = dt.date.fromisoformat(spec.end_date) if spec.end_date else None
    min_d, max_d, explicit = parse_dates_spec(spec.dates or None, start=start_d, end=end_d)

    explicit_iso = tuple(d.isoformat() for d in sorted(explicit)) if explicit is not None else ()
    start_iso = min_d.isoformat()
    end_iso = max_d.isoformat()

    tasks = max(1, min(int(spec.tasks), 100))
    workers = max(1, min(int(spec.workers), 16))
    name = spec.name.strip()[:120]

    return RunSpec(
        datasets=datasets,
        universes=universes,
        symbols=symbols,
        dates=explicit_iso,
        start_date=start_iso,
        end_date=end_iso,
        tasks=tasks,
        workers=workers,
        force=bool(spec.force),
        keep_bronze=bool(spec.keep_bronze),
        carry_forward_latest=bool(spec.carry_forward_latest),
        dry_run=bool(spec.dry_run),
        name=name,
    )


def build_ingest_cli_args(spec: RunSpec, *, run_id: str, generation: int) -> list[str]:
    """Build exact `massive-ingest ingest ...` CLI arguments for a run."""
    args: list[str] = ["ingest", "--run-id", run_id, "--generation", str(generation)]

    if spec.dates:
        args.extend(["--dates", *spec.dates])
    elif spec.start_date and spec.end_date:
        args.extend(["--start", spec.start_date, "--end", spec.end_date])

    if spec.universes and spec.symbols:
        args.extend(["--universes", *spec.universes, "--symbols", *spec.symbols])
    elif spec.universes:
        args.extend(["--universes", *spec.universes])
    elif spec.symbols:
        args.extend(["--symbols", *spec.symbols])
    else:
        args.extend(["--universes", "all"])

    args.extend(["--datasets", *spec.datasets])

    if spec.workers > 1:
        args.extend(["--workers", str(spec.workers)])
    if not spec.carry_forward_latest:
        args.append("--no-carry-forward")
    if spec.force:
        args.append("--force")
    if spec.keep_bronze:
        args.append("--keep-bronze")
    if spec.dry_run:
        args.append("--dry-run")

    return args


def format_cli_command(cli_args: Sequence[str], *, tasks: int = 1) -> str:
    prefix = ["massive-ingest"]
    if tasks > 1:
        prefix.append(f"# ({tasks} Cloud Run tasks)")
        return f"massive-ingest {shlex.join(cli_args)}  # tasks={tasks}"
    return f"massive-ingest {shlex.join(cli_args)}"


@dataclass
class RunRecord:
    run_id: str
    name: str
    status: str
    control: str
    generation: int
    created_at_utc: str
    updated_at_utc: str
    spec: RunSpec
    cli_command: str
    backend: str
    started_at_utc: str | None = None
    finished_at_utc: str | None = None
    execution_name: str | None = None
    pid: int | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "name": self.name,
            "status": self.status,
            "control": self.control,
            "generation": self.generation,
            "created_at_utc": self.created_at_utc,
            "updated_at_utc": self.updated_at_utc,
            "started_at_utc": self.started_at_utc,
            "finished_at_utc": self.finished_at_utc,
            "spec": self.spec.to_dict(),
            "cli_command": self.cli_command,
            "backend": self.backend,
            "execution_name": self.execution_name,
            "pid": self.pid,
            "error": self.error,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunRecord:
        return cls(
            run_id=str(data["run_id"]),
            name=str(data.get("name") or ""),
            status=str(data.get("status") or "queued"),
            control=str(data.get("control") or "run"),
            generation=int(data.get("generation", 1)),
            created_at_utc=str(data.get("created_at_utc") or _utc_now()),
            updated_at_utc=str(data.get("updated_at_utc") or _utc_now()),
            started_at_utc=data.get("started_at_utc"),
            finished_at_utc=data.get("finished_at_utc"),
            spec=RunSpec.from_dict(data.get("spec") or {}),
            cli_command=str(data.get("cli_command") or ""),
            backend=str(data.get("backend") or "local"),
            execution_name=data.get("execution_name"),
            pid=int(data["pid"]) if data.get("pid") is not None else None,
            error=data.get("error"),
        )


@dataclass
class ShardProgress:
    shard_index: int
    shard_count: int
    generation: int
    status: str = "running"
    discovered: int = 0
    pending_total: int = 0
    planned: int = 0
    ingested: int = 0
    skipped: int = 0
    failed: int = 0
    rows: int = 0
    silver_bytes: int = 0
    current_dataset: str | None = None
    current_date: str | None = None
    current_phase: str | None = None
    recent_events: list[dict[str, Any]] = field(default_factory=list)
    updated_at_utc: str = field(default_factory=_utc_now)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ShardProgress:
        return cls(
            shard_index=int(data.get("shard_index", 0)),
            shard_count=int(data.get("shard_count", 1)),
            generation=int(data.get("generation", 1)),
            status=str(data.get("status") or "running"),
            discovered=int(data.get("discovered", 0)),
            pending_total=int(data.get("pending_total", 0)),
            planned=int(data.get("planned", 0)),
            ingested=int(data.get("ingested", 0)),
            skipped=int(data.get("skipped", 0)),
            failed=int(data.get("failed", 0)),
            rows=int(data.get("rows", 0)),
            silver_bytes=int(data.get("silver_bytes", 0)),
            current_dataset=data.get("current_dataset"),
            current_date=data.get("current_date"),
            current_phase=data.get("current_phase"),
            recent_events=list(data.get("recent_events") or []),
            updated_at_utc=str(data.get("updated_at_utc") or _utc_now()),
            error=data.get("error"),
        )


class RunShardTracker:
    """Thread-safe per-shard heartbeat writer & cooperative pause/cancel reader."""

    def __init__(
        self,
        storage: StorageBackend,
        run_id: str,
        *,
        shard_index: int,
        shard_count: int,
        generation: int = 1,
    ) -> None:
        self._storage = storage
        self.run_id = validate_run_id(run_id)
        self._lock = threading.Lock()
        self._deleted = False
        self.progress = ShardProgress(
            shard_index=shard_index,
            shard_count=shard_count,
            generation=generation,
            status="planning",
        )
        if not self._storage.exists(run_record_path(self.run_id)):
            self._deleted = True
            return
        self._flush_locked()

    def _flush_locked(self) -> None:
        if self._deleted:
            return
        self.progress.updated_at_utc = _utc_now()
        try:
            self._storage.write_text(
                shard_progress_path(self.run_id, self.progress.shard_index),
                json.dumps(self.progress.to_dict(), indent=2) + "\n",
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed writing shard progress for %s: %s", self.run_id, exc)

    def _append_event_locked(
        self,
        *,
        dataset: str,
        trading_date: str,
        action: str,
        detail: str = "",
        rows: int | None = None,
        silver_bytes: int | None = None,
    ) -> None:
        event: dict[str, Any] = {
            "ts": _utc_now(),
            "shard": self.progress.shard_index,
            "dataset": dataset,
            "date": trading_date,
            "action": action,
            "detail": detail,
        }
        if rows is not None:
            event["rows"] = rows
        if silver_bytes is not None:
            event["silver_bytes"] = silver_bytes
        self.progress.recent_events.insert(0, event)
        if len(self.progress.recent_events) > _MAX_RECENT_EVENTS:
            del self.progress.recent_events[_MAX_RECENT_EVENTS:]

    def check_control(self) -> str:
        """Read cooperative control flag (`run`, `pause`, or `cancel`) from `run.json`."""
        if self._deleted:
            return "cancel"
        try:
            raw = self._storage.read_text(run_record_path(self.run_id))
            if not raw:
                self._deleted = True
                return "cancel"
            payload = json.loads(raw)
            remote_gen = int(payload.get("generation") or 1)
            if remote_gen > self.progress.generation:
                self._deleted = True
                return "cancel"
            control = str(payload.get("control") or "run").strip().lower()
            if control == "cancel":
                return "cancel"
            return control if control in {"run", "pause"} else "run"
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed reading run control for %s: %s", self.run_id, exc)
            return "run"

    def set_plan(
        self,
        *,
        discovered: int,
        pending_total: int,
        planned: int,
        skipped: int,
    ) -> None:
        with self._lock:
            self.progress.discovered = discovered
            self.progress.pending_total = pending_total
            self.progress.planned = planned
            self.progress.skipped = skipped
            self.progress.status = "running" if planned > 0 else "completed"
            self.progress.current_phase = "starting" if planned > 0 else "done"
            self._flush_locked()

    def set_phase(self, dataset: str, trading_date: str, phase: str) -> None:
        with self._lock:
            self.progress.status = "running"
            self.progress.current_dataset = dataset
            self.progress.current_date = trading_date
            self.progress.current_phase = phase
            self._flush_locked()

    def record_ingested(
        self,
        *,
        dataset: str,
        trading_date: str,
        reason: str,
        rows: int,
        silver_bytes: int,
    ) -> None:
        with self._lock:
            self.progress.ingested += 1
            self.progress.rows += rows
            self.progress.silver_bytes += silver_bytes
            self._append_event_locked(
                dataset=dataset,
                trading_date=trading_date,
                action="ingested",
                detail=reason,
                rows=rows,
                silver_bytes=silver_bytes,
            )
            self._flush_locked()

    def record_failed(self, *, dataset: str, trading_date: str, error: str) -> None:
        with self._lock:
            self.progress.failed += 1
            self.progress.error = error[:300]
            self._append_event_locked(
                dataset=dataset,
                trading_date=trading_date,
                action="failed",
                detail=error[:200],
            )
            self._flush_locked()

    def record_retry(self, *, dataset: str, trading_date: str, attempt: int) -> None:
        with self._lock:
            self._append_event_locked(
                dataset=dataset,
                trading_date=trading_date,
                action="retry",
                detail=f"end-of-run retry #{attempt}",
            )
            self._flush_locked()

    def finish(self, *, status: str, error: str | None = None) -> None:
        with self._lock:
            self.progress.status = status
            self.progress.current_phase = status
            self.progress.current_dataset = None
            self.progress.current_date = None
            if error:
                self.progress.error = error[:300]
            self._flush_locked()


@dataclass(frozen=True)
class LaunchResult:
    execution_name: str | None = None
    pid: int | None = None


@dataclass(frozen=True)
class BackendStatus:
    state: str  # "running" | "succeeded" | "failed" | "cancelled" | "unknown"
    error: str | None = None


class ExecutionBackend(Protocol):
    name: str

    def launch(
        self,
        cli_args: list[str],
        *,
        tasks: int,
        run_id: str,
    ) -> LaunchResult: ...

    def get_status(
        self,
        *,
        execution_name: str | None,
        pid: int | None,
    ) -> BackendStatus: ...

    def cancel(
        self,
        *,
        execution_name: str | None,
        pid: int | None,
    ) -> None: ...


class CloudRunJobBackend:
    """Cloud Run Jobs v2 REST client using native ADC (`google.auth.default()`)."""

    name = "cloud_run"

    def __init__(self, project_id: str, region: str, job_name: str) -> None:
        self._project_id = project_id
        self._region = region
        self._job_name = job_name
        self._session: Any | None = None

    def _get_session(self) -> Any:
        if self._session is None:
            import google.auth  # type: ignore[import-untyped]
            from google.auth.transport.requests import (  # type: ignore[import-untyped]
                AuthorizedSession,
            )

            creds, _ = google.auth.default(
                scopes=["https://www.googleapis.com/auth/cloud-platform"]
            )
            self._session = AuthorizedSession(creds)
        return self._session

    def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
        del run_id
        url = (
            f"https://run.googleapis.com/v2/projects/{self._project_id}"
            f"/locations/{self._region}/jobs/{self._job_name}:run"
        )
        body = {
            "overrides": {
                "taskCount": max(1, int(tasks)),
                "containerOverrides": [{"args": cli_args}],
            }
        }
        resp = self._get_session().post(url, json=body, timeout=30)
        if resp.status_code >= 400:
            raise RuntimeError(
                f"Cloud Run Jobs API launch failed ({resp.status_code}): {resp.text[:500]}"
            )
        data = resp.json()
        # LRO response contains metadata.name or response.name for the execution.
        exec_name = (
            (data.get("metadata") or {}).get("name")
            or (data.get("response") or {}).get("name")
            or data.get("name")
        )
        if exec_name and "/executions/" not in exec_name:
            exec_name = None
        return LaunchResult(execution_name=str(exec_name) if exec_name else None)

    def get_status(
        self,
        *,
        execution_name: str | None,
        pid: int | None,
    ) -> BackendStatus:
        del pid
        if not execution_name:
            return BackendStatus(state="unknown")
        url = f"https://run.googleapis.com/v2/{execution_name.lstrip('/')}"
        resp = self._get_session().get(url, timeout=15)
        if resp.status_code == 404:
            return BackendStatus(state="unknown")
        if resp.status_code >= 400:
            return BackendStatus(
                state="unknown",
                error=f"status check HTTP {resp.status_code}",
            )
        data = resp.json()
        if data.get("cancelledCount", 0) > 0:
            return BackendStatus(state="cancelled")
        if data.get("completionTime"):
            failed = int(data.get("failedCount") or 0)
            if failed > 0:
                return BackendStatus(state="failed", error=f"{failed} task(s) failed")
            return BackendStatus(state="succeeded")
        if data.get("runningCount", 0) > 0 or not data.get("completionTime"):
            return BackendStatus(state="running")
        return BackendStatus(state="unknown")

    def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
        del pid
        if not execution_name:
            return
        url = f"https://run.googleapis.com/v2/{execution_name.lstrip('/')}:cancel"
        try:
            resp = self._get_session().post(url, json={}, timeout=20)
            if resp.status_code >= 400 and resp.status_code not in {404, 409}:
                logger.warning(
                    "Cloud Run cancel returned %s for %s: %s",
                    resp.status_code,
                    execution_name,
                    resp.text[:300],
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed cancelling Cloud Run execution %s: %s", execution_name, exc)


class LocalProcessBackend:
    """Detached local subprocess execution backend for dev/testing without GCP."""

    name = "local"

    def __init__(self, *, config_path: Path | None = None) -> None:
        self._config_path = config_path

    def launch(self, cli_args: list[str], *, tasks: int, run_id: str) -> LaunchResult:
        del tasks, run_id
        cmd = [sys.executable, "-m", "massive_ingest.cli"]
        if self._config_path is not None:
            cmd.extend(["--config", str(self._config_path)])
        cmd.extend(cli_args)
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        return LaunchResult(pid=proc.pid)

    def get_status(
        self,
        *,
        execution_name: str | None,
        pid: int | None,
    ) -> BackendStatus:
        del execution_name
        if pid is None:
            return BackendStatus(state="unknown")
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return BackendStatus(state="unknown")
        except PermissionError:
            return BackendStatus(state="running")
        return BackendStatus(state="running")

    def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
        del execution_name
        if pid is None:
            return
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except Exception:  # noqa: BLE001
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass


def create_execution_backend(
    rc_config: RunControlConfig,
    *,
    override: str | None = None,
    config_path: Path | None = None,
) -> ExecutionBackend:
    mode = (override or rc_config.backend or "auto").strip().lower()
    if mode == "auto":
        if rc_config.gcp_project and rc_config.cloud_run_job:
            mode = "cloud_run"
        else:
            mode = "local"
    if mode == "cloud_run":
        if not rc_config.gcp_project:
            raise ValueError(
                "FORUP_GCP_PROJECT is required when using the cloud_run execution backend."
            )
        return CloudRunJobBackend(
            project_id=rc_config.gcp_project,
            region=rc_config.gcp_region,
            job_name=rc_config.cloud_run_job,
        )
    if mode == "local":
        return LocalProcessBackend(config_path=config_path)
    raise ValueError(f"Unknown execution backend: {mode!r}")


class RunManager:
    """High-level manager for ingestion runs persisted under `_meta/_runs/`."""

    def __init__(
        self,
        storage: StorageBackend,
        backend: ExecutionBackend,
    ) -> None:
        self._storage = storage
        self._backend = backend

    @classmethod
    def from_config(
        cls,
        config: PipelineConfig,
        *,
        backend_override: str | None = None,
        config_path: Path | None = None,
    ) -> RunManager:
        storage = create_storage_backend(config.storage.root_uri)
        backend = create_execution_backend(
            config.run_control,
            override=backend_override,
            config_path=config_path,
        )
        return cls(storage=storage, backend=backend)

    @property
    def backend_name(self) -> str:
        return self._backend.name

    def _save_record(self, record: RunRecord) -> None:
        record.updated_at_utc = _utc_now()
        self._storage.write_text(
            run_record_path(record.run_id),
            json.dumps(record.to_dict(), indent=2) + "\n",
        )

    def _load_record(self, run_id: str) -> RunRecord:
        rid = validate_run_id(run_id)
        raw = self._storage.read_text(run_record_path(rid))
        if not raw:
            raise FileNotFoundError(f"Run not found: {rid}")
        return RunRecord.from_dict(json.loads(raw))

    def _load_shards(self, run_id: str, generation: int) -> list[ShardProgress]:
        listed = self._storage.list_metadata(shard_prefix(run_id))
        shards: list[ShardProgress] = []
        for rel_path in sorted(listed):
            if not rel_path.endswith(".json"):
                continue
            raw = self._storage.read_text(rel_path)
            if not raw:
                continue
            sp = ShardProgress.from_dict(json.loads(raw))
            if sp.generation == generation:
                shards.append(sp)
        shards.sort(key=lambda s: s.shard_index)
        return shards

    def _merge_view(self, record: RunRecord, *, reconcile: bool) -> dict[str, Any]:
        shards = self._load_shards(record.run_id, record.generation)

        if reconcile and record.status in ACTIVE_STATUSES:
            changed = False
            b_status = self._backend.get_status(
                execution_name=record.execution_name,
                pid=record.pid,
            )
            shard_statuses = [s.status for s in shards]
            expected_tasks = max(1, record.spec.tasks)

            if shards and len(shards) >= expected_tasks and all(
                st in {"completed", "paused", "cancelled", "failed"} for st in shard_statuses
            ):
                if any(st == "cancelled" for st in shard_statuses) or record.control == "cancel":
                    record.status = "cancelled"
                elif any(st == "paused" for st in shard_statuses) or record.control == "pause":
                    record.status = "paused"
                elif any(st == "failed" for st in shard_statuses):
                    record.status = "failed"
                else:
                    record.status = "completed"
                record.finished_at_utc = record.finished_at_utc or _utc_now()
                changed = True
            elif b_status.state in {"succeeded", "failed", "cancelled"}:
                if b_status.state == "cancelled" or record.control == "cancel":
                    record.status = "cancelled"
                elif record.control == "pause":
                    record.status = "paused"
                elif b_status.state == "failed":
                    record.status = "failed"
                    record.error = record.error or b_status.error
                else:
                    if any(s.status == "paused" for s in shards):
                        record.status = "paused"
                    elif any(s.status == "failed" for s in shards):
                        record.status = "failed"
                    else:
                        record.status = "completed"
                record.finished_at_utc = record.finished_at_utc or _utc_now()
                changed = True
            elif b_status.state == "running" and record.status == "queued":
                record.status = "running"
                changed = True

            if changed:
                self._save_record(record)

        total_discovered = max((s.discovered for s in shards), default=0)
        total_pending = max((s.pending_total for s in shards), default=0)
        total_planned = sum(s.planned for s in shards)
        total_ingested = sum(s.ingested for s in shards)
        total_skipped = max((s.skipped for s in shards), default=0)
        total_failed = sum(s.failed for s in shards)
        total_rows = sum(s.rows for s in shards)
        total_silver_bytes = sum(s.silver_bytes for s in shards)

        merged_events: list[dict[str, Any]] = []
        for s in shards:
            merged_events.extend(s.recent_events)
        merged_events.sort(key=lambda e: str(e.get("ts") or ""), reverse=True)
        merged_events = merged_events[:_MAX_MERGED_EVENTS]

        out = record.to_dict()
        out["summary"] = {
            "discovered": total_discovered,
            "pending_total": total_pending,
            "planned": total_planned,
            "ingested": total_ingested,
            "skipped": total_skipped,
            "failed": total_failed,
            "rows": total_rows,
            "silver_bytes": total_silver_bytes,
            "shards_reported": len(shards),
            "shards_expected": max(1, record.spec.tasks),
        }
        out["shards"] = [s.to_dict() for s in shards]
        out["recent_events"] = merged_events
        return out

    def list_runs(self, *, reconcile: bool = True) -> list[dict[str, Any]]:
        listed = self._storage.list_metadata(f"{RUNS_PREFIX}/")
        records: list[RunRecord] = []
        for rel_path in listed:
            parts = rel_path.split("/")
            if len(parts) == 4 and parts[3] == "run.json":
                raw = self._storage.read_text(rel_path)
                if not raw:
                    continue
                try:
                    records.append(RunRecord.from_dict(json.loads(raw)))
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Skipping corrupt run record %s: %s", rel_path, exc)
        records.sort(key=lambda r: r.created_at_utc, reverse=True)
        return [self._merge_view(rec, reconcile=reconcile) for rec in records]

    def get_run(self, run_id: str, *, reconcile: bool = True) -> dict[str, Any]:
        record = self._load_record(run_id)
        return self._merge_view(record, reconcile=reconcile)

    def start_run(self, spec: RunSpec) -> dict[str, Any]:
        norm_spec = validate_and_normalize_spec(spec)
        run_id = generate_run_id()
        generation = 1
        cli_args = build_ingest_cli_args(norm_spec, run_id=run_id, generation=generation)
        now = _utc_now()
        default_name = (
            norm_spec.name
            or (
                f"{','.join(norm_spec.universes or norm_spec.symbols or ('ALL',))} "
                f"{norm_spec.start_date}..{norm_spec.end_date}"
            )
        )
        record = RunRecord(
            run_id=run_id,
            name=default_name,
            status="queued",
            control="run",
            generation=generation,
            created_at_utc=now,
            updated_at_utc=now,
            started_at_utc=now,
            spec=norm_spec,
            cli_command=format_cli_command(cli_args, tasks=norm_spec.tasks),
            backend=self._backend.name,
        )
        self._save_record(record)
        try:
            launched = self._backend.launch(cli_args, tasks=norm_spec.tasks, run_id=run_id)
        except Exception as exc:
            record.status = "failed"
            record.error = str(exc)
            record.finished_at_utc = _utc_now()
            self._save_record(record)
            raise

        record.status = "running"
        record.execution_name = launched.execution_name
        record.pid = launched.pid
        self._save_record(record)
        return self._merge_view(record, reconcile=False)

    def pause_run(self, run_id: str) -> dict[str, Any]:
        record = self._load_record(run_id)
        if record.status in {"completed", "failed", "cancelled"}:
            raise ValueError(f"Cannot pause run {run_id!r} in status {record.status!r}.")
        record.control = "pause"
        if record.status in {"queued", "running"}:
            record.status = "pausing"
        self._save_record(record)
        return self._merge_view(record, reconcile=False)

    def resume_run(self, run_id: str) -> dict[str, Any]:
        record = self._load_record(run_id)
        if record.status not in RESUMABLE_STATUSES and record.status != "pausing":
            raise ValueError(f"Cannot resume run {run_id!r} in status {record.status!r}.")
        next_gen = record.generation + 1
        cli_args = build_ingest_cli_args(record.spec, run_id=record.run_id, generation=next_gen)
        record.generation = next_gen
        record.control = "run"
        record.status = "queued"
        record.error = None
        record.finished_at_utc = None
        record.cli_command = format_cli_command(cli_args, tasks=record.spec.tasks)
        self._save_record(record)
        try:
            launched = self._backend.launch(
                cli_args,
                tasks=record.spec.tasks,
                run_id=record.run_id,
            )
        except Exception as exc:
            record.status = "failed"
            record.error = str(exc)
            record.finished_at_utc = _utc_now()
            self._save_record(record)
            raise

        record.status = "running"
        record.execution_name = launched.execution_name
        record.pid = launched.pid
        self._save_record(record)
        return self._merge_view(record, reconcile=False)

    def delete_run(self, run_id: str) -> dict[str, Any]:
        rid = validate_run_id(run_id)
        record: RunRecord | None = None
        try:
            record = self._load_record(rid)
        except FileNotFoundError:
            return {"deleted": False, "run_id": rid, "reason": "not_found"}

        if record.status in ACTIVE_STATUSES:
            record.control = "cancel"
            self._save_record(record)
            self._backend.cancel(execution_name=record.execution_name, pid=record.pid)

        deleted_blobs = self._storage.delete_prefix(f"{run_dir_prefix(rid)}/")
        return {
            "deleted": True,
            "run_id": rid,
            "deleted_objects": deleted_blobs,
        }

    def clear_runs(self, *, include_active: bool = False) -> dict[str, Any]:
        """Delete run history records under `_meta/_runs/` (never touches ingested data)."""
        runs = self.list_runs(reconcile=True)
        targets: list[str] = []
        skipped_active: list[str] = []
        for rec in runs:
            rid = str(rec["run_id"])
            if rec.get("status") in ACTIVE_STATUSES and not include_active:
                skipped_active.append(rid)
            else:
                targets.append(rid)

        deleted_ids: list[str] = []
        total_deleted_objects = 0

        if len(targets) > 1:
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(self.delete_run, targets))
        else:
            results = [self.delete_run(rid) for rid in targets]

        for res in results:
            if res.get("deleted"):
                deleted_ids.append(str(res["run_id"]))
                total_deleted_objects += int(res.get("deleted_objects") or 0)

        return {
            "cleared": len(deleted_ids),
            "deleted_run_ids": deleted_ids,
            "deleted_objects": total_deleted_objects,
            "skipped_active": skipped_active,
        }
