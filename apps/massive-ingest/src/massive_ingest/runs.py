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
import time
import uuid
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from massive_ingest.config import DEFAULT_DATASETS, PipelineConfig, RunControlConfig
from massive_ingest.storage import StorageBackend, create_storage_backend
from massive_ingest.universe import parse_dates_spec

if TYPE_CHECKING:
    from massive_ingest.massive_s3 import MassiveSource

logger = logging.getLogger(__name__)

RUNS_PREFIX = "_meta/_runs"
_MAX_RECENT_EVENTS = 25
_MAX_MERGED_EVENTS = 60
_RUN_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{3,63}$")

ACTIVE_STATUSES = frozenset({"queued", "running", "pausing"})
RESUMABLE_STATUSES = frozenset({"paused", "failed", "cancelled"})

_BAR_DATASETS = ("us_stocks_sip/day_aggs_v1", "us_stocks_sip/minute_aggs_v1")
_TRADES_DATASET = "us_stocks_sip/trades_v1"
_QUOTES_DATASET = "us_stocks_sip/quotes_v1"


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
    dates: tuple[str, ...] = ()
    start_date: str | None = None
    end_date: str | None = None
    tasks: int = 1
    workers: int = 1
    force: bool = False
    keep_bronze: bool = False
    dry_run: bool = False
    name: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "datasets": list(self.datasets),
            "dates": list(self.dates),
            "start_date": self.start_date,
            "end_date": self.end_date,
            "tasks": self.tasks,
            "workers": self.workers,
            "force": self.force,
            "keep_bronze": self.keep_bronze,
            "dry_run": self.dry_run,
            "name": self.name,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunSpec:
        # Silently ignores legacy keys (universes, symbols, carry_forward_latest).
        return cls(
            datasets=tuple(str(x) for x in (data.get("datasets") or DEFAULT_DATASETS)),
            dates=tuple(str(x) for x in (data.get("dates") or ())),
            start_date=str(data["start_date"]) if data.get("start_date") else None,
            end_date=str(data["end_date"]) if data.get("end_date") else None,
            tasks=max(1, int(data.get("tasks", 1))),
            workers=max(1, int(data.get("workers", 1))),
            force=bool(data.get("force", False)),
            keep_bronze=bool(data.get("keep_bronze", False)),
            dry_run=bool(data.get("dry_run", False)),
            name=str(data.get("name") or ""),
        )


def validate_and_normalize_spec(spec: RunSpec) -> RunSpec:
    from massive_ingest.reference import is_reference_dataset

    datasets = tuple(dict.fromkeys(d.strip("/") for d in spec.datasets if d.strip()))
    if not datasets:
        raise ValueError("Select at least one dataset to ingest.")

    all_reference = all(is_reference_dataset(d) for d in datasets)
    if all_reference and not spec.dates and not spec.start_date and not spec.end_date:
        today = dt.datetime.now(dt.UTC).date()
        min_d = max_d = today
        explicit = None
    else:
        start_d = dt.date.fromisoformat(spec.start_date) if spec.start_date else None
        end_d = dt.date.fromisoformat(spec.end_date) if spec.end_date else None
        min_d, max_d, explicit = parse_dates_spec(spec.dates or None, start=start_d, end=end_d)

    explicit_iso = tuple(d.isoformat() for d in sorted(explicit)) if explicit is not None else ()
    start_iso = min_d.isoformat()
    end_iso = max_d.isoformat()

    tasks = 1 if all_reference else max(1, min(int(spec.tasks), 100))
    workers = max(1, min(int(spec.workers), 16))
    name = spec.name.strip()[:120]

    return RunSpec(
        datasets=datasets,
        dates=explicit_iso,
        start_date=start_iso,
        end_date=end_iso,
        tasks=tasks,
        workers=workers,
        force=bool(spec.force),
        keep_bronze=bool(spec.keep_bronze),
        dry_run=bool(spec.dry_run),
        name=name,
    )


def build_ingest_cli_args(spec: RunSpec, *, run_id: str, generation: int) -> list[str]:
    """Build exact `massive-ingest ingest ...` CLI arguments for a full-market run."""
    args: list[str] = ["ingest", "--run-id", run_id, "--generation", str(generation)]

    if spec.dates:
        args.extend(["--dates", *spec.dates])
    elif spec.start_date and spec.end_date:
        args.extend(["--start", spec.start_date, "--end", spec.end_date])

    args.extend(["--datasets", *spec.datasets])

    if spec.workers > 1:
        args.extend(["--workers", str(spec.workers)])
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
    final_summary: dict[str, Any] | None = None
    batch_id: str | None = None
    queue_position: int | None = None
    queue_total: int | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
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
        if self.final_summary is not None:
            payload["final_summary"] = self.final_summary
        if self.batch_id is not None:
            payload["batch_id"] = self.batch_id
        if self.queue_position is not None:
            payload["queue_position"] = self.queue_position
        if self.queue_total is not None:
            payload["queue_total"] = self.queue_total
        return payload

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RunRecord:
        raw_final = data.get("final_summary")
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
            final_summary=dict(raw_final) if isinstance(raw_final, dict) else None,
            batch_id=str(data["batch_id"]) if data.get("batch_id") else None,
            queue_position=(
                int(data["queue_position"]) if data.get("queue_position") is not None else None
            ),
            queue_total=(
                int(data["queue_total"]) if data.get("queue_total") is not None else None
            ),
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


def _compute_run_summary(record: RunRecord, shards: Sequence[ShardProgress]) -> dict[str, Any]:
    return {
        "discovered": max((s.discovered for s in shards), default=0),
        "pending_total": max((s.pending_total for s in shards), default=0),
        "planned": sum(s.planned for s in shards),
        "ingested": sum(s.ingested for s in shards),
        "skipped": max((s.skipped for s in shards), default=0),
        "failed": sum(s.failed for s in shards),
        "rows": sum(s.rows for s in shards),
        "silver_bytes": sum(s.silver_bytes for s in shards),
        "shards_reported": len(shards),
        "shards_expected": max(1, record.spec.tasks),
    }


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

    def _load_shards(
        self,
        run_id: str,
        generation: int,
        *,
        shard_paths: Sequence[str] | None = None,
    ) -> list[ShardProgress]:
        if shard_paths is None:
            listed = self._storage.list_metadata(shard_prefix(run_id))
            paths = sorted(p for p in listed if p.endswith(".json"))
        else:
            paths = sorted(p for p in shard_paths if p.endswith(".json"))

        if not paths:
            return []

        def _read_one(rel_path: str) -> ShardProgress | None:
            raw = self._storage.read_text(rel_path)
            if not raw:
                return None
            try:
                sp = ShardProgress.from_dict(json.loads(raw))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Skipping corrupt shard progress %s: %s", rel_path, exc)
                return None
            return sp if sp.generation == generation else None

        if len(paths) > 1:
            with ThreadPoolExecutor(max_workers=min(24, len(paths))) as pool:
                loaded = list(pool.map(_read_one, paths))
        else:
            loaded = [_read_one(paths[0])]

        shards = [sp for sp in loaded if sp is not None]
        shards.sort(key=lambda s: s.shard_index)
        return shards

    def _merge_view(
        self,
        record: RunRecord,
        *,
        reconcile: bool,
        include_details: bool = True,
        shard_paths: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        # Fast path: unlaunched queued placeholders have no shards or execution handle yet.
        if record.status == "queued" and not record.execution_name and record.pid is None:
            out = record.to_dict()
            out["summary"] = _compute_run_summary(record, ())
            out["shards"] = []
            out["recent_events"] = []
            return out

        # Fast path: frozen terminal runs require zero shard reads for summary list views.
        if (
            not include_details
            and record.status not in ACTIVE_STATUSES
            and record.final_summary is not None
        ):
            out = record.to_dict()
            out["summary"] = dict(record.final_summary)
            out["shards"] = []
            out["recent_events"] = []
            return out

        shards = self._load_shards(
            record.run_id,
            record.generation,
            shard_paths=shard_paths,
        )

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

        summary = _compute_run_summary(record, shards)

        # Self-heal: persist final_summary onto terminal run.json so future list polls skip shards.
        if record.status not in ACTIVE_STATUSES and record.final_summary != summary:
            record.final_summary = summary
            try:
                self._save_record(record)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed freezing final_summary for %s: %s", record.run_id, exc)

        out = record.to_dict()
        out["summary"] = summary
        if include_details:
            merged_events: list[dict[str, Any]] = []
            for s in shards:
                merged_events.extend(s.recent_events)
            merged_events.sort(key=lambda e: str(e.get("ts") or ""), reverse=True)
            out["shards"] = [s.to_dict() for s in shards]
            out["recent_events"] = merged_events[:_MAX_MERGED_EVENTS]
        else:
            out["shards"] = []
            out["recent_events"] = []
        return out

    def list_runs(
        self,
        *,
        reconcile: bool = True,
        include_details: bool = True,
    ) -> list[dict[str, Any]]:
        listed = self._storage.list_metadata(f"{RUNS_PREFIX}/")
        run_paths: list[str] = []
        shards_by_run: dict[str, list[str]] = {}
        for rel_path in listed:
            parts = rel_path.split("/")
            if len(parts) == 4 and parts[3] == "run.json":
                run_paths.append(rel_path)
            elif len(parts) == 5 and parts[3] == "shards" and parts[4].endswith(".json"):
                shards_by_run.setdefault(parts[2], []).append(rel_path)

        if not run_paths:
            return []

        def _read_record(rel_path: str) -> RunRecord | None:
            raw = self._storage.read_text(rel_path)
            if not raw:
                return None
            try:
                return RunRecord.from_dict(json.loads(raw))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Skipping corrupt run record %s: %s", rel_path, exc)
                return None

        if len(run_paths) > 1:
            with ThreadPoolExecutor(max_workers=min(24, len(run_paths))) as pool:
                loaded_records = list(pool.map(_read_record, run_paths))
        else:
            loaded_records = [_read_record(run_paths[0])]

        records = [rec for rec in loaded_records if rec is not None]
        records.sort(key=lambda r: r.created_at_utc, reverse=True)

        def _build_view(rec: RunRecord) -> dict[str, Any]:
            return self._merge_view(
                rec,
                reconcile=reconcile,
                include_details=include_details,
                shard_paths=shards_by_run.get(rec.run_id, ()),
            )

        if len(records) > 1:
            with ThreadPoolExecutor(max_workers=min(8, len(records))) as pool:
                return list(pool.map(_build_view, records))
        return [_build_view(rec) for rec in records]

    def get_run(self, run_id: str, *, reconcile: bool = True) -> dict[str, Any]:
        record = self._load_record(run_id)
        return self._merge_view(record, reconcile=reconcile, include_details=True)

    def start_run(self, spec: RunSpec) -> dict[str, Any]:
        norm_spec = validate_and_normalize_spec(spec)
        run_id = generate_run_id()
        generation = 1
        cli_args = build_ingest_cli_args(norm_spec, run_id=run_id, generation=generation)
        now = _utc_now()
        ds_label = (
            ",".join(d.rsplit("/", 1)[-1] for d in norm_spec.datasets)
            if len(norm_spec.datasets) <= 2
            else f"{len(norm_spec.datasets)} datasets"
        )
        default_name = norm_spec.name or f"{ds_label} {norm_spec.start_date}..{norm_spec.end_date}"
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
        record.final_summary = None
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

    def enqueue_run(
        self,
        spec: RunSpec,
        *,
        batch_id: str | None = None,
        queue_position: int | None = None,
        queue_total: int | None = None,
    ) -> dict[str, Any]:
        """Persist a pre-registered `queued` run placeholder without launching it yet."""
        norm_spec = validate_and_normalize_spec(spec)
        run_id = generate_run_id()
        generation = 1
        cli_args = build_ingest_cli_args(norm_spec, run_id=run_id, generation=generation)
        now = _utc_now()
        ds_label = (
            ",".join(d.rsplit("/", 1)[-1] for d in norm_spec.datasets)
            if len(norm_spec.datasets) <= 2
            else f"{len(norm_spec.datasets)} datasets"
        )
        default_name = norm_spec.name or f"{ds_label} {norm_spec.start_date}..{norm_spec.end_date}"
        record = RunRecord(
            run_id=run_id,
            name=default_name,
            status="queued",
            control="run",
            generation=generation,
            created_at_utc=now,
            updated_at_utc=now,
            started_at_utc=None,
            spec=norm_spec,
            cli_command=format_cli_command(cli_args, tasks=norm_spec.tasks),
            backend=self._backend.name,
            execution_name=None,
            pid=None,
            batch_id=batch_id,
            queue_position=queue_position,
            queue_total=queue_total,
        )
        self._save_record(record)
        return self._merge_view(record, reconcile=False, include_details=False)

    def launch_queued_run(self, run_id: str) -> dict[str, Any]:
        """Transition a pre-registered unlaunched `queued` run to `running` in place."""
        record = self._load_record(run_id)
        if record.status != "queued" or record.execution_name or record.pid is not None:
            raise ValueError(f"Run {run_id!r} is not an unlaunched queued run.")
        cli_args = build_ingest_cli_args(
            record.spec,
            run_id=record.run_id,
            generation=record.generation,
        )
        record.started_at_utc = _utc_now()
        record.control = "run"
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

    def run_batch(
        self,
        specs: Sequence[RunSpec],
        *,
        source: MassiveSource | None = None,
        poll_seconds: float = 25.0,
        max_resumes: int = 2,
        stop_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Pre-register pending slices as queued runs and execute them sequentially."""
        event = stop_event if stop_event is not None else threading.Event()
        restore_signals = (
            stop_event is None and threading.current_thread() is threading.main_thread()
        )
        prev_sigterm: Any = None
        prev_sigint: Any = None

        if restore_signals:

            def _handle_stop(signum: int, _frame: Any) -> None:
                logger.warning(
                    "Received signal %s; stopping queue cleanly without cancelling.",
                    signum,
                )
                event.set()

            prev_sigterm = signal.signal(signal.SIGTERM, _handle_stop)
            prev_sigint = signal.signal(signal.SIGINT, _handle_stop)

        completed: list[dict[str, Any]] = []
        skipped: list[str] = []
        failed: list[dict[str, Any]] = []
        total = len(specs)
        batch_stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%d-%H%M%S")
        batch_id = f"batch-{batch_stamp}-{uuid.uuid4().hex[:6]}"

        # Phase 1: fast pre-scan (cache manifest/sizes once per dataset) & pre-register queued rows.
        plan_items: list[tuple[str, int, RunSpec, str, str]] = []
        enqueued_ids: set[str] = set()

        def _cleanup_remaining_queued(start_pos: int) -> None:
            for m, _i, _sp, lbl, rid in plan_items[start_pos:]:
                if m != "queued" or rid not in enqueued_ids:
                    continue
                try:
                    rec = self._load_record(rid)
                except FileNotFoundError:
                    continue
                if rec.status == "queued" and not rec.execution_name and rec.pid is None:
                    self._storage.delete_prefix(f"{run_dir_prefix(rid)}/")
                    logger.info("Cleaned up unlaunched queued slice %s (%s)", lbl, rid)

        try:
            existing_runs = self.list_runs(reconcile=True, include_details=False)
            manifests_cache: dict[str, Any] = {}
            silver_sizes_cache: dict[str, dict[str, int]] = {}

            if source is not None:
                from massive_ingest.datasets import get_dataset_spec
                from massive_ingest.manifest import DatasetManifest

                unique_ds = sorted(
                    {
                        ds_name
                        for raw_sp in specs
                        for ds_name in validate_and_normalize_spec(raw_sp).datasets
                    }
                )
                for ds_name in unique_ds:
                    ds_spec = get_dataset_spec(ds_name)
                    manifests_cache[ds_spec.prefix] = DatasetManifest.load(
                        ds_spec.prefix,
                        self._storage,
                    )
                    silver_sizes_cache[ds_spec.prefix] = self._storage.list_files_with_sizes(
                        f"silver/{ds_spec.prefix}/"
                    )

            for idx, raw_spec in enumerate(specs, start=1):
                if event.is_set():
                    _cleanup_remaining_queued(0)
                    return {
                        "status": "stopped_by_signal",
                        "total": total,
                        "completed": completed,
                        "skipped": skipped,
                        "failed": failed,
                    }

                spec = validate_and_normalize_spec(raw_spec)
                target_ds = sorted(spec.datasets)
                label = spec.name or f"{','.join(target_ds)} {spec.start_date}..{spec.end_date}"

                # 1. Check for an already-executing matching run.
                attached_run_id: str | None = None
                reused_queued_id: str | None = None
                for existing in existing_runs:
                    ex_spec = existing.get("spec") or {}
                    if (
                        ex_spec.get("start_date") != spec.start_date
                        or ex_spec.get("end_date") != spec.end_date
                        or sorted(ex_spec.get("datasets") or ()) != target_ds
                    ):
                        continue
                    ex_status = existing.get("status")
                    is_launched = bool(existing.get("execution_name") or existing.get("pid"))
                    if ex_status in {"running", "pausing"} or (
                        ex_status == "queued" and is_launched
                    ):
                        attached_run_id = str(existing["run_id"])
                        break
                    if ex_status == "queued" and not is_launched and reused_queued_id is None:
                        reused_queued_id = str(existing["run_id"])

                if attached_run_id is not None:
                    plan_items.append(("attach", idx, spec, label, attached_run_id))
                    continue

                if reused_queued_id is not None:
                    plan_items.append(("queued", idx, spec, label, reused_queued_id))
                    continue

                # 2. Skip slice entirely if every remote file is verified in storage.
                if source is not None and not spec.force:
                    discovered, pending = _slice_pending_counts(
                        self._storage,
                        source,
                        spec,
                        manifests=manifests_cache,
                        silver_sizes_by_ds=silver_sizes_cache,
                    )
                    if discovered > 0 and pending == 0:
                        logger.info(
                            "[%d/%d] SKIPPING already-complete slice %s (%d verified files)",
                            idx,
                            total,
                            label,
                            discovered,
                        )
                        skipped.append(label)
                        continue

                # 3. Pre-register pending slice so it appears immediately as `queued` in Web UX.
                enqueued = self.enqueue_run(
                    spec,
                    batch_id=batch_id,
                    queue_position=idx,
                    queue_total=total,
                )
                rid = str(enqueued["run_id"])
                enqueued_ids.add(rid)
                plan_items.append(("queued", idx, spec, label, rid))
                logger.info(
                    "[%d/%d] QUEUED %s -> %s",
                    idx,
                    total,
                    label,
                    rid,
                )

            # Phase 2: execute planned slices sequentially.
            for pos, (mode, idx, _spec, label, run_id) in enumerate(plan_items):
                if event.is_set():
                    _cleanup_remaining_queued(pos)
                    return {
                        "status": "stopped_by_signal",
                        "total": total,
                        "completed": completed,
                        "skipped": skipped,
                        "failed": failed,
                    }

                if mode == "attach":
                    logger.info(
                        "[%d/%d] ATTACHED to active run %s (%s)",
                        idx,
                        total,
                        run_id,
                        label,
                    )
                else:
                    try:
                        rec = self._load_record(run_id)
                    except FileNotFoundError:
                        logger.info(
                            "[%d/%d] SKIPPING user-removed queued slice %s (%s)",
                            idx,
                            total,
                            label,
                            run_id,
                        )
                        skipped.append(label)
                        continue

                    if rec.status in {"paused", "cancelled"} or rec.control in {"pause", "cancel"}:
                        logger.warning(
                            "STOPPED_BY_USER: queued slice %s (%s) was %s/%s",
                            label,
                            run_id,
                            rec.status,
                            rec.control,
                        )
                        _cleanup_remaining_queued(pos + 1)
                        return {
                            "status": "stopped_by_user",
                            "total": total,
                            "completed": completed,
                            "skipped": skipped,
                            "failed": failed,
                        }

                    started = self.launch_queued_run(run_id)
                    logger.info(
                        "[%d/%d] LAUNCHED %s -> %s (exec=%s)",
                        idx,
                        total,
                        label,
                        run_id,
                        started.get("execution_name"),
                    )

                # Poll until terminal state or stop signal.
                resumes_used = 0
                last_log_ts = 0.0
                while True:
                    if event.wait(timeout=max(0.0, poll_seconds)):
                        logger.warning(
                            "Queue stopping on signal while %s (%s) continues on backend.",
                            label,
                            run_id,
                        )
                        _cleanup_remaining_queued(pos + 1)
                        return {
                            "status": "stopped_by_signal",
                            "total": total,
                            "completed": completed,
                            "skipped": skipped,
                            "failed": failed,
                        }

                    try:
                        state = self.get_run(run_id, reconcile=True)
                    except FileNotFoundError:
                        logger.warning(
                            "STOPPED_BY_USER: run %s (%s) was deleted.",
                            run_id,
                            label,
                        )
                        _cleanup_remaining_queued(pos + 1)
                        return {
                            "status": "stopped_by_user",
                            "total": total,
                            "completed": completed,
                            "skipped": skipped,
                            "failed": failed,
                        }
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("Transient poll error for %s: %s", run_id, exc)
                        continue

                    st = str(state.get("status") or "unknown")
                    s = state.get("summary") or {}
                    now_mono = time.monotonic()
                    is_terminal = st in {"completed", "paused", "cancelled", "failed"}
                    if is_terminal or (now_mono - last_log_ts) >= 60.0:
                        logger.info(
                            "[%d/%d] %s | run=%s status=%s ing=%s/%s skip=%s fail=%s "
                            "rows=%s shards=%s/%s",
                            idx,
                            total,
                            label,
                            run_id,
                            st,
                            s.get("ingested", 0),
                            s.get("planned", 0),
                            s.get("skipped", 0),
                            s.get("failed", 0),
                            f"{int(s.get('rows', 0)):,}",
                            s.get("shards_reported", 0),
                            s.get("shards_expected", 0),
                        )
                        last_log_ts = now_mono

                    if st == "completed":
                        completed.append(
                            {
                                "name": label,
                                "run_id": run_id,
                                "status": "completed",
                                "summary": s,
                            }
                        )
                        break

                    if st in {"paused", "cancelled"}:
                        logger.warning(
                            "STOPPED_BY_USER: %s (%s) entered status=%s",
                            label,
                            run_id,
                            st,
                        )
                        _cleanup_remaining_queued(pos + 1)
                        return {
                            "status": "stopped_by_user",
                            "total": total,
                            "completed": completed,
                            "skipped": skipped,
                            "failed": failed,
                        }

                    if st == "failed":
                        if resumes_used < max_resumes:
                            resumes_used += 1
                            logger.warning(
                                "Auto-resuming failed run %s (%s) attempt %d/%d",
                                run_id,
                                label,
                                resumes_used,
                                max_resumes,
                            )
                            self.resume_run(run_id)
                            last_log_ts = 0.0
                            continue

                        failed.append(
                            {
                                "name": label,
                                "run_id": run_id,
                                "status": "failed",
                                "error": state.get("error"),
                                "summary": s,
                            }
                        )
                        _cleanup_remaining_queued(pos + 1)
                        return {
                            "status": "failed",
                            "total": total,
                            "completed": completed,
                            "skipped": skipped,
                            "failed": failed,
                        }
        finally:
            if restore_signals:
                signal.signal(signal.SIGTERM, prev_sigterm)
                signal.signal(signal.SIGINT, prev_sigint)

        return {
            "status": "completed",
            "total": total,
            "completed": completed,
            "skipped": skipped,
            "failed": failed,
        }


def build_batch_plan(
    start_date: dt.date,
    end_date: dt.date,
    datasets: Sequence[str],
    *,
    tasks: int = 20,
    bars_workers: int = 2,
    workers: int = 1,
    order: str = "newest-first",
    bars_first: bool = True,
    force: bool = False,
    keep_bronze: bool = False,
) -> list[RunSpec]:
    """Build tactical yearly/half-year/quarterly RunSpecs clamped to `[start_date, end_date]`."""
    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) must be <= end_date ({end_date}).")
    if order not in {"newest-first", "oldest-first"}:
        raise ValueError(f"order must be 'newest-first' or 'oldest-first', got {order!r}.")

    clean_datasets = tuple(dict.fromkeys(d.strip("/") for d in datasets if d.strip()))
    if not clean_datasets:
        raise ValueError("Select at least one dataset to plan a batch.")

    years = list(range(start_date.year, end_date.year + 1))
    if order == "newest-first":
        years.reverse()

    def _clamp(s: dt.date, e: dt.date) -> tuple[dt.date, dt.date] | None:
        c0 = max(s, start_date)
        c1 = min(e, end_date)
        return (c0, c1) if c0 <= c1 else None

    bar_ds = tuple(d for d in clean_datasets if d in _BAR_DATASETS)
    other_ds = tuple(d for d in clean_datasets if d not in _BAR_DATASETS)

    def _year_bars_spec(yr: int) -> RunSpec | None:
        clamped = _clamp(dt.date(yr, 1, 1), dt.date(yr, 12, 31))
        if clamped is None or not bar_ds:
            return None
        name = (
            f"{yr} Bars (day + minute)"
            if len(bar_ds) == 2
            else f"{yr} {bar_ds[0].rsplit('/', 1)[-1]}"
        )
        return RunSpec(
            name=name,
            datasets=bar_ds,
            start_date=clamped[0].isoformat(),
            end_date=clamped[1].isoformat(),
            tasks=tasks,
            workers=bars_workers,
            force=force,
            keep_bronze=keep_bronze,
        )

    def _year_tick_specs(yr: int) -> list[RunSpec]:
        out: list[RunSpec] = []
        quarters = (
            (1, dt.date(yr, 1, 1), dt.date(yr, 3, 31)),
            (2, dt.date(yr, 4, 1), dt.date(yr, 6, 30)),
            (3, dt.date(yr, 7, 1), dt.date(yr, 9, 30)),
            (4, dt.date(yr, 10, 1), dt.date(yr, 12, 31)),
        )
        halves = (
            (1, dt.date(yr, 1, 1), dt.date(yr, 6, 30)),
            (2, dt.date(yr, 7, 1), dt.date(yr, 12, 31)),
        )
        for ds in other_ds:
            if ds == _TRADES_DATASET:
                for h_idx, h_start, h_end in halves:
                    clamped = _clamp(h_start, h_end)
                    if clamped is not None:
                        out.append(
                            RunSpec(
                                name=f"{yr} H{h_idx} Trades (lossless V2)",
                                datasets=(ds,),
                                start_date=clamped[0].isoformat(),
                                end_date=clamped[1].isoformat(),
                                tasks=tasks,
                                workers=workers,
                                force=force,
                                keep_bronze=keep_bronze,
                            )
                        )
            else:
                suffix = (
                    "Quotes (1s NBBO)" if ds == _QUOTES_DATASET else ds.rsplit("/", 1)[-1]
                )
                for q_idx, q_start, q_end in quarters:
                    clamped = _clamp(q_start, q_end)
                    if clamped is not None:
                        out.append(
                            RunSpec(
                                name=f"{yr} Q{q_idx} {suffix}",
                                datasets=(ds,),
                                start_date=clamped[0].isoformat(),
                                end_date=clamped[1].isoformat(),
                                tasks=tasks,
                                workers=workers,
                                force=force,
                                keep_bronze=keep_bronze,
                            )
                        )
        return out

    specs: list[RunSpec] = []
    if bars_first and bar_ds:
        for yr in years:
            b_spec = _year_bars_spec(yr)
            if b_spec is not None:
                specs.append(b_spec)
        for yr in years:
            specs.extend(_year_tick_specs(yr))
    else:
        for yr in years:
            b_spec = _year_bars_spec(yr)
            if b_spec is not None:
                specs.append(b_spec)
            specs.extend(_year_tick_specs(yr))
    return specs


def _slice_pending_counts(
    storage: StorageBackend,
    source: MassiveSource,
    spec: RunSpec,
    *,
    manifests: dict[str, Any] | None = None,
    silver_sizes_by_ds: dict[str, dict[str, int]] | None = None,
) -> tuple[int, int]:
    """Return `(discovered, pending)` counts using receipt + Silver size verification."""
    from massive_ingest.datasets import get_dataset_spec
    from massive_ingest.manifest import DatasetManifest
    from massive_ingest.storage import silver_relative_path

    if not spec.start_date or not spec.end_date:
        return 0, 0

    start_d = dt.date.fromisoformat(spec.start_date)
    end_d = dt.date.fromisoformat(spec.end_date)
    discovered = 0
    pending = 0

    for ds_name in spec.datasets:
        ds_spec = get_dataset_spec(ds_name)
        manifest = (
            manifests[ds_spec.prefix]
            if manifests is not None and ds_spec.prefix in manifests
            else DatasetManifest.load(ds_spec.prefix, storage)
        )
        silver_sizes = (
            silver_sizes_by_ds[ds_spec.prefix]
            if silver_sizes_by_ds is not None and ds_spec.prefix in silver_sizes_by_ds
            else storage.list_files_with_sizes(f"silver/{ds_spec.prefix}/")
        )
        remote_files = source.list_files(ds_spec.prefix, start_d, end_d)
        for rf in remote_files:
            discovered += 1
            should_ingest, _reason = manifest.check_existing(
                trading_date=rf.trading_date,
                source_etag=rf.etag,
                schema_version=ds_spec.schema_version,
                silver_rel_path=silver_relative_path(ds_spec.prefix, rf.trading_date),
                silver_sizes=silver_sizes,
                force=spec.force,
            )
            if should_ingest:
                pending += 1

    return discovered, pending
