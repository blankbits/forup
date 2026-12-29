"""Execution backends (Cloud Run Jobs REST & local subprocess) for `massive-ingest`."""

from __future__ import annotations

import logging
import os
import re
import signal
import subprocess
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from massive_ingest.config import RunControlConfig

logger = logging.getLogger(__name__)

try:
    from google.api_core.exceptions import (  # pyright: ignore[reportMissingImports]
        GoogleAPIError,
    )
    from google.auth.exceptions import (  # pyright: ignore[reportMissingImports]
        GoogleAuthError,
    )

    STORAGE_ERRORS: tuple[type[BaseException], ...] = (
        OSError,
        ValueError,
        KeyError,
        RuntimeError,
        GoogleAPIError,
        GoogleAuthError,
    )
except ImportError:
    STORAGE_ERRORS = (OSError, ValueError, KeyError, RuntimeError)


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
        self._local = threading.local()
        self._exec_re = re.compile(
            rf"^projects/{re.escape(project_id)}/locations/{re.escape(region)}"
            rf"/jobs/{re.escape(job_name)}/executions/[A-Za-z0-9_-]+$"
        )

    def _validate_execution_name(self, execution_name: str | None) -> str | None:
        if not execution_name:
            return None
        cleaned = execution_name.lstrip("/")
        if not self._exec_re.fullmatch(cleaned):
            logger.warning("Ignoring invalid Cloud Run execution_name: %r", execution_name)
            return None
        return cleaned

    def _get_session(self) -> Any:
        sess = getattr(self._local, "session", None)
        if sess is None:
            import google.auth  # pyright: ignore[reportMissingImports]
            from google.auth.transport.requests import (  # pyright: ignore[reportMissingImports]
                AuthorizedSession,
            )

            creds, _ = google.auth.default(
                scopes=["https://www.googleapis.com/auth/cloud-platform"]
            )
            sess = AuthorizedSession(creds)
            self._local.session = sess
        return sess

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
        cleaned = self._validate_execution_name(execution_name)
        if not cleaned:
            return BackendStatus(state="unknown")
        url = f"https://run.googleapis.com/v2/{cleaned}"
        try:
            resp = self._get_session().get(url, timeout=15)
            if resp.status_code == 404:
                return BackendStatus(state="unknown")
            if resp.status_code >= 400:
                return BackendStatus(
                    state="unknown",
                    error=f"status check HTTP {resp.status_code}",
                )
            data = resp.json()
        except STORAGE_ERRORS as exc:
            logger.warning("Cloud Run status check failed for %s: %s", cleaned, exc)
            return BackendStatus(state="unknown", error=str(exc))
        if data.get("cancelledCount", 0) > 0:
            return BackendStatus(state="cancelled")
        if data.get("completionTime"):
            failed = int(data.get("failedCount") or 0)
            if failed > 0:
                return BackendStatus(state="failed", error=f"{failed} task(s) failed")
            return BackendStatus(state="succeeded")
        return BackendStatus(state="running")

    def cancel(self, *, execution_name: str | None, pid: int | None) -> None:
        del pid
        cleaned = self._validate_execution_name(execution_name)
        if not cleaned:
            return
        url = f"https://run.googleapis.com/v2/{cleaned}:cancel"
        try:
            resp = self._get_session().post(url, json={}, timeout=20)
            if resp.status_code >= 400 and resp.status_code not in {404, 409}:
                logger.warning(
                    "Cloud Run cancel returned %s for %s: %s",
                    resp.status_code,
                    cleaned,
                    resp.text[:300],
                )
        except STORAGE_ERRORS as exc:
            logger.warning("Failed cancelling Cloud Run execution %s: %s", cleaned, exc)


class LocalProcessBackend:
    """Detached local subprocess execution backend for dev/testing without GCP."""

    name = "local"

    def __init__(self, *, config_path: Path | None = None) -> None:
        self._config_path = config_path
        self._lock = threading.Lock()
        self._procs: dict[int, subprocess.Popen[bytes]] = {}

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
        with self._lock:
            self._procs[proc.pid] = proc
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
        with self._lock:
            proc = self._procs.get(pid)
        if proc is not None:
            rc = proc.poll()
            if rc is None:
                return BackendStatus(state="running")
            with self._lock:
                self._procs.pop(pid, None)
            if rc == 0:
                return BackendStatus(state="succeeded")
            return BackendStatus(state="failed", error=f"Local process exited with code {rc}")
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
        except OSError:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        with self._lock:
            proc = self._procs.get(pid)
        if proc is not None and proc.poll() is not None:
            with self._lock:
                self._procs.pop(pid, None)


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


