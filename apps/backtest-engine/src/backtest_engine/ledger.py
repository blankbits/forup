"""Append-only immutable experiment ledger & 2025 OOS lockbox audit trail.

Storage layout under `experiments/`:
- `_ledger/runs/{YYYY}/{MM}/{run_id}.json`       (exclusive write; never overwritten)
- `_ledger/lockbox_2025/{run_id}.json`            (permanent 2025 unlock audit log)
- `runs/{run_id}/report.json`                     (full multi-view report)
- `runs/{run_id}/trades.parquet`                  (ZSTD Parquet V2 trade log)
- `runs/{run_id}/daily_returns.parquet`           (ZSTD Parquet V2 daily series)
- `runs/{run_id}/cv_paths.parquet`                (optional ZSTD Parquet V2 CV paths)
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import re
import secrets
import subprocess
import tempfile
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import duckdb
from forup_lake.catalog import validate_parquet_schema
from forup_lake.duckdb_utils import (
    configure_duckdb_from_config,
    parquet_copy_options_from_config,
)
from forup_lake.duckdb_utils import quote_sql_str as _quote_sql_str
from forup_lake.paths import ledger_lockbox_rel_path, ledger_run_rel_path, run_artifact_rel_path
from forup_lake.storage import StorageBackend, verify_local_parquet

from backtest_engine.config import ParquetConfig
from backtest_engine.metrics import sanitize_json

LOGGER = logging.getLogger(__name__)
LEDGER_SCHEMA_VERSION = 1
_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def validate_run_id(run_id: str) -> str:
    """Validate `run_id` against path traversal and unsafe characters."""
    clean = str(run_id or "").strip()
    if not clean or not _RUN_ID_RE.match(clean) or ".." in clean:
        raise ValueError(f"Invalid run_id: {run_id!r}")
    return clean


def generate_run_id(now_utc: dt.datetime | None = None) -> str:
    """Generate a lexicographically sortable timestamped run ID."""
    ts = now_utc or dt.datetime.now(dt.UTC)
    return f"{ts:%Y%m%dT%H%M%SZ}-{secrets.token_hex(4)}"


def compute_config_hash(payload: dict[str, Any]) -> str:
    """Deterministic 16-char SHA-256 fingerprint of strategy + execution configuration."""
    raw = json.dumps(sanitize_json(payload), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def detect_git_state(cwd: Path | None = None) -> tuple[str, bool]:
    """Return `(git_sha, is_dirty)` safely falling back to `('unknown', False)`."""
    try:
        sha_res = subprocess.run(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        status_res = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        sha = sha_res.stdout.strip() or "unknown"
        dirty = bool(status_res.stdout.strip())
        return sha, dirty
    except (OSError, subprocess.SubprocessError):
        return "unknown", False


def _parquet_copy_options(parquet_cfg: ParquetConfig) -> str:
    return parquet_copy_options_from_config(parquet_cfg)


@dataclass(frozen=True)
class LockboxAuditEntry:
    run_id: str
    family_id: str
    strategy_id: str
    authorized_by: str
    reason: str
    date_start: str
    date_end: str
    allow_reuse: bool
    created_at_utc: str
    git_sha: str
    git_dirty: bool

    def to_dict(self) -> dict[str, Any]:
        return sanitize_json(asdict(self))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LockboxAuditEntry:
        return cls(
            run_id=str(data["run_id"]),
            family_id=str(data["family_id"]),
            strategy_id=str(data["strategy_id"]),
            authorized_by=str(data.get("authorized_by", "unknown")),
            reason=str(data.get("reason", "")),
            date_start=str(data.get("date_start", "")),
            date_end=str(data.get("date_end", "")),
            allow_reuse=bool(data.get("allow_reuse", False)),
            created_at_utc=str(data.get("created_at_utc", "")),
            git_sha=str(data.get("git_sha", "unknown")),
            git_dirty=bool(data.get("git_dirty", False)),
        )


@dataclass(frozen=True)
class LedgerEntry:
    schema_version: int
    run_id: str
    created_at_utc: str
    git_sha: str
    git_dirty: bool
    strategy_id: str
    family_id: str
    strategy_version: str
    config_hash: str
    strategy_params: dict[str, Any]
    date_start: str
    date_end: str
    trading_days_count: int
    is_lockbox_2025: bool
    run_mode: str  # "single" | "cpcv" | "chronological_walk_forward"
    cv_plan: dict[str, Any] | None
    trial_count_m: int
    skip_summary: dict[str, int]
    exit_anomaly_summary: dict[str, int]
    headline_metrics: dict[str, Any]
    stats_summary: dict[str, Any] = field(default_factory=dict)
    report_rel_path: str = ""
    trades_rel_path: str = ""
    daily_returns_rel_path: str = ""
    cv_paths_rel_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return sanitize_json(asdict(self))

    def to_blob_metadata(self) -> dict[str, str]:
        tw = self.headline_metrics.get("trade_weighted", {}).get("combined", {})
        raw_sr = tw.get("raw", {}).get("sharpe_annualized")
        res_sr = tw.get("market_residual", {}).get("sharpe_annualized")
        return {
            "run_id": self.run_id,
            "strategy_id": self.strategy_id,
            "family_id": self.family_id,
            "git_sha": self.git_sha,
            "config_hash": self.config_hash,
            "date_start": self.date_start,
            "date_end": self.date_end,
            "is_lockbox_2025": str(self.is_lockbox_2025).lower(),
            "run_mode": self.run_mode,
            "sharpe_raw": "" if raw_sr is None else f"{float(raw_sr):.6f}",
            "sharpe_residual": "" if res_sr is None else f"{float(res_sr):.6f}",
            "trial_count_m": str(self.trial_count_m),
            "created_at_utc": self.created_at_utc,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> LedgerEntry:
        return cls(
            schema_version=int(data.get("schema_version", LEDGER_SCHEMA_VERSION)),
            run_id=str(data["run_id"]),
            created_at_utc=str(data["created_at_utc"]),
            git_sha=str(data.get("git_sha", "unknown")),
            git_dirty=bool(data.get("git_dirty", False)),
            strategy_id=str(data["strategy_id"]),
            family_id=str(data["family_id"]),
            strategy_version=str(data.get("strategy_version", "")),
            config_hash=str(data.get("config_hash", "")),
            strategy_params=dict(data.get("strategy_params") or {}),
            date_start=str(data["date_start"]),
            date_end=str(data["date_end"]),
            trading_days_count=int(data.get("trading_days_count", 0)),
            is_lockbox_2025=bool(data.get("is_lockbox_2025", False)),
            run_mode=str(data.get("run_mode", "single")),
            cv_plan=data.get("cv_plan"),
            trial_count_m=int(data.get("trial_count_m", 1)),
            skip_summary=dict(data.get("skip_summary") or {}),
            exit_anomaly_summary=dict(data.get("exit_anomaly_summary") or {}),
            headline_metrics=dict(data.get("headline_metrics") or {}),
            stats_summary=dict(data.get("stats_summary") or {}),
            report_rel_path=str(data.get("report_rel_path", "")),
            trades_rel_path=str(data.get("trades_rel_path", "")),
            daily_returns_rel_path=str(data.get("daily_returns_rel_path", "")),
            cv_paths_rel_path=data.get("cv_paths_rel_path"),
        )


def _write_rows_parquet(
    rows: Sequence[dict[str, Any]],
    out_path: Path,
    parquet_cfg: ParquetConfig,
    columns: Sequence[tuple[str, str]],
    dataset_id: str,
    duck_tmp: Path | None = None,
) -> None:
    """Write typed dict rows to a ZSTD Parquet V2 file via DuckDB."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    try:
        if duck_tmp is not None:
            duck_tmp.mkdir(parents=True, exist_ok=True)
            configure_duckdb_from_config(con, parquet_cfg, duck_tmp, preserve_insertion_order=False)
        ddl = ", ".join(f"{name} {dtype}" for name, dtype in columns)
        con.execute(f"CREATE TEMP TABLE out_tbl ({ddl})")
        if rows:
            from forup_lake.duckdb_utils import bulk_insert_unnest

            col_names = [name for name, _ in columns]
            col_types = [dtype.replace(" NOT NULL", "") for _, dtype in columns]
            bulk_insert_unnest(
                con,
                "out_tbl",
                col_types,
                [[r.get(name) for name in col_names] for r in rows],
            )
        copy_opts = _parquet_copy_options(parquet_cfg)
        con.execute(f"COPY out_tbl TO {_quote_sql_str(str(out_path))} ({copy_opts})")
    finally:
        con.close()
    ok, reason = verify_local_parquet(out_path)
    if not ok:
        raise OSError(f"Generated Parquet failed verification ({reason}): {out_path}")
    schema_errs = validate_parquet_schema(out_path, dataset_id)
    if schema_errs:
        raise OSError(
            f"Generated Parquet failed schema validation ({dataset_id}): {'; '.join(schema_errs)}"
        )


TRADE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("event_id", "VARCHAR NOT NULL"),
    ("trading_date", "DATE NOT NULL"),
    ("composite_figi", "VARCHAR NOT NULL"),
    ("ticker", "VARCHAR NOT NULL"),
    ("side", "TINYINT NOT NULL"),
    ("exit_label", "VARCHAR NOT NULL"),
    ("signal_ts_ns", "BIGINT NOT NULL"),
    ("entry_ts_ns", "BIGINT NOT NULL"),
    ("exit_ts_ns", "BIGINT NOT NULL"),
    ("entry_sec_since_open", "INTEGER NOT NULL"),
    ("exit_sec_since_open", "INTEGER NOT NULL"),
    ("holding_s", "DOUBLE NOT NULL"),
    ("entry_price", "DOUBLE NOT NULL"),
    ("exit_price", "DOUBLE NOT NULL"),
    ("entry_spread_bps", "DOUBLE"),
    ("entry_quote_age_s", "DOUBLE"),
    ("exit_spread_bps", "DOUBLE"),
    ("exit_quote_age_s", "DOUBLE"),
    ("weight", "DOUBLE NOT NULL"),
    ("has_later_corrected_trade", "BOOLEAN NOT NULL"),
    ("exit_anomalies", "VARCHAR NOT NULL"),
    ("fee_bps", "DOUBLE NOT NULL"),
    ("borrow_bps", "DOUBLE NOT NULL"),
    ("raw_ret", "DOUBLE NOT NULL"),
    ("ebta_drift_ret", "DOUBLE NOT NULL"),
    ("ebta_ret", "DOUBLE NOT NULL"),
    ("bench_interval_ret", "DOUBLE NOT NULL"),
    ("residual_ret", "DOUBLE NOT NULL"),
    ("path_id", "INTEGER"),
    ("split_id", "INTEGER"),
)

DAILY_RETURN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("trading_date", "DATE NOT NULL"),
    ("raw_tw", "DOUBLE NOT NULL"),
    ("ebta_tw", "DOUBLE NOT NULL"),
    ("residual_tw", "DOUBLE NOT NULL"),
    ("raw_ew", "DOUBLE NOT NULL"),
    ("ebta_ew", "DOUBLE NOT NULL"),
    ("residual_ew", "DOUBLE NOT NULL"),
    ("n_trades", "INTEGER NOT NULL"),
)

CV_PATH_COLUMNS: tuple[tuple[str, str], ...] = (
    ("path_id", "INTEGER NOT NULL"),
    ("strategy_id", "VARCHAR NOT NULL"),
    ("trading_date", "DATE NOT NULL"),
    ("block_idx", "INTEGER NOT NULL"),
    ("split_id", "INTEGER NOT NULL"),
    ("raw_ret", "DOUBLE NOT NULL"),
    ("ebta_ret", "DOUBLE NOT NULL"),
    ("residual_ret", "DOUBLE NOT NULL"),
    ("raw_ew", "DOUBLE NOT NULL"),
    ("ebta_ew", "DOUBLE NOT NULL"),
    ("residual_ew", "DOUBLE NOT NULL"),
    ("n_trades", "INTEGER NOT NULL"),
)


class ExperimentLedger:
    """Append-only immutable experiment ledger backed by `LocalStorage` or `GCSStorage`."""

    def __init__(
        self,
        experiments_storage: StorageBackend,
        parquet_config: ParquetConfig | None = None,
        scratch_dir: Path | str | None = None,
    ) -> None:
        self.storage = experiments_storage
        self.parquet_config = parquet_config or ParquetConfig()
        self._scratch_dir = Path(scratch_dir) if scratch_dir else None

    def claim_lockbox_family(self, family_id: str, entry: LockboxAuditEntry) -> str:
        """Atomically claim single-use 2025 lockbox ownership for `family_id`."""
        from backtest_engine.lockbox import LockboxViolationError

        safe_family = re.sub(r"[^A-Za-z0-9._-]", "_", family_id.strip())
        if not safe_family:
            raise ValueError(f"Invalid family_id for lockbox claim: {family_id!r}")
        digest = hashlib.sha256(family_id.encode("utf-8")).hexdigest()[:12]
        rel = f"_ledger/lockbox_2025/families/{safe_family[:64]}-{digest}.json"
        content = json.dumps(entry.to_dict(), indent=2, sort_keys=False) + "\n"
        try:
            self.storage.write_text_exclusive(
                rel,
                content,
                metadata={
                    "run_id": entry.run_id,
                    "family_id": entry.family_id,
                    "strategy_id": entry.strategy_id,
                    "created_at_utc": entry.created_at_utc,
                },
            )
            return rel
        except FileExistsError as exc:
            raise LockboxViolationError(
                f"2025 OOS lockbox already claimed for family_id={family_id!r}. "
                "Single-use policy blocks concurrent or repeat runs."
            ) from exc

    def record_lockbox_audit(self, entry: LockboxAuditEntry) -> str:
        """Persist an immutable 2025 lockbox audit record using exclusive create."""
        run_id = validate_run_id(entry.run_id)
        rel = ledger_lockbox_rel_path(run_id)
        content = json.dumps(entry.to_dict(), indent=2, sort_keys=False) + "\n"
        return self.storage.write_text_exclusive(
            rel,
            content,
            metadata={
                "run_id": run_id,
                "family_id": entry.family_id,
                "strategy_id": entry.strategy_id,
                "created_at_utc": entry.created_at_utc,
            },
        )

    def list_lockbox_audits(self, family_id: str | None = None) -> list[LockboxAuditEntry]:
        """List permanent 2025 lockbox audit entries (newest first)."""
        listed = self.storage.list_metadata("_ledger/lockbox_2025/")
        entries: list[LockboxAuditEntry] = []
        for rel in sorted(listed.keys()):
            if not rel.endswith(".json"):
                continue
            # Skip atomic family claim sentinels under _ledger/lockbox_2025/families/.
            prefix = "_ledger/lockbox_2025/"
            sub = rel[len(prefix) :] if rel.startswith(prefix) else rel
            if "/" in sub:
                continue
            raw = self.storage.read_text(rel)
            if not raw:
                continue
            entry = LockboxAuditEntry.from_dict(json.loads(raw))
            if family_id is not None and entry.family_id != family_id:
                continue
            entries.append(entry)
        entries.sort(key=lambda e: e.created_at_utc, reverse=True)
        return entries

    def list_runs(
        self,
        *,
        family_id: str | None = None,
        strategy_id: str | None = None,
        limit: int | None = None,
    ) -> list[LedgerEntry]:
        """List recorded ledger entries sorted newest first."""
        listed = self.storage.list_metadata("_ledger/runs/")
        candidates: list[tuple[str, str, str, dict[str, str]]] = []
        for rel, meta in listed.items():
            if not rel.endswith(".json"):
                continue
            if family_id is not None and meta.get("family_id") and meta["family_id"] != family_id:
                continue
            if (
                strategy_id is not None
                and meta.get("strategy_id")
                and meta["strategy_id"] != strategy_id
            ):
                continue
            run_id_hint = meta.get("run_id") or rel.rsplit("/", 1)[-1][:-5]
            created_hint = meta.get("created_at_utc") or ""
            candidates.append((created_hint, run_id_hint, rel, meta))

        # Only short-circuit by limit when all surviving candidates carry created_at_utc metadata.
        all_have_ts = all(bool(c[0]) for c in candidates)
        if all_have_ts:
            candidates.sort(key=lambda c: (c[0], c[1]), reverse=True)
            if (
                limit is not None
                and limit >= 0
                and (family_id is None or all(bool(c[3].get("family_id")) for c in candidates))
                and (strategy_id is None or all(bool(c[3].get("strategy_id")) for c in candidates))
            ):
                candidates = candidates[:limit]

        def _read_entry(rel: str) -> LedgerEntry | None:
            raw = self.storage.read_text(rel)
            if not raw:
                return None
            try:
                parsed = json.loads(raw)
                if not isinstance(parsed, dict):
                    raise TypeError(f"Expected JSON object, got {type(parsed).__name__}")
                return LedgerEntry.from_dict(parsed)
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                LOGGER.warning("Skipping corrupt ledger entry %s: %s", rel, exc)
                return None

        rels = [c[2] for c in candidates]
        if len(rels) > 1:
            with ThreadPoolExecutor(max_workers=min(8, len(rels))) as pool:
                loaded = list(pool.map(_read_entry, rels))
        else:
            loaded = [_read_entry(r) for r in rels]

        entries: list[LedgerEntry] = []
        for entry in loaded:
            if entry is None:
                continue
            if family_id is not None and entry.family_id != family_id:
                continue
            if strategy_id is not None and entry.strategy_id != strategy_id:
                continue
            entries.append(entry)
        entries.sort(key=lambda e: (e.created_at_utc, e.run_id), reverse=True)
        if limit is not None and limit >= 0:
            entries = entries[:limit]
        return entries

    def count_run_files(self) -> int:
        """Count recorded run JSON files via a single directory/prefix listing."""
        return sum(1 for rel in self.storage.list_files("_ledger/runs/") if rel.endswith(".json"))

    def count_trials(self, family_id: str) -> int:
        """Count existing recorded runs in `family_id` (for DSR trial count `M`)."""
        listed = self.storage.list_metadata("_ledger/runs/")
        count = 0
        fallback_rels: list[str] = []
        for rel, meta in listed.items():
            if not rel.endswith(".json"):
                continue
            meta_family = meta.get("family_id")
            if meta_family:
                if meta_family == family_id:
                    count += 1
                continue
            # LocalStorage or legacy object without metadata: fall back to reading JSON body.
            fallback_rels.append(rel)

        def _read_family(rel: str) -> str | None:
            raw = self.storage.read_text(rel)
            if not raw:
                return None
            try:
                parsed = json.loads(raw)
                if not isinstance(parsed, dict):
                    raise TypeError(f"Expected JSON object, got {type(parsed).__name__}")
                return str(parsed.get("family_id", ""))
            except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                LOGGER.warning("Skipping corrupt ledger entry %s during count_trials: %s", rel, exc)
                return None

        if len(fallback_rels) > 1:
            with ThreadPoolExecutor(max_workers=min(8, len(fallback_rels))) as pool:
                families = list(pool.map(_read_family, fallback_rels))
        else:
            families = [_read_family(r) for r in fallback_rels]
        count += sum(1 for fam in families if fam == family_id)
        return count

    def get_run(self, run_id: str) -> tuple[LedgerEntry, dict[str, Any] | None] | None:
        """Fetch `(LedgerEntry, report_dict)` for `run_id`, or `None` if absent."""
        clean_id = validate_run_id(run_id)
        if len(clean_id) >= 8 and clean_id[:8].isdigit():
            direct_rel = f"_ledger/runs/{clean_id[:4]}/{clean_id[4:6]}/{clean_id}.json"
            raw = self.storage.read_text(direct_rel)
            if raw:
                entry = LedgerEntry.from_dict(json.loads(raw))
                report: dict[str, Any] | None = None
                if entry.report_rel_path:
                    rep_raw = self.storage.read_text(entry.report_rel_path)
                    if rep_raw:
                        report = json.loads(rep_raw)
                return entry, report
        listed = self.storage.list_metadata("_ledger/runs/")
        target_suffix = f"/{clean_id}.json"
        for rel in listed:
            if rel.endswith(target_suffix):
                raw = self.storage.read_text(rel)
                if not raw:
                    return None
                entry = LedgerEntry.from_dict(json.loads(raw))
                report = None
                if entry.report_rel_path:
                    rep_raw = self.storage.read_text(entry.report_rel_path)
                    if rep_raw:
                        report = json.loads(rep_raw)
                return entry, report
        return None

    def record_run(
        self,
        entry: LedgerEntry,
        report_dict: dict[str, Any],
        trade_rows: Sequence[dict[str, Any]],
        daily_return_rows: Sequence[dict[str, Any]],
        cv_path_rows: Sequence[dict[str, Any]] | None = None,
    ) -> LedgerEntry:
        """Write run artifacts and commit an immutable ledger entry (never overwrites)."""
        run_id = validate_run_id(entry.run_id)
        ledger_rel = ledger_run_rel_path(run_id, entry.created_at_utc)
        if self.storage.exists(ledger_rel):
            raise FileExistsError(f"Immutable ledger entry already exists: {ledger_rel}")

        report_rel = run_artifact_rel_path(run_id, "report.json")
        trades_rel = run_artifact_rel_path(run_id, "trades.parquet")
        daily_rel = run_artifact_rel_path(run_id, "daily_returns.parquet")
        cv_rel = run_artifact_rel_path(run_id, "cv_paths.parquet") if cv_path_rows else None
        uploaded_rels: list[str] = []

        def _cleanup_uploaded() -> None:
            for rel in uploaded_rels:
                try:
                    self.storage.delete_file(rel)
                except Exception:
                    pass

        try:
            # Claim exclusive ownership of this run_id before writing any Parquet artifacts.
            # Append to uploaded_rels only after write_text_exclusive succeeds so a colliding
            # writer failing with FileExistsError never deletes the winner's report.json.
            self.storage.write_text_exclusive(
                report_rel,
                json.dumps(sanitize_json(report_dict), indent=2, sort_keys=False) + "\n",
            )
            uploaded_rels.append(report_rel)

            if self._scratch_dir is not None:
                self._scratch_dir.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix="be_ledger_", dir=self._scratch_dir) as tmpdir:
                tmp = Path(tmpdir)
                duck_tmp = tmp / "ducktmp"
                trades_local = tmp / "trades.parquet"
                daily_local = tmp / "daily_returns.parquet"
                _write_rows_parquet(
                    trade_rows,
                    trades_local,
                    self.parquet_config,
                    TRADE_COLUMNS,
                    "experiments.run_trades",
                    duck_tmp=duck_tmp,
                )
                _write_rows_parquet(
                    daily_return_rows,
                    daily_local,
                    self.parquet_config,
                    DAILY_RETURN_COLUMNS,
                    "experiments.run_daily_returns",
                    duck_tmp=duck_tmp,
                )
                self.storage.upload_file(trades_local, trades_rel)
                uploaded_rels.append(trades_rel)
                self.storage.upload_file(daily_local, daily_rel)
                uploaded_rels.append(daily_rel)

                if cv_path_rows and cv_rel is not None:
                    cv_local = tmp / "cv_paths.parquet"
                    _write_rows_parquet(
                        cv_path_rows,
                        cv_local,
                        self.parquet_config,
                        CV_PATH_COLUMNS,
                        "experiments.run_cv_paths",
                        duck_tmp=duck_tmp,
                    )
                    self.storage.upload_file(cv_local, cv_rel)
                    uploaded_rels.append(cv_rel)

            final_entry = LedgerEntry(
                **{
                    **asdict(entry),
                    "report_rel_path": report_rel,
                    "trades_rel_path": trades_rel,
                    "daily_returns_rel_path": daily_rel,
                    "cv_paths_rel_path": cv_rel,
                }
            )
            self.storage.write_text_exclusive(
                ledger_rel,
                json.dumps(final_entry.to_dict(), indent=2, sort_keys=False) + "\n",
                metadata=final_entry.to_blob_metadata(),
            )
            return final_entry
        except Exception:
            _cleanup_uploaded()
            raise
