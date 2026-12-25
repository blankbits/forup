"""Command-line interface for Massive flat-files full-market ingestion and run control.

Examples:
    # Ingest full US equities market (trades + quotes + bars) for explicit dates
    massive-ingest ingest --dates 2026-12-18 2026-12-22

    # Backfill a date range for specific datasets
    massive-ingest ingest --start 2026-01-01 --end 2026-12-22 \
        --datasets us_stocks_sip/trades_v1 us_stocks_sip/quotes_v1

    # Manage background/Cloud Run runs (also called by the Web UX at forup-mi.cloud.run)
    massive-ingest runs list
    massive-ingest runs start --name "2026 Q4" --start 2026-10-01 --end 2026-12-22 --tasks 10
    massive-ingest runs show <run_id>
    massive-ingest runs pause <run_id>
    massive-ingest runs resume <run_id>
    massive-ingest runs delete <run_id>
    massive-ingest runs clear [--all]
    massive-ingest runs batch --start 2021-01-01 --end 2025-12-31 --tasks 20

    # Start the monitoring & control Web UX
    massive-ingest serve --host 0.0.0.0 --port 8080
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import signal
import sys
import threading
from pathlib import Path
from typing import TYPE_CHECKING

from massive_ingest.config import PipelineConfig, RunControlConfig, load_config
from massive_ingest.manifest import DatasetManifest
from massive_ingest.reference import (
    REFERENCE_DATASETS,
    is_reference_dataset,
    list_reference_receipts,
    sync_reference_dataset,
)
from massive_ingest.runs import RunManager, RunShardTracker, RunSpec, build_batch_plan
from massive_ingest.storage import create_storage_backend
from massive_ingest.universe import parse_dates_spec

if TYPE_CHECKING:
    from massive_ingest.massive_s3 import MassiveSource
    from massive_ingest.pipeline import IngestionPipeline, SyncSummary


def _load_dotenv_if_present(dotenv_path: Path = Path(".env")) -> None:
    """Minimal `.env` loader for local development (never overwrites existing env vars)."""
    if not dotenv_path.is_file():
        return
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def _configure_logging(level_name: str) -> None:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def _default_config_path() -> Path | None:
    env_cfg = os.getenv("FORUP_CONFIG_PATH", "").strip()
    if env_cfg:
        candidate = Path(env_cfg)
        if candidate.is_file():
            return candidate
    for candidate in (
        Path("config/pipeline.yaml"),
        Path("/app/config/pipeline.yaml"),
        Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml",
    ):
        if candidate.is_file():
            return candidate
    return None


def _parse_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got: {value}") from exc


def _read_tokens_file(path: Path | None) -> list[str]:
    if path is None:
        return []
    tokens: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.split("#", 1)[0].strip()
        if stripped:
            tokens.append(stripped)
    return tokens


def _format_bytes(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{num_bytes} B"


def _print_summary(summary: SyncSummary) -> None:
    state_note = ""
    if summary.cancelled:
        state_note = " [CANCELLED]"
    elif summary.paused:
        state_note = " [PAUSED]"
    print(
        f"Sync complete{state_note} [{summary.start_date} .. {summary.end_date}] "
        f"shard={summary.shard_index}/{summary.shard_count} | "
        f"discovered={summary.discovered} pending={summary.pending_total} "
        f"planned={summary.shard_planned} ingested={summary.ingested} "
        f"skipped={summary.skipped} failed={summary.failed} "
        f"rows={summary.total_rows:,} silver={_format_bytes(summary.total_silver_bytes)}"
    )
    for err in summary.failures:
        print(f"  ERROR: {err}", file=sys.stderr)


def _resolve_config_with_cli(config: PipelineConfig, args: argparse.Namespace) -> PipelineConfig:
    backend = getattr(args, "backend", None)
    if backend:
        return PipelineConfig(
            massive=config.massive,
            storage=config.storage,
            sync=config.sync,
            parquet=config.parquet,
            run_control=RunControlConfig(
                backend=backend,
                gcp_project=config.run_control.gcp_project,
                gcp_region=config.run_control.gcp_region,
                cloud_run_job=config.run_control.cloud_run_job,
            ),
        )
    return config


def _build_pipeline(
    config: PipelineConfig,
    args: argparse.Namespace,
    *,
    datasets: list[str] | None = None,
) -> tuple[IngestionPipeline, RunShardTracker | None]:
    from massive_ingest.pipeline import IngestionPipeline

    target_datasets = datasets or getattr(args, "datasets", None) or config.sync.datasets
    source: MassiveSource | None = None
    if any(not is_reference_dataset(d) for d in target_datasets):
        from massive_ingest.massive_s3 import MassiveS3Client

        source = MassiveS3Client(config.massive)
    storage = create_storage_backend(config.storage.root_uri)

    run_tracker: RunShardTracker | None = None
    run_id = getattr(args, "run_id", None)
    if run_id:
        run_tracker = RunShardTracker(
            storage,
            run_id,
            shard_index=args.shard_index,
            shard_count=args.shard_count,
            generation=getattr(args, "generation", 1),
        )

    pipeline = IngestionPipeline(config=config, source=source, storage=storage)
    return pipeline, run_tracker


def _run_with_signal_cancel(fn):
    """Run `fn(cancel_event)` with SIGTERM/SIGINT wired to cooperative cancellation."""
    cancel_event = threading.Event()
    is_main = threading.current_thread() is threading.main_thread()
    prev_term = None
    prev_int = None

    def _handle_signal(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).warning(
            "Received signal %s; cancelling active ingestion cleanly",
            signum,
        )
        cancel_event.set()

    if is_main:
        prev_term = signal.getsignal(signal.SIGTERM)
        prev_int = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)
    try:
        return fn(cancel_event)
    finally:
        if is_main:
            signal.signal(signal.SIGTERM, prev_term)
            signal.signal(signal.SIGINT, prev_int)


def _cmd_sync(args: argparse.Namespace, config: PipelineConfig) -> int:
    pipeline, run_tracker = _build_pipeline(config, args)
    keep_bronze = True if getattr(args, "keep_bronze", False) else None
    summary = _run_with_signal_cancel(
        lambda cancel_event: pipeline.sync_recent(
            datasets=args.datasets,
            lookback_days=args.lookback_days,
            as_of_date=args.as_of,
            shard_index=args.shard_index,
            shard_count=args.shard_count,
            workers=args.workers,
            force=args.force,
            dry_run=args.dry_run,
            keep_bronze=keep_bronze,
            run_tracker=run_tracker,
            cancel_event=cancel_event,
        )
    )
    _print_summary(summary)
    return 1 if summary.failed > 0 else 0


def _cmd_ingest(args: argparse.Namespace, config: PipelineConfig) -> int:
    target_datasets = args.datasets or config.sync.datasets
    date_tokens = list(getattr(args, "dates", None) or ())
    date_tokens.extend(_read_tokens_file(getattr(args, "dates_file", None)))
    all_reference = all(is_reference_dataset(d) for d in target_datasets)
    if all_reference and not date_tokens and args.start is None and args.end is None:
        start_date = end_date = dt.datetime.now(dt.UTC).date()
        explicit_dates = None
    else:
        start_date, end_date, explicit_dates = parse_dates_spec(
            date_tokens or None,
            start=args.start,
            end=args.end,
        )
    pipeline, run_tracker = _build_pipeline(config, args, datasets=list(target_datasets))
    keep_bronze = True if getattr(args, "keep_bronze", False) else None
    summary = _run_with_signal_cancel(
        lambda cancel_event: pipeline.sync_range(
            start_date=start_date,
            end_date=end_date,
            datasets=args.datasets,
            explicit_dates=explicit_dates,
            shard_index=args.shard_index,
            shard_count=args.shard_count,
            workers=args.workers,
            force=args.force,
            dry_run=args.dry_run,
            keep_bronze=keep_bronze,
            run_tracker=run_tracker,
            cancel_event=cancel_event,
        )
    )
    _print_summary(summary)
    return 1 if summary.failed > 0 else 0


def _cmd_sync_reference(args: argparse.Namespace, config: PipelineConfig) -> int:
    storage = create_storage_backend(config.storage.root_uri)
    datasets = list(args.datasets or REFERENCE_DATASETS)
    as_json = bool(getattr(args, "json", False))
    results: list[dict[str, object]] = []
    failed = 0

    def _run(cancel_event: threading.Event) -> None:
        nonlocal failed
        for ds in datasets:
            try:
                res = sync_reference_dataset(
                    ds,
                    storage,
                    dry_run=bool(args.dry_run),
                    cancel_event=cancel_event,
                )
            except Exception as exc:  # noqa: BLE001
                failed += 1
                results.append({"dataset": ds, "ok": False, "error": str(exc)})
                if not as_json:
                    print(f"  ERROR [{ds}]: {exc}", file=sys.stderr)
                continue
            results.append(
                {
                    "dataset": res.dataset,
                    "ok": True,
                    "dry_run": res.dry_run,
                    "bronze_uri": res.bronze_uri,
                    "receipt_uri": res.receipt_uri,
                    "bronze_sha256": res.bronze_sha256,
                    "bronze_size_bytes": res.bronze_size_bytes,
                    "record_count": res.record_count,
                    "page_count": res.page_count,
                    "ingested_at_utc": res.ingested_at_utc,
                    "endpoint": res.endpoint,
                }
            )
            if not as_json:
                if res.dry_run:
                    print(f"[DRY RUN] Would sync {res.dataset} -> {res.bronze_uri}")
                else:
                    print(
                        f"Synced {res.dataset}: {res.record_count:,} records "
                        f"({res.page_count} pages, {_format_bytes(res.bronze_size_bytes)}) "
                        f"-> {res.bronze_uri}"
                    )

    _run_with_signal_cancel(_run)
    if as_json:
        _emit_json({"storage_uri": storage.root_uri, "results": results, "failed": failed})
    return 1 if failed > 0 else 0


def _cmd_status(args: argparse.Namespace, config: PipelineConfig) -> int:
    storage = create_storage_backend(config.storage.root_uri)
    datasets = args.datasets or config.sync.datasets
    print(f"Storage root: {storage.root_uri}")
    for dataset in datasets:
        if is_reference_dataset(dataset):
            continue
        manifest = DatasetManifest.load(dataset, storage)
        if not manifest.fingerprints:
            print(f"  {dataset}: 0 trading days ingested")
            continue
        dates = sorted(manifest.fingerprints)
        total_rows = sum(fp.row_count for fp in manifest.fingerprints.values())
        total_silver = sum(fp.silver_size_bytes for fp in manifest.fingerprints.values())
        legacy_count = sum(1 for fp in manifest.fingerprints.values() if not fp.full_market)
        legacy_note = f" ({legacy_count} legacy filtered)" if legacy_count else ""
        print(
            f"  {dataset}: {len(dates)} days ({dates[0]} .. {dates[-1]}){legacy_note}, "
            f"{total_rows:,} rows, {_format_bytes(total_silver)} silver"
        )
    ref_receipts = list_reference_receipts(storage)
    if ref_receipts:
        print("Reference datasets:")
        for rec in ref_receipts:
            v_flag = "verified" if rec.get("verified") else "unverified"
            print(
                f"  {rec['dataset']}: {int(rec['record_count']):,} records, "
                f"{_format_bytes(int(rec['bronze_size_bytes']))} bronze, "
                f"ingested={rec['ingested_at_utc']} ({v_flag})"
            )
    return 0


def _emit_json(payload: object) -> None:
    print(json.dumps(payload, indent=2))


def _cmd_runs(
    args: argparse.Namespace,
    config: PipelineConfig,
    config_path: Path | None,
) -> int:
    manager = RunManager.from_config(
        config,
        backend_override=getattr(args, "backend", None),
        config_path=config_path,
    )
    action = args.runs_command
    as_json = bool(getattr(args, "json", False))

    if action == "list":
        runs = manager.list_runs(reconcile=True)
        if as_json:
            _emit_json({"backend": manager.backend_name, "runs": runs})
        elif not runs:
            print("No ingestion runs recorded.")
        else:
            for r in runs:
                s = r["summary"]
                print(
                    f"{r['run_id']}  {r['status']:<10}  "
                    f"ing={s['ingested']} skip={s['skipped']} fail={s['failed']} "
                    f"rows={s['rows']:,}  {r['name']}"
                )
        return 0

    if action == "show":
        data = manager.get_run(args.run_id, reconcile=True)
        if as_json:
            _emit_json(data)
        else:
            s = data["summary"]
            print(f"Run:     {data['run_id']} ({data['name']})")
            print(
                f"Status:  {data['status']} "
                f"(control={data['control']}, gen={data['generation']})"
            )
            print(f"Command: {data['cli_command']}")
            print(
                f"Totals:  discovered={s['discovered']} planned={s['planned']} "
                f"ingested={s['ingested']} skipped={s['skipped']} failed={s['failed']} "
                f"rows={s['rows']:,} silver={_format_bytes(s['silver_bytes'])}"
            )
        return 0

    if action == "start":
        date_tokens = list(args.dates or ())
        date_tokens.extend(_read_tokens_file(args.dates_file))
        spec = RunSpec(
            datasets=tuple(args.datasets or config.sync.datasets),
            dates=tuple(date_tokens),
            start_date=args.start.isoformat() if args.start else None,
            end_date=args.end.isoformat() if args.end else None,
            tasks=args.tasks,
            workers=args.workers or config.sync.workers,
            force=args.force,
            keep_bronze=args.keep_bronze,
            dry_run=args.dry_run,
            name=args.name or "",
        )
        data = manager.start_run(spec)
        if as_json:
            _emit_json(data)
        else:
            print(f"Started run {data['run_id']} [{data['status']}] via {data['backend']}")
            print(f"  {data['cli_command']}")
        return 0

    if action == "pause":
        data = manager.pause_run(args.run_id)
        if as_json:
            _emit_json(data)
        else:
            print(f"Pause requested for {data['run_id']} (status={data['status']})")
        return 0

    if action == "resume":
        data = manager.resume_run(args.run_id)
        if as_json:
            _emit_json(data)
        else:
            print(f"Resumed {data['run_id']} (gen={data['generation']}, status={data['status']})")
        return 0

    if action == "delete":
        data = manager.delete_run(args.run_id)
        if as_json:
            _emit_json(data)
        else:
            print(f"Deleted run {data['run_id']} (deleted={data['deleted']})")
        return 0

    if action == "clear":
        data = manager.clear_runs(include_active=bool(args.all))
        if as_json:
            _emit_json(data)
        else:
            print(
                f"Cleared {data['cleared']} run(s) "
                f"(deleted {data['deleted_objects']} objects, "
                f"skipped {len(data['skipped_active'])} active)"
            )
        return 0

    if action == "batch":
        datasets = tuple(args.datasets or config.sync.datasets)
        specs = build_batch_plan(
            args.start,
            args.end,
            datasets,
            tasks=args.tasks,
            bars_workers=args.bars_workers,
            workers=args.workers,
            order=args.order,
            bars_first=not args.no_bars_first,
            force=args.force,
            keep_bronze=args.keep_bronze,
        )
        if args.dry_run:
            if as_json:
                _emit_json({"total": len(specs), "slices": [sp.to_dict() for sp in specs]})
            else:
                print(f"Planned {len(specs)} batch slice(s):")
                for idx, sp in enumerate(specs, start=1):
                    ds_label = ",".join(d.rsplit("/", 1)[-1] for d in sp.datasets)
                    print(
                        f"  {idx:>2}. {sp.name:<32} {sp.start_date}..{sp.end_date}  "
                        f"tasks={sp.tasks} workers={sp.workers}  [{ds_label}]"
                    )
            return 0

        source: MassiveSource | None = None
        if os.getenv("MASSIVE_S3_ACCESS_KEY_ID") and os.getenv("MASSIVE_S3_SECRET_ACCESS_KEY"):
            from massive_ingest.massive_s3 import MassiveS3Client

            source = MassiveS3Client(config.massive)
        else:
            logging.getLogger(__name__).warning(
                "Massive S3 credentials not set; skipping slice pre-checks "
                "(each launched run will still skip verified files internally)."
            )

        result = manager.run_batch(
            specs,
            source=source,
            poll_seconds=args.poll_seconds,
            max_resumes=args.max_resumes,
        )
        if as_json:
            _emit_json(result)
        else:
            print(
                f"Batch {result['status']}: "
                f"completed={len(result['completed'])} "
                f"skipped={len(result['skipped'])} "
                f"failed={len(result['failed'])} "
                f"total={result['total']}"
            )
        ok_statuses = {"completed", "stopped_by_user", "stopped_by_signal"}
        return 0 if result["status"] in ok_statuses else 1

    raise ValueError(f"Unknown runs command: {action}")


def _cmd_serve(
    args: argparse.Namespace,
    config: PipelineConfig,
    config_path: Path | None,
) -> int:
    from massive_ingest.web import serve

    serve(
        config=config,
        host=args.host,
        port=args.port,
        config_path=config_path,
        backend_override=args.backend,
    )
    return 0


def _add_global_flags(target: argparse.ArgumentParser, *, is_subparser: bool) -> None:
    default_cfg = argparse.SUPPRESS if is_subparser else None
    default_lvl = argparse.SUPPRESS if is_subparser else os.getenv("FORUP_LOG_LEVEL", "INFO")
    target.add_argument(
        "--config",
        type=Path,
        default=default_cfg,
        help="Path to pipeline YAML config (default: config/pipeline.yaml if present).",
    )
    target.add_argument(
        "--log-level",
        default=default_lvl,
        help="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )


def _add_scope_flags(target: argparse.ArgumentParser) -> None:
    target.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        help="Override configured dataset list (default includes raw trades_v1 + quotes_v1).",
    )
    target.add_argument(
        "--force",
        action="store_true",
        help="Re-ingest even if existing full-market Parquet file and receipt are verified.",
    )
    target.add_argument(
        "--keep-bronze",
        action="store_true",
        help="Also archive full-market raw .csv.gz files under bronze/.",
    )
    target.add_argument(
        "--dry-run",
        action="store_true",
        help="Verify existing files and list what would be ingested without writing.",
    )


def _add_exec_flags(target: argparse.ArgumentParser) -> None:
    default_shard_index = int(os.getenv("CLOUD_RUN_TASK_INDEX", "0"))
    default_shard_count = int(os.getenv("CLOUD_RUN_TASK_COUNT", "1"))
    target.add_argument(
        "--shard-index",
        type=int,
        default=default_shard_index,
        help="0-based shard index (default: $CLOUD_RUN_TASK_INDEX or 0).",
    )
    target.add_argument(
        "--shard-count",
        type=int,
        default=default_shard_count,
        help="Total shard count (default: $CLOUD_RUN_TASK_COUNT or 1).",
    )
    target.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Intra-task worker threads (default from config).",
    )
    target.add_argument(
        "--run-id",
        default=None,
        help="Optional run ID for reporting live shard progress & pause/cancel checkpoints.",
    )
    target.add_argument(
        "--generation",
        type=int,
        default=1,
        help="Run generation counter (incremented on resume).",
    )


def _add_date_flags(target: argparse.ArgumentParser) -> None:
    target.add_argument(
        "--dates",
        nargs="+",
        default=None,
        help="Explicit dates or spans (e.g. 2026-12-18 2026-12-21 or 2026-12-01..2026-12-05).",
    )
    target.add_argument(
        "--dates-file",
        type=Path,
        default=None,
        help="Path to file containing dates (one per line or comma-separated).",
    )
    target.add_argument("--start", type=_parse_date, default=None, help="Range start YYYY-MM-DD.")
    target.add_argument("--end", type=_parse_date, default=None, help="Range end YYYY-MM-DD.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="massive-ingest",
        description="Massive flat-files full-market ingestion CLI, run controller, and Web UX.",
    )
    _add_global_flags(parser, is_subparser=False)

    subparsers = parser.add_subparsers(dest="command", required=True)

    sync_parser = subparsers.add_parser(
        "sync",
        help="Daily incremental sync over the trailing lookback window.",
    )
    _add_global_flags(sync_parser, is_subparser=True)
    sync_parser.add_argument("--lookback-days", type=int, default=None)
    sync_parser.add_argument("--as-of", type=_parse_date, default=None)
    _add_scope_flags(sync_parser)
    _add_exec_flags(sync_parser)

    for name, help_text in (
        ("ingest", "Ingest full-market data for an explicit date list or range."),
        ("backfill", "Alias for `ingest`: backfill an explicit date range or list."),
    ):
        p = subparsers.add_parser(name, help=help_text)
        _add_global_flags(p, is_subparser=True)
        _add_date_flags(p)
        _add_scope_flags(p)
        _add_exec_flags(p)

    sync_ref_parser = subparsers.add_parser(
        "sync-reference",
        help="Sync Massive REST reference snapshots (splits_v1, tickers_v3) into bronze/.",
    )
    _add_global_flags(sync_ref_parser, is_subparser=True)
    sync_ref_parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        help="Reference datasets to sync (default: reference/splits_v1 reference/tickers_v3).",
    )
    sync_ref_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print target Bronze URIs without calling the Massive REST API.",
    )
    sync_ref_parser.add_argument("--json", action="store_true")

    status_parser = subparsers.add_parser(
        "status",
        help="Summarize ingested dates, row counts, and Parquet sizes from receipts.",
    )
    _add_global_flags(status_parser, is_subparser=True)
    status_parser.add_argument("--datasets", nargs="+", default=None)

    runs_parser = subparsers.add_parser(
        "runs",
        help="List, inspect, start, pause, resume, delete, and clear ingestion runs.",
    )
    _add_global_flags(runs_parser, is_subparser=True)
    runs_sub = runs_parser.add_subparsers(dest="runs_command", required=True)

    for r_action in ("list", "show", "pause", "resume", "delete"):
        rp = runs_sub.add_parser(r_action)
        _add_global_flags(rp, is_subparser=True)
        rp.add_argument("--backend", choices=("auto", "cloud_run", "local"), default=None)
        rp.add_argument("--json", action="store_true")
        if r_action != "list":
            rp.add_argument("run_id")

    clear_rp = runs_sub.add_parser(
        "clear",
        help="Clear run history metadata under _meta/_runs/ (keeps ingested Parquet data).",
    )
    _add_global_flags(clear_rp, is_subparser=True)
    clear_rp.add_argument("--backend", choices=("auto", "cloud_run", "local"), default=None)
    clear_rp.add_argument("--json", action="store_true")
    clear_rp.add_argument(
        "--all",
        action="store_true",
        help="Also cancel and clear active runs (by default active runs are kept).",
    )

    start_rp = runs_sub.add_parser("start", help="Launch a new full-market ingestion run.")
    _add_global_flags(start_rp, is_subparser=True)
    start_rp.add_argument("--name", default=None)
    start_rp.add_argument("--tasks", type=int, default=1)
    start_rp.add_argument("--workers", type=int, default=None)
    start_rp.add_argument("--backend", choices=("auto", "cloud_run", "local"), default=None)
    start_rp.add_argument("--json", action="store_true")
    _add_date_flags(start_rp)
    _add_scope_flags(start_rp)

    batch_rp = runs_sub.add_parser(
        "batch",
        help="Run a sequential queue of yearly/half-year/quarterly slices.",
    )
    _add_global_flags(batch_rp, is_subparser=True)
    batch_rp.add_argument("--start", type=_parse_date, required=True, help="Start YYYY-MM-DD.")
    batch_rp.add_argument("--end", type=_parse_date, required=True, help="End YYYY-MM-DD.")
    batch_rp.add_argument("--datasets", nargs="+", default=None)
    batch_rp.add_argument("--tasks", type=int, default=20)
    batch_rp.add_argument("--workers", type=int, default=1)
    batch_rp.add_argument("--bars-workers", type=int, default=2)
    batch_rp.add_argument(
        "--order",
        choices=("newest-first", "oldest-first"),
        default="newest-first",
    )
    batch_rp.add_argument("--no-bars-first", action="store_true")
    batch_rp.add_argument("--poll-seconds", type=float, default=25.0)
    batch_rp.add_argument("--max-resumes", type=int, default=2)
    batch_rp.add_argument("--force", action="store_true")
    batch_rp.add_argument("--keep-bronze", action="store_true")
    batch_rp.add_argument("--dry-run", action="store_true")
    batch_rp.add_argument("--backend", choices=("auto", "cloud_run", "local"), default=None)
    batch_rp.add_argument("--json", action="store_true")

    serve_parser = subparsers.add_parser(
        "serve",
        help="Serve the Massive Ingest monitoring & control Web UX.",
    )
    _add_global_flags(serve_parser, is_subparser=True)
    serve_parser.add_argument("--host", default="0.0.0.0")
    serve_parser.add_argument("--port", type=int, default=int(os.getenv("PORT", "8080")))
    serve_parser.add_argument("--backend", choices=("auto", "cloud_run", "local"), default=None)

    return parser


def main(argv: list[str] | None = None) -> int:
    _load_dotenv_if_present()
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    config_path = args.config if args.config is not None else _default_config_path()
    config = _resolve_config_with_cli(load_config(config_path), args)

    try:
        if args.command == "sync":
            return _cmd_sync(args, config)
        if args.command == "sync-reference":
            return _cmd_sync_reference(args, config)
        if args.command in {"ingest", "backfill"}:
            return _cmd_ingest(args, config)
        if args.command == "status":
            return _cmd_status(args, config)
        if args.command == "runs":
            return _cmd_runs(args, config, config_path)
        if args.command == "serve":
            return _cmd_serve(args, config, config_path)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
