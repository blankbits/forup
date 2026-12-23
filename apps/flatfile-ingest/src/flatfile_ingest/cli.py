"""Command-line interface for Massive flat-files market-data ingestion.

Examples:
    # Daily incremental sync (run by Cloud Scheduler or local cron)
    flatfile-ingest sync

    # Preview what would be synced without downloading
    flatfile-ingest sync --dry-run

    # Historical range backfill
    flatfile-ingest backfill --start 2026-12-01 --end 2026-12-21 --datasets us_stocks_sip/trades_v1

    # Inspect manifest status
    flatfile-ingest status
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
from pathlib import Path

from flatfile_ingest.config import PipelineConfig, load_config
from flatfile_ingest.manifest import DatasetManifest
from flatfile_ingest.massive_s3 import MassiveS3Client
from flatfile_ingest.pipeline import IngestionPipeline, SyncSummary
from flatfile_ingest.storage import create_storage_backend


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
    candidate = Path("config/pipeline.yaml")
    if candidate.is_file():
        return candidate
    app_candidate = Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml"
    return app_candidate if app_candidate.is_file() else None


def _parse_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got: {value}") from exc


def _format_bytes(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{num_bytes} B"


def _print_summary(summary: SyncSummary) -> None:
    print(
        f"Sync complete [{summary.start_date} .. {summary.end_date}] | "
        f"discovered={summary.discovered} ingested={summary.ingested} "
        f"skipped={summary.skipped} failed={summary.failed} "
        f"rows={summary.total_rows:,} silver={_format_bytes(summary.total_silver_bytes)}"
    )
    for err in summary.failures:
        print(f"  ERROR: {err}", file=sys.stderr)


def _cmd_sync(args: argparse.Namespace, config: PipelineConfig) -> int:
    source = MassiveS3Client(config.massive)
    storage = create_storage_backend(config.storage.root_uri)
    pipeline = IngestionPipeline(config=config, source=source, storage=storage)
    summary = pipeline.sync_recent(
        datasets=args.datasets,
        lookback_days=args.lookback_days,
        as_of_date=args.as_of,
        force=args.force,
        dry_run=args.dry_run,
    )
    _print_summary(summary)
    return 1 if summary.failed > 0 else 0


def _cmd_backfill(args: argparse.Namespace, config: PipelineConfig) -> int:
    source = MassiveS3Client(config.massive)
    storage = create_storage_backend(config.storage.root_uri)
    pipeline = IngestionPipeline(config=config, source=source, storage=storage)
    summary = pipeline.sync_range(
        start_date=args.start,
        end_date=args.end,
        datasets=args.datasets,
        force=args.force,
        dry_run=args.dry_run,
    )
    _print_summary(summary)
    return 1 if summary.failed > 0 else 0


def _cmd_status(args: argparse.Namespace, config: PipelineConfig) -> int:
    storage = create_storage_backend(config.storage.root_uri)
    datasets = args.datasets or config.sync.datasets
    print(f"Storage root: {storage.root_uri}")
    for dataset in datasets:
        manifest = DatasetManifest.load(dataset, storage)
        if not manifest.entries:
            print(f"  {dataset}: 0 trading days ingested")
            continue
        dates = sorted(manifest.entries)
        total_rows = sum(e.row_count for e in manifest.entries.values())
        total_silver = sum(e.silver_size_bytes for e in manifest.entries.values())
        print(
            f"  {dataset}: {len(dates)} days ({dates[0]} .. {dates[-1]}), "
            f"{total_rows:,} rows, {_format_bytes(total_silver)} silver"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="flatfile-ingest",
        description="Massive flat-files ingestion and quant data pipeline.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Path to pipeline YAML config (default: config/pipeline.yaml if present).",
    )
    parser.add_argument(
        "--log-level",
        default=os.getenv("FORUP_LOG_LEVEL", "INFO"),
        help="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    sync_parser = subparsers.add_parser(
        "sync",
        help="Daily incremental sync over the trailing lookback window.",
    )
    sync_parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        help="Override configured dataset list (e.g. us_stocks_sip/trades_v1).",
    )
    sync_parser.add_argument(
        "--lookback-days",
        type=int,
        default=None,
        help="Override trailing calendar days to scan (default from config).",
    )
    sync_parser.add_argument(
        "--as-of",
        type=_parse_date,
        default=None,
        help="Override reference date YYYY-MM-DD (default: today in America/New_York).",
    )
    sync_parser.add_argument("--force", action="store_true", help="Re-ingest even if ETag matches.")
    sync_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List files that would be ingested without downloading or writing.",
    )

    backfill_parser = subparsers.add_parser(
        "backfill",
        help="Backfill an explicit inclusive date range.",
    )
    backfill_parser.add_argument("--start", type=_parse_date, required=True, help="YYYY-MM-DD")
    backfill_parser.add_argument("--end", type=_parse_date, required=True, help="YYYY-MM-DD")
    backfill_parser.add_argument("--datasets", nargs="+", default=None)
    backfill_parser.add_argument("--force", action="store_true")
    backfill_parser.add_argument("--dry-run", action="store_true")

    status_parser = subparsers.add_parser(
        "status",
        help="Summarize ingested dates, row counts, and Parquet sizes from manifests.",
    )
    status_parser.add_argument("--datasets", nargs="+", default=None)

    return parser


def main(argv: list[str] | None = None) -> int:
    _load_dotenv_if_present()
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    config_path = args.config if args.config is not None else _default_config_path()
    config = load_config(config_path)

    if args.command == "sync":
        return _cmd_sync(args, config)
    if args.command == "backfill":
        return _cmd_backfill(args, config)
    if args.command == "status":
        return _cmd_status(args, config)
    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
