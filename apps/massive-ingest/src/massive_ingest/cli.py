"""Command-line interface for Massive flat-files market-data ingestion.

Examples:
    # Daily incremental sync (run by Cloud Scheduler or local cron)
    massive-ingest sync

    # Preview what would be synced without downloading
    massive-ingest sync --dry-run

    # Historical range backfill filtered to point-in-time S&P 500 constituents
    massive-ingest backfill --start 2020-01-01 --end 2026-12-21 --universes SP500

    # Unfiltered full-market backfill
    massive-ingest backfill --start 2026-12-01 --end 2026-12-21 --universes all

    # Inspect per-day receipt status
    massive-ingest status
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
from pathlib import Path

from massive_ingest.config import PipelineConfig, UniverseConfig, load_config, resolve_refdata_uri
from massive_ingest.manifest import DatasetManifest
from massive_ingest.massive_s3 import MassiveS3Client
from massive_ingest.pipeline import IngestionPipeline, SyncSummary
from massive_ingest.storage import create_storage_backend
from massive_ingest.universe import UniverseCatalog, normalize_universe_names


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


def _format_bytes(num_bytes: int) -> str:
    size = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{num_bytes} B"


def _print_summary(summary: SyncSummary) -> None:
    universe_label = ",".join(summary.universes) if summary.universes else "ALL"
    print(
        f"Sync complete [{summary.start_date} .. {summary.end_date}] "
        f"universes={universe_label} shard={summary.shard_index}/{summary.shard_count} | "
        f"discovered={summary.discovered} pending={summary.pending_total} "
        f"planned={summary.shard_planned} ingested={summary.ingested} "
        f"skipped={summary.skipped} failed={summary.failed} "
        f"rows={summary.total_rows:,} silver={_format_bytes(summary.total_silver_bytes)}"
    )
    for err in summary.failures:
        print(f"  ERROR: {err}", file=sys.stderr)


def _resolve_config_with_cli(config: PipelineConfig, args: argparse.Namespace) -> PipelineConfig:
    refdata_uri = getattr(args, "refdata_uri", None)
    if refdata_uri:
        return PipelineConfig(
            massive=config.massive,
            storage=config.storage,
            universe=UniverseConfig(
                refdata_uri=refdata_uri,
                names=config.universe.names,
                carry_forward_latest=config.universe.carry_forward_latest,
            ),
            sync=config.sync,
            parquet=config.parquet,
        )
    return config


def _build_pipeline(
    config: PipelineConfig,
    args: argparse.Namespace,
) -> tuple[IngestionPipeline, tuple[str, ...]]:
    source = MassiveS3Client(config.massive)
    storage = create_storage_backend(config.storage.root_uri)
    raw_universes = args.universes if args.universes is not None else config.universe.names
    target_universes = normalize_universe_names(raw_universes)

    catalog: UniverseCatalog | None = None
    if target_universes:
        refdata_uri = resolve_refdata_uri(config.storage.root_uri, config.universe.refdata_uri)
        catalog = UniverseCatalog.load(refdata_uri)

    pipeline = IngestionPipeline(
        config=config,
        source=source,
        storage=storage,
        universe_catalog=catalog,
    )
    return pipeline, target_universes


def _cmd_sync(args: argparse.Namespace, config: PipelineConfig) -> int:
    pipeline, target_universes = _build_pipeline(config, args)
    carry_forward = False if args.no_carry_forward else None
    summary = pipeline.sync_recent(
        datasets=args.datasets,
        universes=list(target_universes),
        lookback_days=args.lookback_days,
        as_of_date=args.as_of,
        shard_index=args.shard_index,
        shard_count=args.shard_count,
        workers=args.workers,
        carry_forward_latest=carry_forward,
        force=args.force,
        dry_run=args.dry_run,
    )
    _print_summary(summary)
    return 1 if summary.failed > 0 else 0


def _cmd_backfill(args: argparse.Namespace, config: PipelineConfig) -> int:
    pipeline, target_universes = _build_pipeline(config, args)
    carry_forward = False if args.no_carry_forward else None
    summary = pipeline.sync_range(
        start_date=args.start,
        end_date=args.end,
        datasets=args.datasets,
        universes=list(target_universes),
        shard_index=args.shard_index,
        shard_count=args.shard_count,
        workers=args.workers,
        carry_forward_latest=carry_forward,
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
        if not manifest.fingerprints:
            print(f"  {dataset}: 0 trading days ingested")
            continue
        dates = sorted(manifest.fingerprints)
        total_rows = sum(fp.row_count for fp in manifest.fingerprints.values())
        total_silver = sum(fp.silver_size_bytes for fp in manifest.fingerprints.values())
        universe_sets = sorted(
            {
                ",".join(fp.universes) if fp.universes else "ALL"
                for fp in manifest.fingerprints.values()
            }
        )
        print(
            f"  {dataset}: {len(dates)} days ({dates[0]} .. {dates[-1]}), "
            f"universes=[{'; '.join(universe_sets)}], "
            f"{total_rows:,} rows, {_format_bytes(total_silver)} silver"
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


def _add_run_flags(target: argparse.ArgumentParser) -> None:
    default_shard_index = int(os.getenv("CLOUD_RUN_TASK_INDEX", "0"))
    default_shard_count = int(os.getenv("CLOUD_RUN_TASK_COUNT", "1"))
    target.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        help="Override configured dataset list (e.g. us_stocks_sip/trades_v1).",
    )
    target.add_argument(
        "--universes",
        nargs="+",
        default=None,
        help="Index names from market-metadata (e.g. SP500 NDX), or 'all' for unfiltered.",
    )
    target.add_argument(
        "--refdata-uri",
        default=None,
        help="Override market-metadata refdata URI (local path or gs://.../refdata).",
    )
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
        "--no-carry-forward",
        action="store_true",
        help="Fail instead of carrying forward open-ended constituents past coverage_end.",
    )
    target.add_argument(
        "--force",
        action="store_true",
        help="Re-ingest even if ETag, schema_version, and universe_hash match.",
    )
    target.add_argument(
        "--dry-run",
        action="store_true",
        help="List files that would be ingested without downloading or writing.",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="massive-ingest",
        description="Massive flat-files ingestion and quant data pipeline.",
    )
    _add_global_flags(parser, is_subparser=False)

    subparsers = parser.add_subparsers(dest="command", required=True)

    sync_parser = subparsers.add_parser(
        "sync",
        help="Daily incremental sync over the trailing lookback window.",
    )
    _add_global_flags(sync_parser, is_subparser=True)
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
    _add_run_flags(sync_parser)

    backfill_parser = subparsers.add_parser(
        "backfill",
        help="Backfill an explicit inclusive date range.",
    )
    _add_global_flags(backfill_parser, is_subparser=True)
    backfill_parser.add_argument("--start", type=_parse_date, required=True, help="YYYY-MM-DD")
    backfill_parser.add_argument("--end", type=_parse_date, required=True, help="YYYY-MM-DD")
    _add_run_flags(backfill_parser)

    status_parser = subparsers.add_parser(
        "status",
        help="Summarize ingested dates, universes, row counts, and Parquet sizes from receipts.",
    )
    _add_global_flags(status_parser, is_subparser=True)
    status_parser.add_argument("--datasets", nargs="+", default=None)

    return parser


def main(argv: list[str] | None = None) -> int:
    _load_dotenv_if_present()
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    config_path = args.config if args.config is not None else _default_config_path()
    config = _resolve_config_with_cli(load_config(config_path), args)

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
