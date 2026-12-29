"""Command-line interface for `apps/derived-market-data`.

Examples:
    derived-market-data build-bars --start 2024-06-10 --end 2024-06-14
    derived-market-data build-benchmark --start 2024-06-10 --end 2024-06-14
    derived-market-data build-baselines --start 2024-06-10 --end 2024-06-14
    derived-market-data run --start 2024-06-10 --end 2024-06-14 --stages bars,benchmark,baselines
    derived-market-data status
    derived-market-data validate --start 2024-06-13 --end 2024-06-14
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import replace
from pathlib import Path

from forup_lake.cli_utils import (
    configure_logging as _configure_logging,
)
from forup_lake.cli_utils import (
    format_bytes as _format_bytes,
)
from forup_lake.cli_utils import (
    parse_iso_date as _parse_date,
)
from forup_lake.cli_utils import (
    run_with_signal_cancel as _run_with_signal_cancel,
)
from forup_lake.manifest import StageManifest
from forup_lake.storage import create_storage_backend

from derived_market_data.bars import TRADES_1S_STAGE
from derived_market_data.baselines import SESSION_LEVELS_STAGE
from derived_market_data.benchmarks import EW_BENCHMARK_STAGE
from derived_market_data.config import DerivedMarketDataConfig, load_config
from derived_market_data.pipeline import (
    ALL_STAGE_IDS,
    DerivedMarketDataPipeline,
    StageRunSummary,
    expand_stage_names,
    parse_trading_dates,
)
from derived_market_data.validate import validate_derived_dates


def _default_config_path() -> Path | None:
    env_cfg = os.getenv("FORUP_CONFIG_PATH", "").strip()
    if env_cfg:
        cand = Path(env_cfg)
        if cand.is_file():
            return cand
    for cand in (
        Path("config/pipeline.yaml"),
        Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml",
    ):
        if cand.is_file():
            return cand
    return None


def _apply_cli_overrides(
    config: DerivedMarketDataConfig, args: argparse.Namespace
) -> DerivedMarketDataConfig:
    storage = config.storage
    universe = config.universe

    storage_uri = getattr(args, "storage_uri", None)
    if storage_uri:
        storage = replace(storage, root_uri=str(storage_uri))
    universe_id = getattr(args, "universe", None)
    if universe_id:
        universe = replace(universe, universe_id=str(universe_id).upper())

    return replace(config, storage=storage, universe=universe)


def _print_summary(summary: StageRunSummary) -> None:
    note = " [CANCELLED]" if summary.cancelled else ""
    print(
        f"[{summary.stage}]{note} shard={summary.shard_index}/{summary.shard_count} | "
        f"planned={summary.shard_planned}/{summary.total_dates} "
        f"built={summary.built} skipped={summary.skipped} failed={summary.failed} "
        f"rows={summary.total_rows:,} size={_format_bytes(summary.total_bytes)}"
    )
    for err in summary.failures:
        print(f"  ERROR: {err}", file=sys.stderr)


def _run_stages_cmd(
    stages: list[str],
    args: argparse.Namespace,
    config: DerivedMarketDataConfig,
) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    pipeline = DerivedMarketDataPipeline(config)
    summaries = _run_with_signal_cancel(
        lambda cancel_event: pipeline.run_stages(
            stages,
            dates,
            include_warmup=bool(getattr(args, "include_warmup", False)),
            shard_index=args.shard_index,
            shard_count=args.shard_count,
            force=args.force,
            dry_run=args.dry_run,
            cancel_event=cancel_event,
        )
    )
    cancelled_any = False
    failed_any = False
    for summary in summaries:
        _print_summary(summary)
        if summary.cancelled:
            cancelled_any = True
        if summary.failed > 0:
            failed_any = True
    if cancelled_any:
        return 143
    return 1 if failed_any else 0


def _cmd_status(args: argparse.Namespace, config: DerivedMarketDataConfig) -> int:
    derived_storage = create_storage_backend(config.storage.resolved_derived_uri())
    stages = expand_stage_names(args.stages) if args.stages else list(ALL_STAGE_IDS)
    print(f"Derived storage: {derived_storage.root_uri}")
    for stage in stages:
        manifest = StageManifest.load(stage, derived_storage)
        if not manifest.fingerprints:
            print(f"  {stage:<20} 0 trading days")
            continue
        days = sorted(manifest.fingerprints)
        total_rows = sum(fp.row_count for fp in manifest.fingerprints.values())
        total_bytes = sum(fp.output_size_bytes for fp in manifest.fingerprints.values())
        print(
            f"  {stage:<20} {len(days):>4} days ({days[0]} .. {days[-1]}), "
            f"{total_rows:,} rows, {_format_bytes(total_bytes)}"
        )
    return 0


def _cmd_validate(args: argparse.Namespace, config: DerivedMarketDataConfig) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    derived_storage = create_storage_backend(config.storage.resolved_derived_uri())
    report = validate_derived_dates(
        dates,
        config=config,
        derived_storage=derived_storage,
        require_all=bool(args.require_all),
        allow_empty=bool(args.allow_empty),
    )
    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        status = "PASSED" if report.ok else "FAILED"
        print(
            f"Validation {status}: dates_checked={report.dates_checked} "
            f"tables_checked={report.tables_checked} issues={len(report.issues)}"
        )
        for item in report.issues:
            print(f"  [{item.stage}] {item.trading_date} ({item.rule}): {item.detail}")
    return 0 if report.ok else 1


def _add_global_flags(target: argparse.ArgumentParser, *, is_subparser: bool) -> None:
    default_cfg = argparse.SUPPRESS if is_subparser else None
    default_lvl = argparse.SUPPRESS if is_subparser else os.getenv("FORUP_LOG_LEVEL", "INFO")
    default_uri = argparse.SUPPRESS if is_subparser else None
    default_uni = argparse.SUPPRESS if is_subparser else None
    target.add_argument("--config", type=Path, default=default_cfg, help="Path to YAML config.")
    target.add_argument("--log-level", default=default_lvl, help="Logging level.")
    target.add_argument(
        "--storage-uri",
        default=default_uri,
        help="Lake root URI containing massive/, refdata/, derived/ (overrides FORUP_STORAGE_URI).",
    )
    target.add_argument(
        "--universe",
        default=default_uni,
        help="Universe ID (default SP500).",
    )


def _add_date_and_exec_flags(target: argparse.ArgumentParser) -> None:
    default_shard_index = int(os.getenv("CLOUD_RUN_TASK_INDEX", "0"))
    default_shard_count = int(os.getenv("CLOUD_RUN_TASK_COUNT", "1"))
    target.add_argument(
        "--dates",
        nargs="+",
        default=None,
        help="Explicit dates or spans (e.g. 2024-06-13 2024-06-14 or 2024-06-10..2024-06-14).",
    )
    target.add_argument("--start", type=_parse_date, default=None, help="Range start YYYY-MM-DD.")
    target.add_argument("--end", type=_parse_date, default=None, help="Range end YYYY-MM-DD.")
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
        "--force",
        action="store_true",
        help="Rebuild even when existing Parquet and per-date receipt match.",
    )
    target.add_argument(
        "--dry-run",
        action="store_true",
        help="Plan pending dates without writing Parquet outputs.",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="derived-market-data",
        description=(
            "Strategy-agnostic foundational derived market data pipeline "
            "(DuckDB + ZSTD Parquet)."
        ),
    )
    _add_global_flags(parser, is_subparser=False)
    sub = parser.add_subparsers(dest="command", required=True)

    p_bars = sub.add_parser(
        "build-bars",
        help="Build derived/bars/trades_1s/v=3/ plus rth_daily_summary and tod_10s_daily rollups.",
    )
    _add_global_flags(p_bars, is_subparser=True)
    _add_date_and_exec_flags(p_bars)
    p_bars.add_argument(
        "--include-warmup",
        action="store_true",
        help="Also build trades_1s for the trailing warmup_td (60td) prior to start date.",
    )

    p_bench = sub.add_parser(
        "build-benchmark",
        help="Build causal 1s equal-weight benchmark (derived/benchmarks/ew_sp500_1s/v=1/).",
    )
    _add_global_flags(p_bench, is_subparser=True)
    _add_date_and_exec_flags(p_bench)

    p_base = sub.add_parser(
        "build-baselines",
        help="Build derived/baselines/session_levels/v=1/ (TOD baselines are scored on demand).",
    )
    _add_global_flags(p_base, is_subparser=True)
    _add_date_and_exec_flags(p_base)

    p_run = sub.add_parser("run", help="Run multiple stages in dependency order.")
    _add_global_flags(p_run, is_subparser=True)
    _add_date_and_exec_flags(p_run)
    p_run.add_argument(
        "--stages",
        nargs="+",
        default=["bars", "benchmark", "baselines"],
        help="Stages to run (bars, benchmark, baselines).",
    )
    p_run.add_argument(
        "--include-warmup",
        action="store_true",
        help="Build trades_1s for trailing warmup_td prior to start date.",
    )

    p_status = sub.add_parser("status", help="Summarize completed dates per derived stage.")
    _add_global_flags(p_status, is_subparser=True)
    p_status.add_argument("--stages", nargs="+", default=None)

    p_val = sub.add_parser(
        "validate",
        help="Run catalog, causality, and schema invariants on all 5 foundational datasets.",
    )
    _add_global_flags(p_val, is_subparser=True)
    p_val.add_argument("--dates", nargs="+", default=None)
    p_val.add_argument("--start", type=_parse_date, default=None)
    p_val.add_argument("--end", type=_parse_date, default=None)
    p_val.add_argument("--format", choices=("text", "json"), default="text")
    p_val.add_argument(
        "--require-all",
        action="store_true",
        help="Fail if any of the 5 foundational tables is missing on a checked date.",
    )
    p_val.add_argument(
        "--allow-empty",
        action="store_true",
        help="Exit 0 when zero derived files exist for the requested dates.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(level=args.log_level)

    cfg_path = args.config if args.config is not None else _default_config_path()
    config = _apply_cli_overrides(load_config(cfg_path), args)

    try:
        if args.command == "build-bars":
            return _run_stages_cmd([TRADES_1S_STAGE], args, config)
        if args.command == "build-benchmark":
            return _run_stages_cmd([EW_BENCHMARK_STAGE], args, config)
        if args.command == "build-baselines":
            return _run_stages_cmd([SESSION_LEVELS_STAGE], args, config)
        if args.command == "run":
            return _run_stages_cmd(args.stages, args, config)
        if args.command == "status":
            return _cmd_status(args, config)
        if args.command == "validate":
            return _cmd_validate(args, config)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
