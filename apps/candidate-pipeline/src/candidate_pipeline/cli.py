"""Command-line interface for `apps/candidate-pipeline`.

Examples:
    candidate-pipeline build-bars --start 2025-01-02 --end 2025-01-31
    candidate-pipeline build-baselines --start 2025-01-02 --end 2025-01-31
    candidate-pipeline detect-candidates --start 2025-01-02 --end 2025-01-31
    candidate-pipeline enrich-features --start 2025-01-02 --end 2025-01-31
    candidate-pipeline run --start 2025-01-02 --end 2025-01-31 --stages bars,baselines,candidates
    candidate-pipeline status
    candidate-pipeline validate --start 2025-01-02 --end 2025-01-31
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
from dataclasses import replace
from pathlib import Path

from candidate_pipeline.bars import TRADES_1S_STAGE
from candidate_pipeline.baselines import SESSION_LEVELS_STAGE
from candidate_pipeline.benchmarks import EW_BENCHMARK_STAGE
from candidate_pipeline.candidates import LEVEL_TOUCHES_STAGE
from candidate_pipeline.config import PipelineConfig, load_config
from candidate_pipeline.features import NBBO_FEATURES_STAGE
from candidate_pipeline.manifest import StageManifest
from candidate_pipeline.pipeline import (
    ALL_STAGE_IDS,
    CandidatePipeline,
    StageRunSummary,
    expand_stage_names,
    parse_trading_dates,
)
from candidate_pipeline.storage import create_storage_backend
from candidate_pipeline.validate import validate_derived_dates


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
        cand = Path(env_cfg)
        if cand.is_file():
            return cand
    for cand in (
        Path("config/pipeline.yaml"),
        Path("/app/config/pipeline.yaml"),
        Path(__file__).resolve().parents[2] / "config" / "pipeline.yaml",
    ):
        if cand.is_file():
            return cand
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


def _apply_cli_overrides(config: PipelineConfig, args: argparse.Namespace) -> PipelineConfig:
    storage = config.storage
    universe = config.universe
    candidates = config.candidates

    storage_uri = getattr(args, "storage_uri", None)
    if storage_uri:
        storage = replace(storage, root_uri=str(storage_uri))
    universe_id = getattr(args, "universe", None)
    if universe_id:
        universe = replace(universe, universe_id=str(universe_id).upper())
    retouch_mode = getattr(args, "retouch_mode", None)
    if retouch_mode:
        candidates = replace(candidates, retouch_mode=str(retouch_mode).lower())

    return replace(config, storage=storage, universe=universe, candidates=candidates)


def _run_with_signal_cancel(fn):
    cancel_event = threading.Event()
    is_main = threading.current_thread() is threading.main_thread()
    prev_term = None
    prev_int = None

    def _handle_signal(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).warning("Received signal %s; stopping cleanly", signum)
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
    config: PipelineConfig,
) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    pipeline = CandidatePipeline(config)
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
    failed_any = False
    for summary in summaries:
        _print_summary(summary)
        if summary.failed > 0:
            failed_any = True
    return 1 if failed_any else 0


def _cmd_status(args: argparse.Namespace, config: PipelineConfig) -> int:
    derived_storage = create_storage_backend(config.storage.resolved_derived_uri())
    signals_storage = create_storage_backend(config.storage.resolved_signals_uri())
    stages = expand_stage_names(args.stages) if args.stages else list(ALL_STAGE_IDS)
    print(f"Derived storage: {derived_storage.root_uri}")
    print(f"Signals storage: {signals_storage.root_uri}")
    for stage in stages:
        st = (
            signals_storage
            if stage in ("level_touches", "level_touches_nbbo")
            else derived_storage
        )
        manifest = StageManifest.load(stage, st)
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


def _cmd_validate(args: argparse.Namespace, config: PipelineConfig) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    derived_storage = create_storage_backend(config.storage.resolved_derived_uri())
    signals_storage = create_storage_backend(config.storage.resolved_signals_uri())
    report = validate_derived_dates(
        dates,
        config=config,
        derived_storage=derived_storage,
        signals_storage=signals_storage,
    )
    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        status = "PASSED" if report.ok else "FAILED"
        print(
            f"Validation {status}: dates_checked={report.dates_checked} "
            f"issues={len(report.issues)}"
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
        help="Explicit dates or spans (e.g. 2025-01-02 2025-01-03 or 2025-01-02..2025-01-10).",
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
        prog="candidate-pipeline",
        description=(
            "Causal 1-second candidate trading opportunity pipeline "
            "(DuckDB + ZSTD Parquet)."
        ),
    )
    _add_global_flags(parser, is_subparser=False)
    sub = parser.add_subparsers(dest="command", required=True)

    p_bars = sub.add_parser("build-bars", help="Stage 1A: Build derived/bars/trades_1s/v=3/.")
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
        help="Stage 1B: Build derived/baselines/session_levels/v=1/.",
    )
    _add_global_flags(p_base, is_subparser=True)
    _add_date_and_exec_flags(p_base)
    p_base.add_argument(
        "--only",
        choices=("session_levels",),
        default="session_levels",
        help="Baseline table to build (session_levels; TOD is scored on demand).",
    )

    p_cand = sub.add_parser(
        "detect-candidates",
        help="Stage 1C: Build signals/level_touches/v=1/.",
    )
    _add_global_flags(p_cand, is_subparser=True)
    _add_date_and_exec_flags(p_cand)
    p_cand.add_argument(
        "--retouch-mode",
        choices=("none", "cooldown"),
        default=None,
        help="Re-touch policy (default: none = first touch only per level/window).",
    )

    p_feat = sub.add_parser(
        "enrich-features",
        help="Stage 2 (optional): Causal NBBO ASOF join <= signal_ts_ns.",
    )
    _add_global_flags(p_feat, is_subparser=True)
    _add_date_and_exec_flags(p_feat)

    p_run = sub.add_parser("run", help="Run multiple stages in dependency order.")
    _add_global_flags(p_run, is_subparser=True)
    _add_date_and_exec_flags(p_run)
    p_run.add_argument(
        "--stages",
        nargs="+",
        default=["bars", "baselines", "candidates"],
        help="Stages to run (bars, benchmark, baselines, candidates, features).",
    )
    p_run.add_argument(
        "--include-warmup",
        action="store_true",
        help="Build trades_1s for trailing warmup_td prior to start date.",
    )
    p_run.add_argument(
        "--retouch-mode",
        choices=("none", "cooldown"),
        default=None,
        help="Re-touch policy for level_touches.",
    )

    p_status = sub.add_parser("status", help="Summarize completed dates per derived stage.")
    _add_global_flags(p_status, is_subparser=True)
    p_status.add_argument("--stages", nargs="+", default=None)

    p_val = sub.add_parser("validate", help="Run causality and schema invariants on derived data.")
    _add_global_flags(p_val, is_subparser=True)
    p_val.add_argument("--dates", nargs="+", default=None)
    p_val.add_argument("--start", type=_parse_date, default=None)
    p_val.add_argument("--end", type=_parse_date, default=None)
    p_val.add_argument("--format", choices=("text", "json"), default="text")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    cfg_path = args.config if args.config is not None else _default_config_path()
    config = _apply_cli_overrides(load_config(cfg_path), args)

    try:
        if args.command == "build-bars":
            return _run_stages_cmd([TRADES_1S_STAGE], args, config)
        if args.command == "build-benchmark":
            return _run_stages_cmd([EW_BENCHMARK_STAGE], args, config)
        if args.command == "build-baselines":
            return _run_stages_cmd([SESSION_LEVELS_STAGE], args, config)
        if args.command == "detect-candidates":
            return _run_stages_cmd([LEVEL_TOUCHES_STAGE], args, config)
        if args.command == "enrich-features":
            return _run_stages_cmd([NBBO_FEATURES_STAGE], args, config)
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
