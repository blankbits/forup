"""Command-line interface for `apps/signals`.

Examples (2024 sample dates):
    signals list-detectors
    signals run --detectors level_touches,level_touches_nbbo --start 2024-06-13 --end 2024-06-14
    signals status
    signals validate --start 2024-06-13 --end 2024-06-14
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

from forup_lake.manifest import StageManifest
from forup_lake.storage import create_storage_backend

from signals.config import SignalsConfig, load_config
from signals.detectors import register_builtin_detectors as _ensure_builtins  # noqa: F401
from signals.registry import DEFAULT_REGISTRY
from signals.runner import DetectorRunSummary, SignalsRunner, parse_trading_dates
from signals.validate import validate_signals_dates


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
        Path("config/signals.yaml"),
        Path("/app/config/signals.yaml"),
        Path(__file__).resolve().parents[2] / "config" / "signals.yaml",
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


def _apply_cli_overrides(config: SignalsConfig, args: argparse.Namespace) -> SignalsConfig:
    storage = config.storage
    universe = config.universe
    level_touches = config.level_touches

    storage_uri = getattr(args, "storage_uri", None)
    if storage_uri:
        storage = replace(storage, root_uri=str(storage_uri))
    universe_id = getattr(args, "universe", None)
    if universe_id:
        universe = replace(universe, universe_id=str(universe_id).upper())
    retouch_mode = getattr(args, "retouch_mode", None)
    if retouch_mode:
        level_touches = replace(level_touches, retouch_mode=str(retouch_mode).lower())

    return replace(config, storage=storage, universe=universe, level_touches=level_touches)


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


def _print_summary(summary: DetectorRunSummary) -> None:
    note = " [CANCELLED]" if summary.cancelled else ""
    print(
        f"[{summary.detector}]{note} shard={summary.shard_index}/{summary.shard_count} | "
        f"planned={summary.shard_planned}/{summary.total_dates} "
        f"built={summary.built} skipped={summary.skipped} failed={summary.failed} "
        f"rows={summary.total_rows:,} size={_format_bytes(summary.total_bytes)}"
    )
    for err in summary.failures:
        print(f"  ERROR: {err}", file=sys.stderr)


def _cmd_list_detectors(args: argparse.Namespace) -> int:
    detectors = DEFAULT_REGISTRY.all()
    if args.format == "json":
        payload = [
            {
                "name": d.name,
                "dataset_id": d.dataset_id,
                "schema_version": d.schema_version,
                "depends_on": list(d.depends_on),
                "aliases": list(d.aliases),
                "description": d.description,
            }
            for d in detectors
        ]
        print(json.dumps(payload, indent=2))
    else:
        for d in detectors:
            deps = f" deps={','.join(d.depends_on)}" if d.depends_on else ""
            aliases = f" aliases={','.join(d.aliases)}" if d.aliases else ""
            print(f"  {d.name:<22} v={d.schema_version} ({d.dataset_id}){deps}{aliases}")
            if d.description:
                print(f"    {d.description}")
    return 0


def _cmd_run(args: argparse.Namespace, config: SignalsConfig) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    runner = SignalsRunner(config, registry=DEFAULT_REGISTRY)
    summaries = _run_with_signal_cancel(
        lambda cancel_event: runner.run_detectors(
            args.detectors,
            dates,
            include_dependencies=bool(args.include_deps),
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


def _cmd_status(args: argparse.Namespace, config: SignalsConfig) -> int:
    signals_storage = create_storage_backend(config.storage.resolved_signals_uri())
    detectors = DEFAULT_REGISTRY.resolve(args.detectors)
    print(f"Signals storage: {signals_storage.root_uri}")
    for det in detectors:
        manifest = StageManifest.load(det.name, signals_storage)
        if not manifest.fingerprints:
            print(f"  {det.name:<22} 0 trading days")
            continue
        days = sorted(manifest.fingerprints)
        total_rows = sum(fp.row_count for fp in manifest.fingerprints.values())
        total_bytes = sum(fp.output_size_bytes for fp in manifest.fingerprints.values())
        print(
            f"  {det.name:<22} {len(days):>4} days ({days[0]} .. {days[-1]}), "
            f"{total_rows:,} rows, {_format_bytes(total_bytes)}"
        )
    return 0


def _cmd_validate(args: argparse.Namespace, config: SignalsConfig) -> int:
    dates = parse_trading_dates(dates=args.dates, start=args.start, end=args.end)
    signals_storage = create_storage_backend(config.storage.resolved_signals_uri())
    report = validate_signals_dates(
        dates,
        config=config,
        signals_storage=signals_storage,
        detectors=args.detectors,
        registry=DEFAULT_REGISTRY,
        require_exists=not bool(args.allow_missing),
    )
    if args.format == "json":
        print(json.dumps(report.to_dict(), indent=2))
    else:
        status = "PASSED" if report.ok else "FAILED"
        print(
            f"Validation {status}: dates_checked={report.dates_checked} "
            f"detectors={','.join(report.detectors_checked)} issues={len(report.issues)}"
        )
        for item in report.issues:
            print(f"  [{item.detector}] {item.trading_date} ({item.rule}): {item.detail}")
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
        help=(
            "Lake root URI containing massive/, refdata/, derived/, signals/ "
            "(overrides FORUP_STORAGE_URI)."
        ),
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
        prog="signals",
        description="Modular, versioned trading signal and candidate detectors.",
    )
    _add_global_flags(parser, is_subparser=False)
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list-detectors", help="List registered signal/feature detectors.")
    _add_global_flags(p_list, is_subparser=True)
    p_list.add_argument("--format", choices=("text", "json"), default="text")

    p_run = sub.add_parser("run", help="Run registered signal detectors in dependency order.")
    _add_global_flags(p_run, is_subparser=True)
    _add_date_and_exec_flags(p_run)
    p_run.add_argument(
        "--detectors",
        nargs="+",
        default=None,
        help="Detectors or aliases to run (default: all registered in topological order).",
    )
    p_run.add_argument(
        "--include-deps",
        action="store_true",
        help="Automatically include upstream detector dependencies.",
    )
    p_run.add_argument(
        "--retouch-mode",
        choices=("none", "cooldown"),
        default=None,
        help="Re-touch policy for level_touches.",
    )

    p_status = sub.add_parser("status", help="Summarize completed dates per detector.")
    _add_global_flags(p_status, is_subparser=True)
    p_status.add_argument("--detectors", nargs="+", default=None)

    p_val = sub.add_parser("validate", help="Run causality and schema invariants on signal data.")
    _add_global_flags(p_val, is_subparser=True)
    p_val.add_argument("--detectors", nargs="+", default=None)
    p_val.add_argument("--dates", nargs="+", default=None)
    p_val.add_argument("--start", type=_parse_date, default=None)
    p_val.add_argument("--end", type=_parse_date, default=None)
    p_val.add_argument(
        "--allow-missing",
        action="store_true",
        help="Skip missing partitions instead of reporting missing_output issues.",
    )
    p_val.add_argument("--format", choices=("text", "json"), default="text")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    cfg_path = args.config if args.config is not None else _default_config_path()
    config = _apply_cli_overrides(load_config(cfg_path), args)

    try:
        if args.command == "list-detectors":
            return _cmd_list_detectors(args)
        if args.command == "run":
            return _cmd_run(args, config)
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
