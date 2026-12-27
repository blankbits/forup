"""Command-line interface for `apps/backtest-engine`.

Examples:
    backtest-engine plan-cv --total-td 1004 --max-lookback-td 60 --mode rules
    backtest-engine ledger list --limit 25
    backtest-engine ledger show <run_id> --json
    backtest-engine ledger lockbox
    backtest-engine validate --start 2024-01-02 --end 2024-01-31
    backtest-engine serve --host 127.0.0.1 --port 8080
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
from dataclasses import asdict, replace
from pathlib import Path

from backtest_engine.config import EngineConfig, load_config
from backtest_engine.cv import select_cpcv_params
from backtest_engine.data import MarketDataLoader
from backtest_engine.ledger import ExperimentLedger
from backtest_engine.lockbox import DEFAULT_RESEARCH_END_DATE, LockboxViolationError
from backtest_engine.metrics import sanitize_json
from backtest_engine.storage import create_storage_backend
from backtest_engine.web import serve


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
        Path("config/engine.yaml"),
        Path("/app/config/engine.yaml"),
        Path(__file__).resolve().parents[2] / "config" / "engine.yaml",
    ):
        if cand.is_file():
            return cand
    return None


def _parse_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got: {value}") from exc


def _resolve_config(args: argparse.Namespace) -> EngineConfig:
    cfg_path = Path(args.config) if getattr(args, "config", None) else _default_config_path()
    cfg = load_config(cfg_path)
    storage_uri = getattr(args, "storage_uri", None)
    if storage_uri:
        cfg = replace(cfg, storage=replace(cfg.storage, root_uri=str(storage_uri)))
    return cfg


def _cmd_plan_cv(args: argparse.Namespace) -> int:
    plan = select_cpcv_params(
        total_td=args.total_td,
        max_lookback_td=args.max_lookback_td,
        max_holding_td=args.max_holding_td,
        mode=args.mode,
    )
    if args.json:
        print(json.dumps(asdict(plan), indent=2))
    else:
        print(f"method: {plan.method}")
        if plan.method == "cpcv":
            print(
                f"N={plan.n_blocks}, k={plan.k_test}, block_td={plan.block_td}, "
                f"splits={plan.splits}, oos_paths={plan.oos_paths}"
            )
            print(
                f"right_embargo_td={plan.right_embargo_td}, left_purge_td={plan.left_purge_td}, "
                f"min_train_td={plan.min_train_td} ({plan.min_train_frac}), "
                f"block_survival={plan.block_survival}"
            )
        else:
            print(f"reason: {plan.reason}")
    return 0


def _cmd_ledger_list(args: argparse.Namespace) -> int:
    cfg = _resolve_config(args)
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runs = ledger.list_runs(family_id=args.family, strategy_id=args.strategy, limit=args.limit)
    if args.json:
        print(json.dumps(sanitize_json([r.to_dict() for r in runs]), indent=2))
        return 0
    if not runs:
        print("No experiment runs recorded yet.")
        return 0
    print(f"{'RUN ID':<26} {'FAMILY':<18} {'STRATEGY':<20} {'MODE':<12} {'RANGE':<23} {'M':>3}")
    for r in runs:
        rng = f"{r.date_start}..{r.date_end}"
        print(
            f"{r.run_id:<26} {r.family_id:<18} {r.strategy_id:<20} "
            f"{r.run_mode:<12} {rng:<23} {r.trial_count_m:>3}"
        )
    return 0


def _cmd_ledger_show(args: argparse.Namespace) -> int:
    cfg = _resolve_config(args)
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    ledger = ExperimentLedger(experiments, cfg.parquet)
    found = ledger.get_run(args.run_id)
    if found is None:
        print(f"Run not found: {args.run_id}", file=sys.stderr)
        return 1
    entry, report = found
    payload = sanitize_json({"entry": entry.to_dict(), "report": report})
    print(json.dumps(payload, indent=2))
    return 0


def _cmd_ledger_lockbox(args: argparse.Namespace) -> int:
    cfg = _resolve_config(args)
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    ledger = ExperimentLedger(experiments, cfg.parquet)
    audits = ledger.list_lockbox_audits(family_id=args.family)
    if args.json:
        print(json.dumps(sanitize_json([a.to_dict() for a in audits]), indent=2))
        return 0
    if not audits:
        print("No 2025 OOS lockbox unlocks recorded (lockbox intact).")
        return 0
    for a in audits:
        print(
            f"{a.created_at_utc}  run_id={a.run_id}  family={a.family_id}  "
            f"strategy={a.strategy_id}  by={a.authorized_by}  reason={a.reason!r}"
        )
    return 0


def _cmd_validate(args: argparse.Namespace) -> int:
    cfg = _resolve_config(args)
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    try:
        days = loader.available_trading_days(args.start, args.end)
    except LockboxViolationError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    payload = {
        "status": "ok",
        "storage_root": cfg.storage.root_uri,
        "derived_uri": derived.root_uri,
        "signals_uri": signals.root_uri,
        "experiments_uri": experiments.root_uri,
        "research_max_date": cfg.lockbox.research_max_date.isoformat(),
        "lockbox_ceiling": DEFAULT_RESEARCH_END_DATE.isoformat(),
        "trading_days_checked": len(days),
    }
    if args.json:
        print(json.dumps(payload, indent=2))
    else:
        for k, v in payload.items():
            print(f"{k}: {v}")
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    cfg = _resolve_config(args)
    serve(
        host=args.host,
        port=args.port,
        experiments_uri=cfg.storage.resolved_experiments_uri(),
        parquet_config=cfg.parquet,
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="backtest-engine",
        description="forup Backtesting & Statistical Validation Engine CLI.",
    )
    parser.add_argument("--config", help="Path to YAML engine config.")
    parser.add_argument("--storage-uri", help="Override FORUP_STORAGE_URI lake root.")
    parser.add_argument("--log-level", default=os.getenv("FORUP_LOG_LEVEL", "INFO"))

    sub = parser.add_subparsers(dest="command", required=True)

    p_plan = sub.add_parser("plan-cv", help="Compute optimal leak-free CPCV (N, k) plan.")
    p_plan.add_argument("--total-td", type=int, required=True)
    p_plan.add_argument("--max-lookback-td", type=int, required=True)
    p_plan.add_argument("--max-holding-td", type=int, default=0)
    p_plan.add_argument("--mode", choices=("rules", "ml"), default="rules")
    p_plan.add_argument("--json", action="store_true")
    p_plan.set_defaults(func=_cmd_plan_cv)

    p_ledger = sub.add_parser("ledger", help="Inspect immutable experiment ledger.")
    l_sub = p_ledger.add_subparsers(dest="ledger_command", required=True)

    p_ll = l_sub.add_parser("list", help="List recorded backtest runs.")
    p_ll.add_argument("--family", default=None)
    p_ll.add_argument("--strategy", default=None)
    p_ll.add_argument("--limit", type=int, default=50)
    p_ll.add_argument("--json", action="store_true")
    p_ll.set_defaults(func=_cmd_ledger_list)

    p_ls = l_sub.add_parser("show", help="Show full ledger entry and report JSON.")
    p_ls.add_argument("run_id")
    p_ls.add_argument("--json", action="store_true")
    p_ls.set_defaults(func=_cmd_ledger_show)

    p_lb = l_sub.add_parser("lockbox", help="Show 2025 OOS lockbox audit trail.")
    p_lb.add_argument("--family", default=None)
    p_lb.add_argument("--json", action="store_true")
    p_lb.set_defaults(func=_cmd_ledger_lockbox)

    p_val = sub.add_parser("validate", help="Validate lake config and 2025 lockbox ceiling.")
    p_val.add_argument("--start", type=_parse_date, default=dt.date(2024, 1, 2))
    p_val.add_argument("--end", type=_parse_date, default=dt.date(2024, 12, 31))
    p_val.add_argument("--json", action="store_true")
    p_val.set_defaults(func=_cmd_validate)

    p_srv = sub.add_parser("serve", help="Run read-only scale-to-zero Ledger Web UX.")
    p_srv.add_argument("--host", default="127.0.0.1")
    p_srv.add_argument("--port", type=int, default=8080)
    p_srv.set_defaults(func=_cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)
    rc = int(args.func(args))
    if rc != 0:
        raise SystemExit(rc)


if __name__ == "__main__":
    main()
