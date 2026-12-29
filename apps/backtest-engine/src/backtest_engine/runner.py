"""Backtest orchestrator supporting single-run, CPCV, and chronological walk-forward modes."""

from __future__ import annotations

import datetime as dt
import logging
import math
from collections import Counter, OrderedDict
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field, replace
from typing import Any

import numpy as np
from forup_lake.calendar import trading_days_in_range
from forup_lake.storage import create_storage_backend

from backtest_engine.benchmarks import (
    EvaluatedTrade,
    attach_benchmark_returns,
    compute_ebta_drift_per_s,
)
from backtest_engine.config import EngineConfig
from backtest_engine.cv import (
    CPCVPlan,
    build_cpcv_splits,
    build_walk_forward_splits,
    partition_blocks,
    reconstruct_cpcv_paths,
    select_cpcv_params,
)
from backtest_engine.data import DayBenchmark, DaySlice, MarketDataLoader
from backtest_engine.execution import ExecutionHooks, ExecutionModel, NBBOQuoteExecutionModel
from backtest_engine.ledger import (
    LEDGER_SCHEMA_VERSION,
    ExperimentLedger,
    LedgerEntry,
    LockboxAuditEntry,
    compute_config_hash,
    detect_git_state,
    generate_run_id,
)
from backtest_engine.lockbox import (
    LockboxAuthorization,
    LockboxViolationError,
    assert_dates_allowed,
)
from backtest_engine.metrics import (
    TapeCorrectionAudit,
    aggregate_path_audits,
    build_daily_return_series,
    compute_tape_correction_audit,
    sanitize_json,
    summarize_cpcv_path_audits,
)
from backtest_engine.stats import (
    aggregate_path_dsr,
    aggregate_path_romano_wolf,
    aggregate_path_spa,
    compute_deflated_sharpe_ratio,
    compute_hansen_spa,
    compute_pbo,
    compute_romano_wolf_stepdown,
    estimate_effective_trials,
)
from backtest_engine.strategy import FoldContext, Strategy

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BacktestReport:
    run_id: str
    strategy_id: str
    family_id: str
    strategy_version: str
    config_hash: str
    date_start: dt.date
    date_end: dt.date
    trading_days_count: int
    is_lockbox_2025: bool
    run_mode: str
    trial_count_m: int
    skip_summary: dict[str, int]
    exit_anomaly_summary: dict[str, int]
    ebta_drift_per_s: float
    audit: TapeCorrectionAudit
    stats_summary: dict[str, Any]
    cv_plan: dict[str, Any] | None = None
    aggregation_scope: str = "single_path"
    trades: tuple[EvaluatedTrade, ...] = ()
    daily_return_rows: tuple[dict[str, Any], ...] = ()
    ledger_entry: LedgerEntry | None = None

    def trades_for_path(self, path_id: int) -> tuple[EvaluatedTrade, ...]:
        """Return executed trades belonging to one reconstructed CPCV/WF path."""
        return tuple(t for t in self.trades if t.path_id == path_id)

    def to_dict(self) -> dict[str, Any]:
        return sanitize_json(
            {
                "run_id": self.run_id,
                "strategy_id": self.strategy_id,
                "family_id": self.family_id,
                "strategy_version": self.strategy_version,
                "config_hash": self.config_hash,
                "date_start": self.date_start.isoformat(),
                "date_end": self.date_end.isoformat(),
                "trading_days_count": self.trading_days_count,
                "is_lockbox_2025": self.is_lockbox_2025,
                "run_mode": self.run_mode,
                "aggregation_scope": self.aggregation_scope,
                "trial_count_m": self.trial_count_m,
                "skip_summary": self.skip_summary,
                "exit_anomaly_summary": self.exit_anomaly_summary,
                "ebta_drift_per_s": self.ebta_drift_per_s,
                "cv_plan": self.cv_plan,
                "stats_summary": self.stats_summary,
                "audit": self.audit.to_dict(),
            }
        )


@dataclass(frozen=True)
class CVRunReport:
    plan: CPCVPlan
    primary_strategy_id: str
    reports: dict[str, BacktestReport]
    stats_summary: dict[str, Any] = field(default_factory=dict)


def _trades_to_rows(trades: Sequence[EvaluatedTrade]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for t in trades:
        f = t.fill
        rows.append(
            {
                "event_id": f.event_id,
                "trading_date": f.trading_date,
                "composite_figi": f.composite_figi,
                "ticker": f.ticker,
                "side": int(f.side),
                "exit_label": f.exit_label,
                "signal_ts_ns": int(f.signal_ts_ns),
                "entry_ts_ns": int(f.entry_ts_ns),
                "exit_ts_ns": int(f.exit_ts_ns),
                "entry_sec_since_open": int(f.entry_sec_since_open),
                "exit_sec_since_open": int(f.exit_sec_since_open),
                "holding_s": float(f.holding_s),
                "entry_price": float(f.entry_price),
                "exit_price": float(f.exit_price),
                "entry_spread_bps": f.entry_spread_bps,
                "entry_quote_age_s": f.entry_quote_age_s,
                "exit_spread_bps": f.exit_spread_bps,
                "exit_quote_age_s": f.exit_quote_age_s,
                "weight": float(f.weight),
                "has_later_corrected_trade": bool(f.has_later_corrected_trade),
                "exit_anomalies": ",".join(f.exit_anomalies),
                "fee_bps": float(f.fee_bps),
                "borrow_bps": float(f.borrow_bps),
                "raw_ret": float(t.raw_ret),
                "ebta_drift_ret": float(t.ebta_drift_ret),
                "ebta_ret": float(t.ebta_ret),
                "bench_interval_ret": float(t.bench_interval_ret),
                "residual_ret": float(t.residual_ret),
                "path_id": t.path_id,
                "split_id": t.split_id,
            }
        )
    return rows


def _daily_return_rows(
    trades: Sequence[EvaluatedTrade],
    eval_dates: Sequence[dt.date],
) -> list[dict[str, Any]]:
    raw_tw = build_daily_return_series(trades, eval_dates, view="raw", aggregation="trade_weighted")
    ebta_tw = build_daily_return_series(
        trades, eval_dates, view="ebta_detrended", aggregation="trade_weighted"
    )
    res_tw = build_daily_return_series(
        trades, eval_dates, view="market_residual", aggregation="trade_weighted"
    )
    raw_ew = build_daily_return_series(
        trades, eval_dates, view="raw", aggregation="equal_weight_by_day"
    )
    ebta_ew = build_daily_return_series(
        trades, eval_dates, view="ebta_detrended", aggregation="equal_weight_by_day"
    )
    res_ew = build_daily_return_series(
        trades, eval_dates, view="market_residual", aggregation="equal_weight_by_day"
    )
    counts = Counter(t.fill.trading_date for t in trades)
    return [
        {
            "trading_date": day,
            "raw_tw": float(raw_tw[i]),
            "ebta_tw": float(ebta_tw[i]),
            "residual_tw": float(res_tw[i]),
            "raw_ew": float(raw_ew[i]),
            "ebta_ew": float(ebta_ew[i]),
            "residual_ew": float(res_ew[i]),
            "n_trades": int(counts.get(day, 0)),
        }
        for i, day in enumerate(eval_dates)
    ]


def _series_sharpe(series: np.ndarray) -> float:
    if len(series) < 2:
        return 0.0
    mean = float(np.mean(series))
    std = float(np.std(series, ddof=1))
    if float(np.ptp(series)) == 0.0 or std <= 1e-12 * max(1.0, abs(mean)):
        return 0.0
    return math.sqrt(252.0) * (mean / std)


def _headline_from_audit(
    audit: TapeCorrectionAudit,
    *,
    aggregation_scope: str = "single_path",
    cpcv_n_paths: int | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "aggregation_scope": aggregation_scope,
        "trade_weighted": asdict(audit.all_rows.trade_weighted),
        "equal_weight_by_day": asdict(audit.all_rows.equal_weight_by_day),
        "corrected_trade_count": audit.corrected_trade_count,
        "corrected_trade_frac": audit.corrected_trade_frac,
        "delta_sharpe_raw": audit.delta_sharpe_raw,
        "delta_sharpe_residual": audit.delta_sharpe_residual,
    }
    if cpcv_n_paths is not None:
        payload["cpcv_n_paths"] = int(cpcv_n_paths)
    return sanitize_json(payload)


def _aggregate_counter_medians(counters: Sequence[Counter[str]]) -> dict[str, int]:
    """Compute across-path rounded median count for every key seen in any path counter."""
    if not counters:
        return {}
    keys = sorted({k for c in counters for k in c})
    return {k: int(round(float(np.median([c.get(k, 0) for c in counters])))) for k in keys}


def _aggregate_daily_rows_across_paths(
    per_path_daily_rows: Sequence[Sequence[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Collapse per-path daily return tables to 1 row/date via across-path medians."""
    if not per_path_daily_rows:
        return []
    n_days = len(per_path_daily_rows[0])
    out: list[dict[str, Any]] = []
    for i in range(n_days):
        day = per_path_daily_rows[0][i]["trading_date"]
        out.append(
            {
                "trading_date": day,
                "raw_tw": float(np.median([rows[i]["raw_tw"] for rows in per_path_daily_rows])),
                "ebta_tw": float(np.median([rows[i]["ebta_tw"] for rows in per_path_daily_rows])),
                "residual_tw": float(
                    np.median([rows[i]["residual_tw"] for rows in per_path_daily_rows])
                ),
                "raw_ew": float(np.median([rows[i]["raw_ew"] for rows in per_path_daily_rows])),
                "ebta_ew": float(np.median([rows[i]["ebta_ew"] for rows in per_path_daily_rows])),
                "residual_ew": float(
                    np.median([rows[i]["residual_ew"] for rows in per_path_daily_rows])
                ),
                "n_trades": int(
                    round(float(np.median([rows[i]["n_trades"] for rows in per_path_daily_rows])))
                ),
            }
        )
    return out


class BacktestRunner:
    """Runs single-pass, CPCV, and walk-forward evaluations with lockbox & ledger enforcement."""

    def __init__(
        self,
        config: EngineConfig,
        loader: MarketDataLoader,
        *,
        execution_model: ExecutionModel | None = None,
        ledger: ExperimentLedger | None = None,
    ) -> None:
        self.config = config
        self.loader = loader
        self.execution_model: ExecutionModel = execution_model or NBBOQuoteExecutionModel(
            config.execution
        )
        self.ledger = ledger or ExperimentLedger(
            create_storage_backend(config.storage.resolved_experiments_uri()),
            config.parquet,
            scratch_dir=config.storage.scratch_dir,
        )

    def _prepare_lockbox_and_loader(
        self,
        *,
        run_id: str,
        strategies: Sequence[Strategy],
        start_date: dt.date,
        end_date: dt.date,
        days: Sequence[dt.date],
        lockbox_auth: LockboxAuthorization | None,
        git_sha: str,
        git_dirty: bool,
        family_run_ids: dict[str, str] | None = None,
    ) -> tuple[bool, MarketDataLoader]:
        uses_lockbox = assert_dates_allowed(
            days,
            lockbox_auth,
            research_max_date=self.config.lockbox.research_max_date,
        )
        if not uses_lockbox:
            return False, self.loader

        assert lockbox_auth is not None
        families: dict[str, str] = {}
        for strat in strategies:
            families.setdefault(strat.family_id, strat.strategy_id)

        # Check ALL unique families BEFORE claiming or recording any audit entry.
        for family_id in families:
            prior_audits = self.ledger.list_lockbox_audits(family_id=family_id)
            if prior_audits and not lockbox_auth.allow_reuse:
                raise LockboxViolationError(
                    f"2025 OOS lockbox already consumed for family_id={family_id!r} "
                    f"(prior run_id={prior_audits[0].run_id}). Single-use policy blocks re-running."
                )

        now_iso = dt.datetime.now(dt.UTC).isoformat()
        audits: list[LockboxAuditEntry] = []
        for idx, (family_id, strategy_id) in enumerate(sorted(families.items())):
            audit_run_id = (
                family_run_ids[family_id]
                if family_run_ids is not None and family_id in family_run_ids
                else (run_id if idx == 0 else f"{run_id}-{idx}")
            )
            audits.append(
                LockboxAuditEntry(
                    run_id=audit_run_id,
                    family_id=family_id,
                    strategy_id=strategy_id,
                    authorized_by=lockbox_auth.authorized_by,
                    reason=lockbox_auth.reason,
                    date_start=start_date.isoformat(),
                    date_end=end_date.isoformat(),
                    allow_reuse=lockbox_auth.allow_reuse,
                    created_at_utc=now_iso,
                    git_sha=git_sha,
                    git_dirty=git_dirty,
                )
            )

        claimed_rels: list[str] = []
        try:
            if not lockbox_auth.allow_reuse:
                for audit in audits:
                    claimed_rels.append(self.ledger.claim_lockbox_family(audit.family_id, audit))
            for audit in audits:
                self.ledger.record_lockbox_audit(audit)
        except Exception:
            for rel in claimed_rels:
                try:
                    self.ledger.storage.delete_file(rel)
                except Exception:
                    logger.warning("Failed rolling back lockbox claim sentinel %s", rel)
            raise

        audited_loader = MarketDataLoader(
            self.config,
            self.loader.massive_storage,
            self.loader.derived_storage,
            self.loader.signals_storage,
            lockbox_auth=lockbox_auth,
            lockbox_audit_recorded=True,
        )
        return True, audited_loader

    @staticmethod
    def _lru_get(
        cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any],
        key: tuple[dt.date, tuple[str, ...]],
    ) -> Any:
        val = cache[key]
        cache.move_to_end(key)
        return val

    @staticmethod
    def _lru_put(
        cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any],
        key: tuple[dt.date, tuple[str, ...]],
        value: Any,
        *,
        max_entries: int = 64,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > max_entries:
            cache.popitem(last=False)

    def _simulate_days(
        self,
        strategy: Strategy,
        state: Any,
        eval_days: Sequence[dt.date],
        slices_by_day: dict[dt.date, DaySlice],
        benchmarks_by_day: dict[dt.date, DayBenchmark],
        loader: MarketDataLoader,
        ebta_drift_per_s: float,
        *,
        hooks: ExecutionHooks | None = None,
        day_quotes_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] | None = None,
        day_trades_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] | None = None,
    ) -> tuple[list[EvaluatedTrade], Counter[str], Counter[str]]:
        all_trades: list[EvaluatedTrade] = []
        skip_counts: Counter[str] = Counter()
        anomaly_counts: Counter[str] = Counter()

        for day in eval_days:
            day_slice = slices_by_day[day]
            intents = list(strategy.generate_intents(day_slice, state))
            if not intents:
                continue
            tickers = tuple(sorted({i.ticker for i in intents}))
            q_key = (day, tickers)
            if day_quotes_cache is not None and q_key in day_quotes_cache:
                quotes = self._lru_get(day_quotes_cache, q_key)
            else:
                quotes = loader.load_day_quotes(day, tickers=tickers)
                if day_quotes_cache is not None:
                    self._lru_put(day_quotes_cache, q_key, quotes)
            figis = tuple(sorted({i.composite_figi for i in intents}))
            t_key = (day, figis)

            def _load_trades_fallback(
                _day: dt.date = day,
                _figis: tuple[str, ...] = figis,
                _t_key: tuple[dt.date, tuple[str, ...]] = t_key,
            ) -> Any:
                if day_trades_cache is not None and _t_key in day_trades_cache:
                    return self._lru_get(day_trades_cache, _t_key)
                loaded = loader.load_day_trades_close(_day, figis=_figis)
                if day_trades_cache is not None:
                    self._lru_put(day_trades_cache, _t_key, loaded)
                return loaded

            exec_res = self.execution_model.simulate_day(
                intents,
                quotes,
                day_slice.session,
                trades_close_loader=_load_trades_fallback,
                hooks=hooks,
            )
            skip_counts.update(exec_res.skip_counts)
            anomaly_counts.update(exec_res.exit_anomaly_counts)
            all_trades.extend(
                attach_benchmark_returns(exec_res.fills, benchmarks_by_day, ebta_drift_per_s)
            )
        return all_trades, skip_counts, anomaly_counts

    def run_single(
        self,
        strategy: Strategy,
        start_date: dt.date,
        end_date: dt.date,
        *,
        hooks: ExecutionHooks | None = None,
        lockbox_auth: LockboxAuthorization | None = None,
        record_ledger: bool = True,
    ) -> BacktestReport:
        """Execute a single-pass backtest over `[start_date, end_date]`."""
        days = trading_days_in_range(start_date, end_date)
        if not days:
            raise ValueError(f"No NYSE trading days in [{start_date}, {end_date}]")

        now_utc = dt.datetime.now(dt.UTC)
        run_id = generate_run_id(now_utc)
        git_sha, git_dirty = detect_git_state()
        uses_lockbox, active_loader = self._prepare_lockbox_and_loader(
            run_id=run_id,
            strategies=[strategy],
            start_date=start_date,
            end_date=end_date,
            days=days,
            lockbox_auth=lockbox_auth,
            git_sha=git_sha,
            git_dirty=git_dirty,
        )

        slices_by_day = {d: active_loader.load_day_slice(d) for d in days}
        benchmarks_by_day = {d: active_loader.load_day_benchmark(d) for d in days}
        ebta_drift = compute_ebta_drift_per_s(list(benchmarks_by_day.values()))

        fold_ctx = FoldContext(
            fold_id=None,
            mode="single",
            train_start=days[0],
            train_end=days[-1],
            test_start=days[0],
            test_end=days[-1],
        )
        state = strategy.fit([slices_by_day[d] for d in days], fold_ctx)
        trades, skip_counts, anomaly_counts = self._simulate_days(
            strategy,
            state,
            days,
            slices_by_day,
            benchmarks_by_day,
            active_loader,
            ebta_drift,
            hooks=hooks,
        )

        audit = compute_tape_correction_audit(trades, days)
        daily_rows = _daily_return_rows(trades, days)
        trial_count_m = max(1, self.ledger.count_trials(strategy.family_id) + 1)

        res_daily = build_daily_return_series(
            trades, days, view="market_residual", aggregation="trade_weighted"
        )
        dsr_res = compute_deflated_sharpe_ratio(res_daily, trial_count_m=trial_count_m)
        stats_summary = sanitize_json({"dsr_residual": asdict(dsr_res)})

        cfg_hash = compute_config_hash(
            {
                "strategy_id": strategy.strategy_id,
                "family_id": strategy.family_id,
                "version": strategy.version,
                "params": strategy.params(),
                "execution": asdict(self.config.execution),
            }
        )

        report = BacktestReport(
            run_id=run_id,
            strategy_id=strategy.strategy_id,
            family_id=strategy.family_id,
            strategy_version=strategy.version,
            config_hash=cfg_hash,
            date_start=days[0],
            date_end=days[-1],
            trading_days_count=len(days),
            is_lockbox_2025=uses_lockbox,
            run_mode="single",
            trial_count_m=trial_count_m,
            skip_summary=dict(skip_counts),
            exit_anomaly_summary=dict(anomaly_counts),
            ebta_drift_per_s=ebta_drift,
            audit=audit,
            stats_summary=stats_summary,
            cv_plan=None,
            trades=tuple(trades),
            daily_return_rows=tuple(daily_rows),
        )

        if record_ledger:
            entry = LedgerEntry(
                schema_version=LEDGER_SCHEMA_VERSION,
                run_id=run_id,
                created_at_utc=now_utc.isoformat(),
                git_sha=git_sha,
                git_dirty=git_dirty,
                strategy_id=strategy.strategy_id,
                family_id=strategy.family_id,
                strategy_version=strategy.version,
                config_hash=cfg_hash,
                strategy_params=strategy.params(),
                date_start=days[0].isoformat(),
                date_end=days[-1].isoformat(),
                trading_days_count=len(days),
                is_lockbox_2025=uses_lockbox,
                run_mode="single",
                cv_plan=None,
                trial_count_m=trial_count_m,
                skip_summary=dict(skip_counts),
                exit_anomaly_summary=dict(anomaly_counts),
                headline_metrics=_headline_from_audit(audit),
                stats_summary=stats_summary,
            )
            saved = self.ledger.record_run(
                entry,
                report.to_dict(),
                _trades_to_rows(trades),
                daily_rows,
            )
            report = BacktestReport(**{**report.__dict__, "ledger_entry": saved})

        return report

    def _select_cv_plan(
        self,
        strat_list: list[Strategy],
        days: list[dt.date],
        *,
        mode: str,
        force_walk_forward: bool,
    ) -> CPCVPlan:
        """Select optimal CPCV or chronological walk-forward fallback plan."""
        max_lookback = max(int(s.max_lookback_td) for s in strat_list)
        max_holding = max(int(s.max_holding_td) for s in strat_list)
        plan = select_cpcv_params(
            total_td=len(days),
            max_lookback_td=max_lookback,
            max_holding_td=max_holding,
            mode=mode,
            min_block_td=self.config.cv.min_block_td,
            min_block_survival=self.config.cv.min_block_survival,
            vol_embargo_floor_td=self.config.cv.vol_embargo_floor_td,
        )
        if force_walk_forward and plan.method == "cpcv":
            plan = CPCVPlan.walk_forward(
                right_embargo_td=plan.right_embargo_td,
                left_purge_td=plan.left_purge_td,
                reason="forced_walk_forward",
            )
        return plan

    def _run_cpcv_splits(
        self,
        strat_list: list[Strategy],
        days: list[dt.date],
        plan: CPCVPlan,
        *,
        slices_by_day: dict[dt.date, Any],
        benchmarks_by_day: dict[dt.date, Any],
        active_loader: MarketDataLoader,
        hooks: ExecutionHooks | None,
    ) -> tuple[
        dict[str, list[list[EvaluatedTrade]]],
        dict[str, list[Counter[str]]],
        dict[str, list[Counter[str]]],
        list[dt.date],
        list[np.ndarray],
        list[dict[str, Any]],
        dict[str, Any] | None,
        float,
    ]:
        """Evaluate all CPCV splits, reconstruct non-overlapping OOS paths, and compute PBO."""
        assert plan.n_blocks is not None and plan.k_test is not None
        n_strats = len(strat_list)
        cpcv_splits = build_cpcv_splits(days, plan)
        blocks = partition_blocks(len(days), plan.n_blocks)
        paths = reconstruct_cpcv_paths(cpcv_splits, plan.n_blocks, plan.k_test)
        is_scores = np.zeros((len(cpcv_splits), n_strats), dtype=np.float64)
        oos_scores = np.zeros((len(cpcv_splits), n_strats), dtype=np.float64)

        block_oos_trades: dict[tuple[int, int, int], list[EvaluatedTrade]] = {}
        block_oos_skips: dict[tuple[int, int, int], Counter[str]] = {}
        block_oos_anoms: dict[tuple[int, int, int], Counter[str]] = {}
        day_quotes_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] = OrderedDict()
        day_trades_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] = OrderedDict()
        fold_ebta_drifts: list[float] = []

        for sp in cpcv_splits:
            train_slices = [slices_by_day[d] for d in sp.train_dates]
            ebta_drift = compute_ebta_drift_per_s([benchmarks_by_day[d] for d in sp.train_dates])
            fold_ebta_drifts.append(ebta_drift)
            fold_ctx = FoldContext(
                fold_id=sp.split_id,
                mode="cpcv",
                train_start=sp.train_dates[0] if sp.train_dates else None,
                train_end=sp.train_dates[-1] if sp.train_dates else None,
                test_start=sp.test_dates[0],
                test_end=sp.test_dates[-1],
            )
            for s_idx, strat in enumerate(strat_list):
                state = strat.fit(train_slices, fold_ctx)
                is_trades, _, _ = self._simulate_days(
                    strat,
                    state,
                    sp.train_dates,
                    slices_by_day,
                    benchmarks_by_day,
                    active_loader,
                    ebta_drift,
                    hooks=hooks,
                    day_quotes_cache=day_quotes_cache,
                    day_trades_cache=day_trades_cache,
                )
                split_oos_trades: list[EvaluatedTrade] = []
                for b_idx in sp.test_blocks:
                    b_start, b_end = blocks[b_idx]
                    b_dates = days[b_start:b_end]
                    b_trades, b_sk, b_an = self._simulate_days(
                        strat,
                        state,
                        b_dates,
                        slices_by_day,
                        benchmarks_by_day,
                        active_loader,
                        ebta_drift,
                        hooks=hooks,
                        day_quotes_cache=day_quotes_cache,
                        day_trades_cache=day_trades_cache,
                    )
                    block_oos_trades[(sp.split_id, b_idx, s_idx)] = b_trades
                    block_oos_skips[(sp.split_id, b_idx, s_idx)] = b_sk
                    block_oos_anoms[(sp.split_id, b_idx, s_idx)] = b_an
                    split_oos_trades.extend(b_trades)

                is_ser = build_daily_return_series(
                    is_trades, sp.train_dates, view="market_residual", aggregation="trade_weighted"
                )
                oos_ser = build_daily_return_series(
                    split_oos_trades,
                    sp.test_dates,
                    view="market_residual",
                    aggregation="trade_weighted",
                )
                is_scores[sp.split_id, s_idx] = _series_sharpe(is_ser)
                oos_scores[sp.split_id, s_idx] = _series_sharpe(oos_ser)

        n_paths = len(paths)
        path_daily_matrices = [np.zeros((len(days), n_strats), dtype=np.float64) for _ in paths]
        path_trades_by_strat: dict[str, list[list[EvaluatedTrade]]] = {
            s.strategy_id: [[] for _ in range(n_paths)] for s in strat_list
        }
        path_skips_by_strat: dict[str, list[Counter[str]]] = {
            s.strategy_id: [Counter() for _ in range(n_paths)] for s in strat_list
        }
        path_anoms_by_strat: dict[str, list[Counter[str]]] = {
            s.strategy_id: [Counter() for _ in range(n_paths)] for s in strat_list
        }
        cv_path_rows: list[dict[str, Any]] = []

        for s_idx, strat in enumerate(strat_list):
            sid = strat.strategy_id
            for path_id, block_pairs in enumerate(paths):
                p_trades: list[EvaluatedTrade] = []
                p_skips: Counter[str] = Counter()
                p_anoms: Counter[str] = Counter()
                date_meta: dict[dt.date, tuple[int, int]] = {}
                for block_idx, split_id in block_pairs:
                    b_start, b_end = blocks[block_idx]
                    for d_idx in range(b_start, b_end):
                        date_meta[days[d_idx]] = (block_idx, split_id)
                    p_trades.extend(
                        replace(t, path_id=path_id, split_id=split_id)
                        for t in block_oos_trades[(split_id, block_idx, s_idx)]
                    )
                    p_skips.update(block_oos_skips[(split_id, block_idx, s_idx)])
                    p_anoms.update(block_oos_anoms[(split_id, block_idx, s_idx)])

                path_trades_by_strat[sid][path_id] = p_trades
                path_skips_by_strat[sid][path_id] = p_skips
                path_anoms_by_strat[sid][path_id] = p_anoms

                p_daily_rows = _daily_return_rows(p_trades, days)
                for d_idx, row in enumerate(p_daily_rows):
                    day = row["trading_date"]
                    block_idx, split_id = date_meta[day]
                    path_daily_matrices[path_id][d_idx, s_idx] = row["residual_tw"]
                    cv_path_rows.append(
                        {
                            "path_id": path_id,
                            "strategy_id": sid,
                            "trading_date": day,
                            "block_idx": block_idx,
                            "split_id": split_id,
                            "raw_ret": row["raw_tw"],
                            "ebta_ret": row["ebta_tw"],
                            "residual_ret": row["residual_tw"],
                            "raw_ew": row["raw_ew"],
                            "ebta_ew": row["ebta_ew"],
                            "residual_ew": row["residual_ew"],
                            "n_trades": row["n_trades"],
                        }
                    )

        pbo_dict = asdict(compute_pbo(is_scores, oos_scores)) if n_strats >= 2 else None
        median_ebta = float(np.median(fold_ebta_drifts)) if fold_ebta_drifts else 0.0
        return (
            path_trades_by_strat,
            path_skips_by_strat,
            path_anoms_by_strat,
            days,
            path_daily_matrices,
            cv_path_rows,
            pbo_dict,
            median_ebta,
        )

    def _run_walk_forward_splits(
        self,
        strat_list: list[Strategy],
        days: list[dt.date],
        plan: CPCVPlan,
        *,
        slices_by_day: dict[dt.date, Any],
        benchmarks_by_day: dict[dt.date, Any],
        active_loader: MarketDataLoader,
        hooks: ExecutionHooks | None,
    ) -> tuple[
        dict[str, list[EvaluatedTrade]],
        dict[str, Counter[str]],
        dict[str, Counter[str]],
        list[dt.date],
        np.ndarray,
        float,
    ]:
        """Evaluate chronological walk-forward fallback splits."""
        wf_splits = build_walk_forward_splits(
            days,
            plan,
            test_block_td=self.config.cv.walk_forward_test_block_td,
            expanding=self.config.cv.walk_forward_expanding,
        )
        if not wf_splits:
            raise ValueError(
                "Walk-forward schedule produced zero splits for the requested "
                "date range and purge window"
            )
        oos_trades_by_strat: dict[str, list[EvaluatedTrade]] = {
            s.strategy_id: [] for s in strat_list
        }
        skips_by_strat: dict[str, Counter[str]] = {s.strategy_id: Counter() for s in strat_list}
        anoms_by_strat: dict[str, Counter[str]] = {s.strategy_id: Counter() for s in strat_list}
        oos_date_order: list[dt.date] = []
        seen_dates: set[dt.date] = set()
        day_quotes_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] = OrderedDict()
        day_trades_cache: OrderedDict[tuple[dt.date, tuple[str, ...]], Any] = OrderedDict()
        fold_ebta_drifts: list[float] = []
        for sp in wf_splits:
            train_slices = [slices_by_day[d] for d in sp.train_dates]
            ebta_drift = compute_ebta_drift_per_s([benchmarks_by_day[d] for d in sp.train_dates])
            fold_ebta_drifts.append(ebta_drift)
            fold_ctx = FoldContext(
                fold_id=sp.split_id,
                mode="chronological_walk_forward",
                train_start=sp.train_dates[0],
                train_end=sp.train_dates[-1],
                test_start=sp.test_dates[0],
                test_end=sp.test_dates[-1],
            )
            for d in sp.test_dates:
                if d not in seen_dates:
                    seen_dates.add(d)
                    oos_date_order.append(d)
            for strat in strat_list:
                state = strat.fit(train_slices, fold_ctx)
                oos_trades, sk, an = self._simulate_days(
                    strat,
                    state,
                    sp.test_dates,
                    slices_by_day,
                    benchmarks_by_day,
                    active_loader,
                    ebta_drift,
                    hooks=hooks,
                    day_quotes_cache=day_quotes_cache,
                    day_trades_cache=day_trades_cache,
                )
                skips_by_strat[strat.strategy_id].update(sk)
                anoms_by_strat[strat.strategy_id].update(an)
                oos_trades_by_strat[strat.strategy_id].extend(
                    replace(t, path_id=0, split_id=sp.split_id) for t in oos_trades
                )

        eval_dates_oos = oos_date_order or list(days)
        daily_matrix = np.column_stack(
            [
                build_daily_return_series(
                    oos_trades_by_strat[s.strategy_id],
                    eval_dates_oos,
                    view="market_residual",
                    aggregation="trade_weighted",
                )
                for s in strat_list
            ]
        )
        median_ebta = float(np.median(fold_ebta_drifts)) if fold_ebta_drifts else 0.0
        return (
            oos_trades_by_strat,
            skips_by_strat,
            anoms_by_strat,
            eval_dates_oos,
            daily_matrix,
            median_ebta,
        )

    def _assemble_cv_reports(
        self,
        strat_list: list[Strategy],
        days: list[dt.date],
        plan: CPCVPlan,
        *,
        batch_run_id: str,
        now_utc: dt.datetime,
        git_sha: str,
        git_dirty: bool,
        uses_lockbox: bool,
        benchmarks_by_day: dict[dt.date, Any],
        oos_trades_by_strat: dict[str, list[EvaluatedTrade]],
        skips_by_strat: dict[str, Counter[str]],
        anoms_by_strat: dict[str, Counter[str]],
        eval_dates_oos: list[dt.date],
        daily_matrix_for_tests: np.ndarray,
        cv_path_rows: list[dict[str, Any]],
        pbo_dict: dict[str, Any] | None,
        n_bootstrap: int,
        record_ledger: bool,
        path_daily_matrices: Sequence[np.ndarray] | None = None,
        path_trades_by_strat: dict[str, list[list[EvaluatedTrade]]] | None = None,
        path_skips_by_strat: dict[str, list[Counter[str]]] | None = None,
        path_anoms_by_strat: dict[str, list[Counter[str]]] | None = None,
        strategy_run_ids: dict[str, str] | None = None,
        reported_ebta_drift: float | None = None,
    ) -> CVRunReport:
        """Compute multiple-testing stats (SPA/RW/DSR) and optionally persist to ledger."""
        cv_plan_dict = asdict(plan)
        is_cpcv_multi = path_daily_matrices is not None
        model_names = [s.strategy_id for s in strat_list]

        spa_dict: dict[str, Any] | None = None
        rw_dict: dict[str, Any] | None = None
        if len(eval_dates_oos) >= 2:
            if is_cpcv_multi:
                assert path_daily_matrices is not None
                spa_by_path = [
                    compute_hansen_spa(p_mat, n_bootstrap=n_bootstrap)
                    for p_mat in path_daily_matrices
                ]
                rw_by_path = [
                    compute_romano_wolf_stepdown(
                        p_mat, model_names=model_names, n_bootstrap=n_bootstrap
                    )
                    for p_mat in path_daily_matrices
                ]
                spa_dict = aggregate_path_spa(spa_by_path)
                rw_dict = aggregate_path_romano_wolf(rw_by_path, model_names)
            else:
                spa_dict = asdict(
                    compute_hansen_spa(daily_matrix_for_tests, n_bootstrap=n_bootstrap)
                )
                rw_dict = asdict(
                    compute_romano_wolf_stepdown(
                        daily_matrix_for_tests,
                        model_names=model_names,
                        n_bootstrap=n_bootstrap,
                    )
                )

        reports: dict[str, BacktestReport] = {}
        ebta_full = (
            float(reported_ebta_drift)
            if reported_ebta_drift is not None
            else compute_ebta_drift_per_s(list(benchmarks_by_day.values()))
        )
        prior_m_by_family = {
            fid: self.ledger.count_trials(fid) for fid in {s.family_id for s in strat_list}
        }
        family_indices: dict[str, list[int]] = {}
        for idx, strat in enumerate(strat_list):
            family_indices.setdefault(strat.family_id, []).append(idx)

        if is_cpcv_multi:
            assert path_daily_matrices is not None
            fam_m_eff_by_path: dict[str, list[float]] = {
                fid: [
                    float(estimate_effective_trials(p_mat[:, idxs]))
                    for p_mat in path_daily_matrices
                ]
                for fid, idxs in family_indices.items()
            }
            fam_m_eff_single: dict[str, float] = {}
        else:
            fam_m_eff_by_path = {}
            fam_m_eff_single = {
                fid: float(estimate_effective_trials(daily_matrix_for_tests[:, idxs]))
                for fid, idxs in family_indices.items()
            }

        for s_idx, strat in enumerate(strat_list):
            if strategy_run_ids is not None and strat.strategy_id in strategy_run_ids:
                run_id = strategy_run_ids[strat.strategy_id]
            else:
                run_id = batch_run_id if s_idx == 0 else generate_run_id(now_utc)
            prior_m = prior_m_by_family[strat.family_id]
            fam_n = len(family_indices[strat.family_id])
            trial_count_m = max(1, prior_m + fam_n)

            if is_cpcv_multi:
                assert path_daily_matrices is not None
                assert path_trades_by_strat is not None
                assert path_skips_by_strat is not None
                assert path_anoms_by_strat is not None
                p_trades_list = path_trades_by_strat[strat.strategy_id]
                path_audits = [
                    compute_tape_correction_audit(p_trades, eval_dates_oos)
                    for p_trades in p_trades_list
                ]
                audit = aggregate_path_audits(path_audits)
                cpcv_path_summary = summarize_cpcv_path_audits(path_audits)
                per_path_daily = [
                    _daily_return_rows(p_trades, eval_dates_oos) for p_trades in p_trades_list
                ]
                daily_rows = _aggregate_daily_rows_across_paths(per_path_daily)
                dsr_by_path = [
                    compute_deflated_sharpe_ratio(
                        p_mat[:, s_idx],
                        trial_count_m=trial_count_m,
                        effective_trials_m_eff=max(
                            1.0,
                            float(prior_m) + fam_m_eff_by_path[strat.family_id][p_idx],
                        ),
                    )
                    for p_idx, p_mat in enumerate(path_daily_matrices)
                ]
                dsr_payload: dict[str, Any] = aggregate_path_dsr(dsr_by_path)
                skip_summary = _aggregate_counter_medians(path_skips_by_strat[strat.strategy_id])
                anomaly_summary = _aggregate_counter_medians(path_anoms_by_strat[strat.strategy_id])
                trades = [t for p_trades in p_trades_list for t in p_trades]
                aggregation_scope = "cpcv_path_median"
                cpcv_n_paths: int | None = len(path_daily_matrices)
                stats_summary = sanitize_json(
                    {
                        "dsr_residual": dsr_payload,
                        "pbo": pbo_dict,
                        "hansen_spa": spa_dict,
                        "romano_wolf": rw_dict,
                        "cpcv_path_summary": cpcv_path_summary,
                    }
                )
            else:
                trades = oos_trades_by_strat[strat.strategy_id]
                audit = compute_tape_correction_audit(trades, eval_dates_oos)
                daily_rows = _daily_return_rows(trades, eval_dates_oos)
                fam_m_eff = fam_m_eff_single[strat.family_id]
                effective_m = max(1.0, float(prior_m) + fam_m_eff)
                dsr_res = compute_deflated_sharpe_ratio(
                    daily_matrix_for_tests[:, s_idx],
                    trial_count_m=trial_count_m,
                    effective_trials_m_eff=effective_m,
                )
                skip_summary = dict(skips_by_strat[strat.strategy_id])
                anomaly_summary = dict(anoms_by_strat[strat.strategy_id])
                aggregation_scope = "single_path"
                cpcv_n_paths = None
                stats_summary = sanitize_json(
                    {
                        "dsr_residual": asdict(dsr_res),
                        "pbo": pbo_dict,
                        "hansen_spa": spa_dict,
                        "romano_wolf": rw_dict,
                    }
                )

            cfg_hash = compute_config_hash(
                {
                    "strategy_id": strat.strategy_id,
                    "family_id": strat.family_id,
                    "version": strat.version,
                    "params": strat.params(),
                    "execution": asdict(self.config.execution),
                    "cv_plan": cv_plan_dict,
                }
            )
            rep = BacktestReport(
                run_id=run_id,
                strategy_id=strat.strategy_id,
                family_id=strat.family_id,
                strategy_version=strat.version,
                config_hash=cfg_hash,
                date_start=days[0],
                date_end=days[-1],
                trading_days_count=len(days),
                is_lockbox_2025=uses_lockbox,
                run_mode=plan.method,
                aggregation_scope=aggregation_scope,
                trial_count_m=trial_count_m,
                skip_summary=skip_summary,
                exit_anomaly_summary=anomaly_summary,
                ebta_drift_per_s=ebta_full,
                audit=audit,
                stats_summary=stats_summary,
                cv_plan=cv_plan_dict,
                trades=tuple(trades),
                daily_return_rows=tuple(daily_rows),
            )
            if record_ledger:
                strat_cv_rows = [r for r in cv_path_rows if r["strategy_id"] == strat.strategy_id]
                entry = LedgerEntry(
                    schema_version=LEDGER_SCHEMA_VERSION,
                    run_id=run_id,
                    created_at_utc=now_utc.isoformat(),
                    git_sha=git_sha,
                    git_dirty=git_dirty,
                    strategy_id=strat.strategy_id,
                    family_id=strat.family_id,
                    strategy_version=strat.version,
                    config_hash=cfg_hash,
                    strategy_params=strat.params(),
                    date_start=days[0].isoformat(),
                    date_end=days[-1].isoformat(),
                    trading_days_count=len(days),
                    is_lockbox_2025=uses_lockbox,
                    run_mode=plan.method,
                    cv_plan=cv_plan_dict,
                    trial_count_m=trial_count_m,
                    skip_summary=skip_summary,
                    exit_anomaly_summary=anomaly_summary,
                    headline_metrics=_headline_from_audit(
                        audit,
                        aggregation_scope=aggregation_scope,
                        cpcv_n_paths=cpcv_n_paths,
                    ),
                    stats_summary=stats_summary,
                )
                saved = self.ledger.record_run(
                    entry,
                    rep.to_dict(),
                    _trades_to_rows(trades),
                    daily_rows,
                    cv_path_rows=strat_cv_rows or None,
                )
                rep = BacktestReport(**{**rep.__dict__, "ledger_entry": saved})
            reports[strat.strategy_id] = rep

        batch_stats = sanitize_json(
            {"pbo": pbo_dict, "hansen_spa": spa_dict, "romano_wolf": rw_dict}
        )
        return CVRunReport(
            plan=plan,
            primary_strategy_id=strat_list[0].strategy_id,
            reports=reports,
            stats_summary=batch_stats,
        )

    def run_cv(
        self,
        strategies: Strategy | Sequence[Strategy],
        start_date: dt.date,
        end_date: dt.date,
        *,
        mode: str = "rules",
        force_walk_forward: bool = False,
        hooks: ExecutionHooks | None = None,
        lockbox_auth: LockboxAuthorization | None = None,
        record_ledger: bool = True,
        n_bootstrap: int = 500,
    ) -> CVRunReport:
        """Run generalized CPCV (or chronological walk-forward fallback) on 1+ strategies."""
        strat_list = [strategies] if not isinstance(strategies, Sequence) else list(strategies)
        if not strat_list:
            raise ValueError("At least one strategy is required")
        seen_ids: set[str] = set()
        dup_ids: list[str] = []
        for s in strat_list:
            if s.strategy_id in seen_ids and s.strategy_id not in dup_ids:
                dup_ids.append(s.strategy_id)
            seen_ids.add(s.strategy_id)
        if dup_ids:
            raise ValueError(f"Duplicate strategy_id values in run_cv: {sorted(dup_ids)}")

        days = trading_days_in_range(start_date, end_date)
        if not days:
            raise ValueError(f"No NYSE trading days in [{start_date}, {end_date}]")

        plan = self._select_cv_plan(
            strat_list, days, mode=mode, force_walk_forward=force_walk_forward
        )
        now_utc = dt.datetime.now(dt.UTC)
        strategy_run_ids = {s.strategy_id: generate_run_id(now_utc) for s in strat_list}
        batch_run_id = strategy_run_ids[strat_list[0].strategy_id]
        family_run_ids: dict[str, str] = {}
        for s in strat_list:
            family_run_ids.setdefault(s.family_id, strategy_run_ids[s.strategy_id])
        git_sha, git_dirty = detect_git_state()
        uses_lockbox, active_loader = self._prepare_lockbox_and_loader(
            run_id=batch_run_id,
            strategies=strat_list,
            start_date=start_date,
            end_date=end_date,
            days=days,
            lockbox_auth=lockbox_auth,
            git_sha=git_sha,
            git_dirty=git_dirty,
            family_run_ids=family_run_ids,
        )

        slices_by_day = {d: active_loader.load_day_slice(d) for d in days}
        benchmarks_by_day = {d: active_loader.load_day_benchmark(d) for d in days}

        if plan.method == "cpcv" and plan.n_blocks is not None and plan.k_test is not None:
            (
                path_trades_by_strat,
                path_skips_by_strat,
                path_anoms_by_strat,
                eval_dates_oos,
                path_daily_matrices,
                cv_path_rows,
                pbo_dict,
                median_ebta,
            ) = self._run_cpcv_splits(
                strat_list,
                days,
                plan,
                slices_by_day=slices_by_day,
                benchmarks_by_day=benchmarks_by_day,
                active_loader=active_loader,
                hooks=hooks,
            )
            return self._assemble_cv_reports(
                strat_list,
                days,
                plan,
                batch_run_id=batch_run_id,
                now_utc=now_utc,
                git_sha=git_sha,
                git_dirty=git_dirty,
                uses_lockbox=uses_lockbox,
                benchmarks_by_day=benchmarks_by_day,
                oos_trades_by_strat={},
                skips_by_strat={},
                anoms_by_strat={},
                eval_dates_oos=eval_dates_oos,
                daily_matrix_for_tests=path_daily_matrices[0],
                cv_path_rows=cv_path_rows,
                pbo_dict=pbo_dict,
                n_bootstrap=n_bootstrap,
                record_ledger=record_ledger,
                path_daily_matrices=path_daily_matrices,
                path_trades_by_strat=path_trades_by_strat,
                path_skips_by_strat=path_skips_by_strat,
                path_anoms_by_strat=path_anoms_by_strat,
                strategy_run_ids=strategy_run_ids,
                reported_ebta_drift=median_ebta,
            )

        (
            oos_trades_by_strat,
            skips_by_strat,
            anoms_by_strat,
            eval_dates_oos,
            daily_matrix_for_tests,
            median_ebta,
        ) = self._run_walk_forward_splits(
            strat_list,
            days,
            plan,
            slices_by_day=slices_by_day,
            benchmarks_by_day=benchmarks_by_day,
            active_loader=active_loader,
            hooks=hooks,
        )
        return self._assemble_cv_reports(
            strat_list,
            days,
            plan,
            batch_run_id=batch_run_id,
            now_utc=now_utc,
            git_sha=git_sha,
            git_dirty=git_dirty,
            uses_lockbox=uses_lockbox,
            benchmarks_by_day=benchmarks_by_day,
            oos_trades_by_strat=oos_trades_by_strat,
            skips_by_strat=skips_by_strat,
            anoms_by_strat=anoms_by_strat,
            eval_dates_oos=eval_dates_oos,
            daily_matrix_for_tests=daily_matrix_for_tests,
            cv_path_rows=[],
            pbo_dict=None,
            n_bootstrap=n_bootstrap,
            record_ledger=record_ledger,
            strategy_run_ids=strategy_run_ids,
            reported_ebta_drift=median_ebta,
        )
