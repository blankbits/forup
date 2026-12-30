"""Quote-based NBBO execution simulator with hygiene filters and v2 plugin hooks.

v1 model:
- Simulates entry against the prevailing RTH NBBO quote snapshot at `T + entry_delay_s`
  (default `T + 1s`, long buys ask, short sells bid).
- Pre-market quotes (`bucket_end_ts < rth_open_ts_ns`) are excluded by default so signals
  near `09:30 ET` never fill on stale pre-market quotes (`entry_no_rth_quote`).
- Skips and logs entry intents failing quote hygiene: locked/crossed, stale (`> 15s`),
  or wide spread (`> 30 bps`).
- On exit, never silently drops an already-entered trade: if the exit quote is missing
  or locked/crossed, rolls forward to the earliest clean RTH quote up to `rth_close_ts_ns`
  (`exit_rolled_forward_quote`); if none exists, falls back to the last RTH `trades_1s`
  close (`exit_fallback_trades_1s`). Stale/wide exit quotes are filled and flagged.

Deferred v2 plugin hooks are typed and wired as no-ops on `ExecutionHooks`:
`tick_replay_hook`, `depth_cap_hook`, `fee_hook`, `borrow_cost_hook`, `ssr_hook`.
"""

from __future__ import annotations

import datetime as dt
import math
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from forup_lake.calendar import NS_PER_SECOND, SessionInfo

from backtest_engine.config import QuoteHygieneConfig
from backtest_engine.data import DayQuotes, DayTradesClose, QuoteSnapshot
from backtest_engine.strategy import OrderIntent


@dataclass(frozen=True)
class TradeFill:
    """Simulated executed trade with full entry/exit quote metadata and anomalies."""

    event_id: str
    trading_date: dt.date
    composite_figi: str
    ticker: str
    side: Literal[1, -1]
    exit_label: str
    signal_ts_ns: int
    entry_ts_ns: int
    exit_ts_ns: int
    entry_sec_since_open: int
    exit_sec_since_open: int
    holding_s: float
    entry_price: float
    exit_price: float
    entry_bid: float | None
    entry_ask: float | None
    entry_spread_bps: float | None
    entry_quote_age_s: float | None
    exit_bid: float | None
    exit_ask: float | None
    exit_spread_bps: float | None
    exit_quote_age_s: float | None
    weight: float
    has_later_corrected_trade: bool
    exit_anomalies: tuple[str, ...] = ()
    fee_bps: float = 0.0
    borrow_bps: float = 0.0
    tags: dict[str, Any] = field(default_factory=dict)

    @property
    def gross_return(self) -> float:
        return self.side * ((self.exit_price / self.entry_price) - 1.0)


@dataclass(frozen=True)
class SkippedIntent:
    """Entry (or unresolved exit) intent rejected by execution hygiene rules."""

    event_id: str
    trading_date: dt.date
    composite_figi: str
    ticker: str
    signal_ts_ns: int
    side: Literal[1, -1]
    reason: str
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class ExecutionDayResult:
    fills: list[TradeFill]
    skips: list[SkippedIntent]
    skip_counts: dict[str, int]
    exit_anomaly_counts: dict[str, int]


@dataclass(frozen=True)
class ExecutionHooks:
    """Typed v2 extension hooks (all no-op `None` in v1)."""

    tick_replay_hook: Callable[[OrderIntent, SessionInfo], tuple[float, float] | None] | None = None
    depth_cap_hook: Callable[[OrderIntent, QuoteSnapshot], float] | None = None
    fee_hook: Callable[[TradeFill], float] | None = None
    borrow_cost_hook: Callable[[TradeFill], float] | None = None
    ssr_hook: Callable[[OrderIntent, SessionInfo], bool] | None = None


class ExecutionModel(Protocol):
    """Protocol for simulating daily order execution."""

    def simulate_day(
        self,
        intents: Sequence[OrderIntent],
        quotes: DayQuotes,
        session: SessionInfo,
        *,
        trades_close_fallback: DayTradesClose | None = None,
        trades_close_loader: Callable[[], DayTradesClose | None] | None = None,
        hooks: ExecutionHooks | None = None,
    ) -> ExecutionDayResult: ...


class NBBOQuoteExecutionModel:
    """Quote-based NBBO execution simulator (`T + entry_delay_s` ASOF snapshot)."""

    def __init__(self, hygiene: QuoteHygieneConfig | None = None) -> None:
        self.hygiene = hygiene or QuoteHygieneConfig()

    def simulate_day(
        self,
        intents: Sequence[OrderIntent],
        quotes: DayQuotes,
        session: SessionInfo,
        *,
        trades_close_fallback: DayTradesClose | None = None,
        trades_close_loader: Callable[[], DayTradesClose | None] | None = None,
        hooks: ExecutionHooks | None = None,
    ) -> ExecutionDayResult:
        active_hooks = hooks or ExecutionHooks()
        fills: list[TradeFill] = []
        skips: list[SkippedIntent] = []
        skip_counter: Counter[str] = Counter()
        anomaly_counter: Counter[str] = Counter()
        h = self.hygiene
        resolved_fallback = trades_close_fallback
        fallback_loaded = trades_close_fallback is not None

        for intent in intents:
            entry_target_ts_ns = int(intent.signal_ts_ns) + int(h.entry_delay_s) * NS_PER_SECOND
            eod_cutoff_ts_ns = session.eod_cutoff_ts_ns(h.eod_buffer_before_close_s)
            exit_target_ts_ns = min(
                int(intent.exit_spec.resolve_exit_ts_ns(entry_target_ts_ns, session)),
                int(eod_cutoff_ts_ns),
            )
            if entry_target_ts_ns >= exit_target_ts_ns:
                skip_counter["entry_after_exit_cutoff"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_after_exit_cutoff",
                        detail={
                            "entry_target_ts_ns": entry_target_ts_ns,
                            "exit_target_ts_ns": exit_target_ts_ns,
                        },
                    )
                )
                continue

            if active_hooks.ssr_hook is not None and active_hooks.ssr_hook(intent, session):
                skip_counter["entry_ssr_blocked"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_ssr_blocked",
                    )
                )
                continue

            entry_q = quotes.asof_quote(intent.ticker, entry_target_ts_ns)
            if entry_q is None:
                skip_counter["entry_no_rth_quote"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_no_rth_quote",
                        detail={"entry_target_ts_ns": entry_target_ts_ns},
                    )
                )
                continue

            if not entry_q.is_valid_nbbo:
                skip_counter["entry_missing_quote"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_missing_quote",
                        detail={"entry_target_ts_ns": entry_target_ts_ns},
                    )
                )
                continue

            if not entry_q.is_clean(reject_locked_or_crossed=h.reject_locked_or_crossed):
                skip_counter["entry_locked_crossed"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_locked_crossed",
                        detail={
                            "bid_price": entry_q.bid_price,
                            "ask_price": entry_q.ask_price,
                            "is_locked": entry_q.is_locked,
                        },
                    )
                )
                continue

            entry_age_s = entry_q.age_s(entry_target_ts_ns)
            if entry_age_s > h.max_quote_age_s:
                skip_counter["entry_stale_quote"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_stale_quote",
                        detail={"quote_age_s": round(entry_age_s, 4)},
                    )
                )
                continue

            entry_spread_bps = entry_q.spread_bps()
            if entry_spread_bps is None or entry_spread_bps > h.max_spread_bps:
                skip_counter["entry_wide_spread"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="entry_wide_spread",
                        detail={"spread_bps": entry_spread_bps},
                    )
                )
                continue

            assert entry_q.bid_price is not None and entry_q.ask_price is not None
            entry_price = entry_q.ask_price if intent.side == 1 else entry_q.bid_price
            hook_override = (
                active_hooks.tick_replay_hook(intent, session)
                if active_hooks.tick_replay_hook is not None
                else None
            )
            if hook_override is not None:
                h_entry, h_exit = float(hook_override[0]), float(hook_override[1])
                if not (math.isfinite(h_entry) and h_entry > 0.0):
                    raise ValueError(
                        f"tick_replay_hook returned invalid entry_price={h_entry!r} "
                        f"for event_id={intent.event_id}"
                    )
                if not (math.isfinite(h_exit) and h_exit > 0.0):
                    raise ValueError(
                        f"tick_replay_hook returned invalid exit_price={h_exit!r} "
                        f"for event_id={intent.event_id}"
                    )
                entry_price = h_entry
            weight = float(intent.weight)
            if not (math.isfinite(weight) and weight > 0.0):
                raise ValueError(
                    f"OrderIntent has invalid weight={weight!r} for event_id={intent.event_id}"
                )
            if active_hooks.depth_cap_hook is not None:
                weight = float(active_hooks.depth_cap_hook(intent, entry_q))
                if not (math.isfinite(weight) and weight >= 0.0):
                    raise ValueError(
                        f"depth_cap_hook returned invalid weight={weight!r} "
                        f"for event_id={intent.event_id}"
                    )
                if weight == 0.0:
                    skip_counter["entry_depth_capped"] += 1
                    skips.append(
                        SkippedIntent(
                            event_id=intent.event_id,
                            trading_date=intent.trading_date,
                            composite_figi=intent.composite_figi,
                            ticker=intent.ticker,
                            signal_ts_ns=intent.signal_ts_ns,
                            side=intent.side,
                            reason="entry_depth_capped",
                            detail={"raw_weight": float(intent.weight)},
                        )
                    )
                    continue

            # Exit resolution: never silently drop an already-entered trade.
            exit_anomalies: list[str] = []
            fb_has_corrected = False
            exit_ts_ns = exit_target_ts_ns
            exit_q = quotes.asof_quote(intent.ticker, exit_target_ts_ns)
            exit_q_clean = exit_q is not None and exit_q.is_clean(
                reject_locked_or_crossed=h.reject_locked_or_crossed
            )
            exit_q_fresh = (
                exit_q is not None
                and exit_q_clean
                and exit_q.age_s(exit_target_ts_ns) <= h.max_quote_age_s
            )
            exit_price: float | None = None
            exit_bid: float | None = None
            exit_ask: float | None = None
            exit_spread_bps: float | None = None
            exit_age_s: float | None = None

            if hook_override is not None:
                exit_price = float(hook_override[1])
                exit_anomalies.append("tick_replay_hook")
            elif exit_q_fresh and exit_q is not None:
                assert exit_q.bid_price is not None and exit_q.ask_price is not None
                exit_bid = exit_q.bid_price
                exit_ask = exit_q.ask_price
                exit_price = exit_bid if intent.side == 1 else exit_ask
                exit_spread_bps = exit_q.spread_bps()
                exit_age_s = exit_q.age_s(exit_target_ts_ns)
                if exit_spread_bps is not None and exit_spread_bps > h.max_spread_bps:
                    exit_anomalies.append("exit_wide_spread")
            else:
                rolled = quotes.next_clean_quote_after(
                    intent.ticker,
                    exit_target_ts_ns,
                    session.rth_close_ts_ns,
                    reject_locked_or_crossed=h.reject_locked_or_crossed,
                )
                if rolled is not None:
                    assert rolled.bid_price is not None and rolled.ask_price is not None
                    exit_ts_ns = int(rolled.bucket_end_ts)
                    exit_bid = rolled.bid_price
                    exit_ask = rolled.ask_price
                    exit_price = exit_bid if intent.side == 1 else exit_ask
                    exit_spread_bps = rolled.spread_bps()
                    exit_age_s = rolled.age_s(exit_ts_ns)
                    exit_anomalies.append("exit_rolled_forward_quote")
                    if exit_q_clean:
                        exit_anomalies.append("exit_rolled_from_stale_quote")
                    if exit_spread_bps is not None and exit_spread_bps > h.max_spread_bps:
                        exit_anomalies.append("exit_wide_spread")
                else:
                    if not fallback_loaded and trades_close_loader is not None:
                        resolved_fallback = trades_close_loader()
                        fallback_loaded = True
                    fb_res = self._resolve_trades_1s_exit_fallback(
                        resolved_fallback,
                        composite_figi=intent.composite_figi,
                        session=session,
                        entry_target_ts_ns=entry_target_ts_ns,
                        exit_target_ts_ns=exit_target_ts_ns,
                        exit_q=exit_q,
                        exit_q_clean=exit_q_clean,
                        max_quote_age_s=h.max_quote_age_s,
                    )
                    if fb_res is not None:
                        exit_ts_ns, exit_price, fb_has_corrected = fb_res
                        exit_anomalies.append("exit_fallback_trades_1s")
                    if (
                        exit_price is None
                        and exit_q_clean
                        and exit_q is not None
                        and int(exit_q.bucket_end_ts) > int(entry_target_ts_ns)
                    ):
                        assert exit_q.bid_price is not None and exit_q.ask_price is not None
                        exit_bid = exit_q.bid_price
                        exit_ask = exit_q.ask_price
                        exit_price = exit_bid if intent.side == 1 else exit_ask
                        exit_spread_bps = exit_q.spread_bps()
                        exit_age_s = exit_q.age_s(exit_target_ts_ns)
                        exit_anomalies.append("exit_stale_quote")
                        if exit_spread_bps is not None and exit_spread_bps > h.max_spread_bps:
                            exit_anomalies.append("exit_wide_spread")

            if exit_price is None:
                skip_counter["exit_unresolved"] += 1
                skips.append(
                    SkippedIntent(
                        event_id=intent.event_id,
                        trading_date=intent.trading_date,
                        composite_figi=intent.composite_figi,
                        ticker=intent.ticker,
                        signal_ts_ns=intent.signal_ts_ns,
                        side=intent.side,
                        reason="exit_unresolved",
                        detail={"exit_target_ts_ns": exit_target_ts_ns},
                    )
                )
                continue

            for anomaly in exit_anomalies:
                anomaly_counter[anomaly] += 1

            raw_e_sec = session.sec_since_open(entry_target_ts_ns)
            raw_x_sec = session.sec_since_open(exit_ts_ns)
            entry_sec = max(1, min(session.session_duration_s, raw_e_sec))
            exit_sec = max(entry_sec, min(session.session_duration_s, raw_x_sec))
            holding_s = max(0.0, (exit_ts_ns - entry_target_ts_ns) / float(NS_PER_SECOND))

            fill = TradeFill(
                event_id=intent.event_id,
                trading_date=intent.trading_date,
                composite_figi=intent.composite_figi,
                ticker=intent.ticker,
                side=intent.side,
                exit_label=intent.exit_spec.label(),
                signal_ts_ns=intent.signal_ts_ns,
                entry_ts_ns=entry_target_ts_ns,
                exit_ts_ns=exit_ts_ns,
                entry_sec_since_open=entry_sec,
                exit_sec_since_open=exit_sec,
                holding_s=holding_s,
                entry_price=entry_price,
                exit_price=exit_price,
                entry_bid=entry_q.bid_price,
                entry_ask=entry_q.ask_price,
                entry_spread_bps=entry_spread_bps,
                entry_quote_age_s=entry_age_s,
                exit_bid=exit_bid,
                exit_ask=exit_ask,
                exit_spread_bps=exit_spread_bps,
                exit_quote_age_s=exit_age_s,
                weight=weight,
                has_later_corrected_trade=(
                    bool(intent.has_later_corrected_trade) or fb_has_corrected
                ),
                exit_anomalies=tuple(exit_anomalies),
                tags=dict(intent.tags),
            )
            if active_hooks.fee_hook is not None or active_hooks.borrow_cost_hook is not None:
                fee_bps = float(active_hooks.fee_hook(fill)) if active_hooks.fee_hook else 0.0
                borrow_bps = (
                    float(active_hooks.borrow_cost_hook(fill))
                    if active_hooks.borrow_cost_hook
                    else 0.0
                )
                if not math.isfinite(fee_bps):
                    raise ValueError(f"Non-finite fee_bps returned by fee_hook: {fee_bps!r}")
                if not math.isfinite(borrow_bps):
                    raise ValueError(
                        f"Non-finite borrow_bps returned by borrow_cost_hook: {borrow_bps!r}"
                    )
                from dataclasses import replace

                fill = replace(fill, fee_bps=fee_bps, borrow_bps=borrow_bps)
            fills.append(fill)

        return ExecutionDayResult(
            fills=fills,
            skips=skips,
            skip_counts=dict(skip_counter),
            exit_anomaly_counts=dict(anomaly_counter),
        )

    @staticmethod
    def _resolve_trades_1s_exit_fallback(
        resolved_fallback: DayTradesClose | None,
        *,
        composite_figi: str,
        session: SessionInfo,
        entry_target_ts_ns: int,
        exit_target_ts_ns: int,
        exit_q: QuoteSnapshot | None,
        exit_q_clean: bool,
        max_quote_age_s: float,
    ) -> tuple[int, float, bool] | None:
        """Resolve exit fill from `trades_1s` closes without rewinding or stale lookups."""
        if resolved_fallback is None:
            return None
        raw_e_sec = session.sec_since_open(entry_target_ts_ns)
        min_entry_sec = max(1, min(session.session_duration_s, raw_e_sec))
        raw_max_sec = session.sec_since_open(exit_target_ts_ns)
        max_sec = max(min_entry_sec, min(session.session_duration_s, raw_max_sec))
        fb: tuple[int, float, bool] | None = None
        if max_sec < session.session_duration_s:
            fb = resolved_fallback.next_close_after_with_flag(
                composite_figi, max_sec + 1, session.session_duration_s
            )
        if fb is None:
            asof_fb = resolved_fallback.asof_close_with_flag(composite_figi, max_sec)
            if asof_fb is not None and asof_fb[0] > min_entry_sec:
                asof_ts_ns = session.rth_open_ts_ns + asof_fb[0] * NS_PER_SECOND
                locked_or_crossed = (
                    exit_q is not None and exit_q.is_valid_nbbo and not exit_q_clean
                )
                ref_ts_ns = (
                    int(exit_q.bucket_end_ts)
                    if (
                        locked_or_crossed
                        and exit_q is not None
                        and asof_ts_ns <= int(exit_q.bucket_end_ts)
                    )
                    else int(exit_target_ts_ns)
                )
                age_ns = ref_ts_ns - asof_ts_ns
                within_age = 0 <= age_ns <= int(max_quote_age_s * NS_PER_SECOND)
                if within_age and (
                    exit_q is None
                    or asof_ts_ns > int(exit_q.bucket_end_ts)
                    or locked_or_crossed
                ):
                    fb = asof_fb
        if fb is None:
            return None
        fb_sec, fb_close, fb_corr = fb
        exit_ts_ns = max(
            int(exit_target_ts_ns),
            session.rth_open_ts_ns + fb_sec * NS_PER_SECOND,
        )
        return exit_ts_ns, float(fb_close), bool(fb_corr)

