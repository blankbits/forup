"""Strategy-agnostic interface protocols and order intent models (Layer 2 boundary).

Strategies live outside this package and plug in via the `Strategy` protocol without
coupling engine code to any single trading idea. Position sizing, risk controls, and
portfolio/concurrency limits belong strictly to external Layer 3 strategies.
"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol

from forup_lake.calendar import DEFAULT_EOD_BUFFER_S, NS_PER_SECOND, SessionInfo

from backtest_engine.data import DaySlice


class ExitSpec(Protocol):
    """Computes the target exit timestamp (UTC ns) for an entered trade."""

    def label(self) -> str: ...

    def resolve_exit_ts_ns(self, entry_ts_ns: int, session: SessionInfo) -> int: ...


@dataclass(frozen=True)
class FixedHorizonExit:
    """Exit after `horizon_s` seconds, capped at the session EOD cutoff."""

    horizon_s: int
    eod_buffer_before_close_s: int = DEFAULT_EOD_BUFFER_S

    def __post_init__(self) -> None:
        if self.horizon_s <= 0:
            raise ValueError("horizon_s must be positive")

    def label(self) -> str:
        return f"fixed_{self.horizon_s}s"

    def resolve_exit_ts_ns(self, entry_ts_ns: int, session: SessionInfo) -> int:
        cutoff = session.eod_cutoff_ts_ns(self.eod_buffer_before_close_s)
        return min(int(entry_ts_ns) + int(self.horizon_s) * NS_PER_SECOND, cutoff)


@dataclass(frozen=True)
class EodExit:
    """Exit at the session EOD cutoff (`15:55 ET` regular / `12:55 ET` early close)."""

    buffer_before_close_s: int = DEFAULT_EOD_BUFFER_S

    def label(self) -> str:
        return f"eod_-{self.buffer_before_close_s}s"

    def resolve_exit_ts_ns(self, entry_ts_ns: int, session: SessionInfo) -> int:
        del entry_ts_ns
        return session.eod_cutoff_ts_ns(self.buffer_before_close_s)


@dataclass(frozen=True)
class OrderIntent:
    """Causal trading intent emitted by a strategy for a single candidate event.

    `weight` is an optional numeric input supplied by the strategy for trade-weighted
    aggregation; the engine never computes position sizing or enforces risk/position limits.
    """

    event_id: str
    trading_date: dt.date
    composite_figi: str
    ticker: str
    signal_ts_ns: int
    side: Literal[1, -1]  # +1 = long, -1 = short
    exit_spec: ExitSpec
    weight: float = 1.0
    has_later_corrected_trade: bool = False
    tags: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.side not in (1, -1):
            raise ValueError(f"side must be +1 or -1, got {self.side}")
        if not math.isfinite(self.weight) or self.weight <= 0.0:
            raise ValueError(f"weight must be finite and positive, got {self.weight}")


@dataclass(frozen=True)
class FoldContext:
    """Metadata describing the active single-run or CV evaluation fold."""

    fold_id: int | None
    mode: str  # "single" | "cpcv" | "chronological_walk_forward"
    train_start: dt.date | None
    train_end: dt.date | None
    test_start: dt.date
    test_end: dt.date


class Strategy(Protocol):
    """Protocol implemented by external Layer 3 strategy definitions."""

    strategy_id: str
    family_id: str
    version: str
    max_lookback_td: int
    max_holding_td: int

    def params(self) -> dict[str, Any]: ...

    def fit(self, train_slices: Sequence[DaySlice], fold_ctx: FoldContext) -> Any: ...

    def generate_intents(self, day_slice: DaySlice, state: Any) -> Sequence[OrderIntent]: ...
