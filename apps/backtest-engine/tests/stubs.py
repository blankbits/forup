"""Minimal synthetic smoke-test strategy stubs (zero production strategies)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

from backtest_engine.data import DaySlice
from backtest_engine.strategy import EodExit, FixedHorizonExit, FoldContext, OrderIntent


@dataclass
class FixedSideStub:
    strategy_id: str = "stub_fixed_side"
    family_id: str = "stub_family"
    version: str = "0.1"
    max_lookback_td: int = 20
    max_holding_td: int = 0
    side: Literal[1, -1] = 1
    horizon_s: int | None = 60
    weight: float = 1.0

    def params(self) -> dict[str, Any]:
        return {"side": self.side, "horizon_s": self.horizon_s, "weight": self.weight}

    def fit(self, train_slices: Sequence[DaySlice], fold_ctx: FoldContext) -> dict[str, Any]:
        del fold_ctx
        return {"train_days": len(train_slices)}

    def generate_intents(self, day_slice: DaySlice, state: Any) -> Sequence[OrderIntent]:
        del state
        exit_spec = FixedHorizonExit(self.horizon_s) if self.horizon_s else EodExit()
        return [
            OrderIntent(
                event_id=str(c["event_id"]),
                trading_date=day_slice.trading_date,
                composite_figi=str(c["composite_figi"]),
                ticker=str(c["ticker"]),
                signal_ts_ns=int(c["signal_ts_ns"]),
                side=self.side,
                exit_spec=exit_spec,
                weight=self.weight,
                has_later_corrected_trade=bool(c.get("has_later_corrected_trade", False)),
            )
            for c in day_slice.candidates
        ]


@dataclass
class SideByLevelStub:
    strategy_id: str = "stub_side_by_level"
    family_id: str = "stub_family"
    version: str = "0.1"
    max_lookback_td: int = 5
    max_holding_td: int = 0
    horizon_s: int = 60
    invert: bool = False

    def params(self) -> dict[str, Any]:
        return {"horizon_s": self.horizon_s, "invert": self.invert}

    def fit(self, train_slices: Sequence[DaySlice], fold_ctx: FoldContext) -> None:
        del train_slices, fold_ctx
        return None

    def generate_intents(self, day_slice: DaySlice, state: Any) -> Sequence[OrderIntent]:
        del state
        out: list[OrderIntent] = []
        for c in day_slice.candidates:
            side: Literal[1, -1] = 1 if c.get("level_side") == "high" else -1
            if self.invert:
                side = -1 if side == 1 else 1
            out.append(
                OrderIntent(
                    event_id=str(c["event_id"]),
                    trading_date=day_slice.trading_date,
                    composite_figi=str(c["composite_figi"]),
                    ticker=str(c["ticker"]),
                    signal_ts_ns=int(c["signal_ts_ns"]),
                    side=side,
                    exit_spec=FixedHorizonExit(self.horizon_s),
                    has_later_corrected_trade=bool(c.get("has_later_corrected_trade", False)),
                )
            )
        return out
