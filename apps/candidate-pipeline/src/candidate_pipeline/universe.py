"""PIT refdata wrapper backed by `forup_lake.refdata` and `candidate_pipeline.calendar`."""

from __future__ import annotations

import datetime as dt

from forup_lake.refdata import (
    MEMBERSHIPS_REL_PATH,
    SPLITS_REL_PATH,
    MembershipInterval,
    SplitEvent,
)
from forup_lake.refdata import (
    RefdataSnapshot as _BaseRefdataSnapshot,
)

from candidate_pipeline.calendar import future_trading_days


class RefdataSnapshot(_BaseRefdataSnapshot):
    """`forup_lake.refdata.RefdataSnapshot` wired with NYSE `future_trading_days`."""

    def bars_scope_members(
        self,
        trading_date: dt.date,
        *,
        warmup_td: int = 60,
        future_days_fn=None,
    ) -> list[tuple[str, str]]:
        return super().bars_scope_members(
            trading_date,
            warmup_td=warmup_td,
            future_days_fn=future_days_fn or future_trading_days,
        )


__all__ = [
    "MEMBERSHIPS_REL_PATH",
    "SPLITS_REL_PATH",
    "MembershipInterval",
    "RefdataSnapshot",
    "SplitEvent",
]
