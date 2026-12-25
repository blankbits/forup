"""Unit tests for NYSE calendar (DST & early closes) and PIT universe/splits resolver."""

from __future__ import annotations

import datetime as dt

import pytest

from candidate_pipeline.calendar import (
    NS_PER_SECOND,
    is_trading_day,
    prior_trading_days,
    session_info,
    trading_days_between,
)
from candidate_pipeline.universe import MembershipInterval, RefdataSnapshot, SplitEvent


def test_calendar_handles_dst_and_early_closes() -> None:
    # Winter (EST = UTC-5): 09:30 ET == 14:30 UTC
    winter = session_info(dt.date(2025, 1, 2))
    assert not winter.is_early_close
    assert winter.session_duration_s == 23_400
    assert dt.datetime.fromtimestamp(winter.rth_open_ts_ns / NS_PER_SECOND, dt.UTC) == dt.datetime(
        2025, 1, 2, 14, 30, tzinfo=dt.UTC
    )

    # Summer (EDT = UTC-4): 09:30 ET == 13:30 UTC
    summer = session_info(dt.date(2025, 6, 10))
    assert not summer.is_early_close
    assert summer.session_duration_s == 23_400
    assert dt.datetime.fromtimestamp(summer.rth_open_ts_ns / NS_PER_SECOND, dt.UTC) == dt.datetime(
        2025, 6, 10, 13, 30, tzinfo=dt.UTC
    )

    # Day after Thanksgiving 2024 (2024-11-29): 13:00 ET early close = 12,600s
    early = session_info(dt.date(2024, 11, 29))
    assert early.is_early_close
    assert early.session_duration_s == 12_600

    # Weekend / holiday rejected
    assert not is_trading_day(dt.date(2024, 11, 28))  # Thanksgiving
    assert not is_trading_day(dt.date(2024, 11, 30))  # Saturday

    # prior_trading_days with exclude_early_close skips 2024-11-29
    with_early = prior_trading_days(dt.date(2024, 12, 2), 3, exclude_early_close=False)
    without_early = prior_trading_days(dt.date(2024, 12, 2), 3, exclude_early_close=True)
    assert dt.date(2024, 11, 29) in with_early
    assert dt.date(2024, 11, 29) not in without_early
    assert len(without_early) == 3

    assert trading_days_between(dt.date(2024, 11, 27), dt.date(2024, 12, 2)) == 2


def test_universe_warmup_and_strictly_causal_splits() -> None:
    snap = RefdataSnapshot(
        universe_id="SP500",
        memberships=[
            MembershipInterval("SP500", "AAPL", dt.date(2015, 12, 29), None, "BBG_AAPL"),
            MembershipInterval("SP500", "NEWX", dt.date(2024, 6, 10), None, "BBG_NEWX"),
        ],
        splits=[
            SplitEvent("s1", "BBG_AAPL", "AAPL", dt.date(2024, 6, 10), 0.1, 10.0),
            SplitEvent("s2", "BBG_AAPL", "AAPL", dt.date(2024, 7, 1), 0.5, 2.0),
        ],
        memberships_sha256="abc",
        splits_sha256="def",
    )

    # On 2024-06-03 (5 trading days before NEWX joins):
    # - active_members contains only AAPL
    # - bars_scope_members(warmup_td=60) includes NEWX for 60td lookback warm-up!
    assert snap.active_members(dt.date(2024, 6, 3)) == [("BBG_AAPL", "AAPL")]
    scoped = dict(snap.bars_scope_members(dt.date(2024, 6, 3), warmup_td=60))
    assert "BBG_AAPL" in scoped and "BBG_NEWX" in scoped

    # Strictly causal split factors:
    # Target 2024-06-10 sees split s1 (execution_date == 2024-06-10) for prior hist_date 2024-06-07,
    # and NEVER sees future split s2 (2024-07-01)!
    p_adj, v_adj, flag = snap.split_factors("BBG_AAPL", dt.date(2024, 6, 7), dt.date(2024, 6, 10))
    assert p_adj == pytest.approx(0.1)
    assert v_adj == pytest.approx(10.0)
    assert flag is True

    # On 2024-06-07 targeting 2024-06-07 (or hist_date 2024-06-06 targeting 2024-06-07):
    # split on 2024-06-10 is strictly in the future -> factor must be 1.0!
    p_adj2, v_adj2, flag2 = snap.split_factors("BBG_AAPL", dt.date(2024, 6, 6), dt.date(2024, 6, 7))
    assert p_adj2 == pytest.approx(1.0)
    assert v_adj2 == pytest.approx(1.0)
    assert flag2 is False

    # Target 2024-07-02 sees BOTH s1 and s2 for hist_date 2024-06-07 -> 0.05 / 20.0.
    p_adj3, v_adj3, flag3 = snap.split_factors("BBG_AAPL", dt.date(2024, 6, 7), dt.date(2024, 7, 2))
    assert p_adj3 == pytest.approx(0.05)
    assert v_adj3 == pytest.approx(20.0)
    assert flag3 is True
