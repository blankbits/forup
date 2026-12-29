"""Tests enforcing the hard single-use 2025 out-of-sample lockbox."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
from forup_lake.storage import create_storage_backend
from stubs import FixedSideStub

from backtest_engine.config import EngineConfig
from backtest_engine.data import MarketDataLoader
from backtest_engine.ledger import ExperimentLedger
from backtest_engine.lockbox import (
    DEFAULT_RESEARCH_END_DATE,
    LOCKBOX_ENV_ACK,
    LOCKBOX_ENV_VAR,
    LockboxAuthorization,
    LockboxViolationError,
    assert_dates_allowed,
)
from backtest_engine.runner import BacktestRunner


def test_default_ceiling_allows_2024_and_blocks_2025() -> None:
    assert assert_dates_allowed([DEFAULT_RESEARCH_END_DATE]) is False
    with pytest.raises(LockboxViolationError):
        assert_dates_allowed([dt.date(2025, 1, 2)])


def test_authorize_requires_reason_and_env_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(LOCKBOX_ENV_VAR, raising=False)
    with pytest.raises(LockboxViolationError):
        LockboxAuthorization.authorize("final check")

    monkeypatch.setenv(LOCKBOX_ENV_VAR, LOCKBOX_ENV_ACK)
    with pytest.raises(LockboxViolationError):
        LockboxAuthorization.authorize("   ")

    auth = LockboxAuthorization.authorize("final holdout eval", authorized_by="tester")
    assert auth.is_valid()
    assert assert_dates_allowed([dt.date(2025, 1, 2)], authorization=auth) is True


def test_loader_blocks_2025_without_audit_record(
    synthetic_lake: tuple[Path, EngineConfig],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, cfg = synthetic_lake
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)

    with pytest.raises(LockboxViolationError):
        loader.load_day_slice(dt.date(2025, 1, 2))
    with pytest.raises(LockboxViolationError):
        loader.load_day_quotes(dt.date(2025, 1, 2))
    with pytest.raises(LockboxViolationError):
        loader.load_day_benchmark(dt.date(2025, 1, 2))
    with pytest.raises(LockboxViolationError):
        loader.available_trading_days(dt.date(2024, 12, 30), dt.date(2025, 1, 2))

    # Even with a valid token, direct MarketDataLoader read requires lockbox_audit_recorded=True.
    monkeypatch.setenv(LOCKBOX_ENV_VAR, LOCKBOX_ENV_ACK)
    auth = LockboxAuthorization.authorize("unit test")
    loader_no_audit = MarketDataLoader(cfg, massive, derived, signals, lockbox_auth=auth)
    with pytest.raises(LockboxViolationError):
        loader_no_audit.load_day_slice(dt.date(2025, 1, 2))


def test_runner_records_audit_before_2025_and_blocks_repeat_family(
    synthetic_lake: tuple[Path, EngineConfig],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, cfg = synthetic_lake
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    stub = FixedSideStub(strategy_id="lb_strat", family_id="lb_family")
    with pytest.raises(LockboxViolationError):
        runner.run_single(stub, dt.date(2025, 1, 2), dt.date(2025, 1, 2))

    monkeypatch.setenv(LOCKBOX_ENV_VAR, LOCKBOX_ENV_ACK)
    auth = LockboxAuthorization.authorize("one-shot final eval", authorized_by="qa")
    report = runner.run_single(stub, dt.date(2025, 1, 2), dt.date(2025, 1, 2), lockbox_auth=auth)
    assert report.is_lockbox_2025 is True
    audits = ledger.list_lockbox_audits(family_id="lb_family")
    assert len(audits) == 1
    assert audits[0].run_id == report.run_id
    assert audits[0].reason == "one-shot final eval"

    # Second run on same family_id is blocked under single-use lockbox policy.
    auth2 = LockboxAuthorization.authorize("accidental rerun", authorized_by="qa")
    with pytest.raises(LockboxViolationError):
        runner.run_single(stub, dt.date(2025, 1, 2), dt.date(2025, 1, 2), lockbox_auth=auth2)

    # Explicit allow_reuse permits audited rerun.
    auth3 = LockboxAuthorization.authorize(
        "explicit audited rerun", authorized_by="qa", allow_reuse=True
    )
    report3 = runner.run_single(stub, dt.date(2025, 1, 2), dt.date(2025, 1, 2), lockbox_auth=auth3)
    assert report3.is_lockbox_2025 is True
    assert len(ledger.list_lockbox_audits(family_id="lb_family")) == 2


def test_run_cv_checks_and_records_all_families_for_lockbox(
    synthetic_lake: tuple[Path, EngineConfig],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, cfg = synthetic_lake
    massive = create_storage_backend(cfg.storage.resolved_massive_uri())
    derived = create_storage_backend(cfg.storage.resolved_derived_uri())
    signals = create_storage_backend(cfg.storage.resolved_signals_uri())
    experiments = create_storage_backend(cfg.storage.resolved_experiments_uri())
    loader = MarketDataLoader(cfg, massive, derived, signals)
    ledger = ExperimentLedger(experiments, cfg.parquet)
    runner = BacktestRunner(cfg, loader, ledger=ledger)

    fam_a = FixedSideStub(strategy_id="strat_a", family_id="fam_a")
    fam_b = FixedSideStub(strategy_id="strat_b", family_id="fam_b")

    monkeypatch.setenv(LOCKBOX_ENV_VAR, LOCKBOX_ENV_ACK)
    auth = LockboxAuthorization.authorize("consume fam_b first", authorized_by="qa")
    runner.run_single(fam_b, dt.date(2025, 1, 2), dt.date(2025, 1, 2), lockbox_auth=auth)
    assert len(ledger.list_lockbox_audits(family_id="fam_b")) == 1
    assert len(ledger.list_lockbox_audits(family_id="fam_a")) == 0

    # Mixed-family CV must reject when secondary family's lockbox is already consumed
    # WITHOUT recording a partial audit entry for fam_a.
    auth2 = LockboxAuthorization.authorize("mixed family blocked", authorized_by="qa")
    with pytest.raises(LockboxViolationError, match="fam_b"):
        runner.run_cv(
            [fam_a, fam_b],
            dt.date(2025, 1, 2),
            dt.date(2025, 1, 2),
            force_walk_forward=True,
            lockbox_auth=auth2,
            record_ledger=False,
        )
    assert len(ledger.list_lockbox_audits(family_id="fam_a")) == 0

    # Fresh families both get recorded in the lockbox audit trail.
    fam_c = FixedSideStub(strategy_id="strat_c", family_id="fam_c")
    fam_d = FixedSideStub(strategy_id="strat_d", family_id="fam_d")
    auth3 = LockboxAuthorization.authorize("fresh mixed family", authorized_by="qa")
    with pytest.raises(ValueError, match="zero splits"):
        runner.run_cv(
            [fam_c, fam_d],
            dt.date(2025, 1, 2),
            dt.date(2025, 1, 2),
            force_walk_forward=True,
            lockbox_auth=auth3,
            record_ledger=False,
        )
    assert len(ledger.list_lockbox_audits(family_id="fam_c")) == 1
    assert len(ledger.list_lockbox_audits(family_id="fam_d")) == 1
    # Sentinel files under _ledger/lockbox_2025/families/ must not appear in list_lockbox_audits.
    assert {a.family_id for a in ledger.list_lockbox_audits()} == {"fam_b", "fam_c", "fam_d"}
    assert len(ledger.storage.list_files("_ledger/lockbox_2025/families/")) == 3
