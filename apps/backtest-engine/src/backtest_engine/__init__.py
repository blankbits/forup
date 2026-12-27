"""forup Backtesting & Statistical Validation Engine (strategy-agnostic)."""

from backtest_engine.benchmarks import EvaluatedTrade
from backtest_engine.config import EngineConfig, load_config
from backtest_engine.cv import (
    CPCVPlan,
    build_cpcv_splits,
    build_walk_forward_splits,
    reconstruct_cpcv_paths,
    select_cpcv_params,
)
from backtest_engine.data import DayBenchmark, DayQuotes, DaySlice, MarketDataLoader
from backtest_engine.execution import (
    ExecutionHooks,
    ExecutionModel,
    NBBOQuoteExecutionModel,
    SkippedIntent,
    TradeFill,
)
from backtest_engine.ledger import ExperimentLedger, LedgerEntry, LockboxAuditEntry
from backtest_engine.lockbox import (
    DEFAULT_RESEARCH_END_DATE,
    LOCKBOX_START_DATE,
    LockboxAuthorization,
    LockboxViolationError,
)
from backtest_engine.runner import BacktestReport, BacktestRunner, CVRunReport
from backtest_engine.strategy import (
    EodExit,
    FixedHorizonExit,
    FoldContext,
    OrderIntent,
    Strategy,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "DEFAULT_RESEARCH_END_DATE",
    "LOCKBOX_START_DATE",
    "BacktestReport",
    "BacktestRunner",
    "CPCVPlan",
    "CVRunReport",
    "DayBenchmark",
    "DayQuotes",
    "DaySlice",
    "EngineConfig",
    "EodExit",
    "EvaluatedTrade",
    "ExecutionHooks",
    "ExecutionModel",
    "ExperimentLedger",
    "FixedHorizonExit",
    "FoldContext",
    "LedgerEntry",
    "LockboxAuditEntry",
    "LockboxAuthorization",
    "LockboxViolationError",
    "MarketDataLoader",
    "NBBOQuoteExecutionModel",
    "OrderIntent",
    "SkippedIntent",
    "Strategy",
    "TradeFill",
    "build_cpcv_splits",
    "build_walk_forward_splits",
    "load_config",
    "reconstruct_cpcv_paths",
    "select_cpcv_params",
]
