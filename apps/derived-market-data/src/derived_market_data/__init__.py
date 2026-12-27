"""Strategy-agnostic foundational derived market data pipeline for `forup`."""

from derived_market_data.bars import TRADES_1S_STAGE, build_trades_1s_for_date
from derived_market_data.baselines import (
    SESSION_LEVELS_STAGE,
    build_session_levels_for_date,
    compute_tod_baselines_for_points,
    discover_prior_baseline_inputs,
)
from derived_market_data.benchmarks import EW_BENCHMARK_STAGE, build_ew_benchmark_1s_for_date
from derived_market_data.config import DerivedMarketDataConfig, load_config
from derived_market_data.pipeline import DerivedMarketDataPipeline, StageRunSummary
from derived_market_data.validate import ValidationIssue, ValidationReport, validate_derived_dates

__all__ = [
    "DerivedMarketDataConfig",
    "DerivedMarketDataPipeline",
    "EW_BENCHMARK_STAGE",
    "SESSION_LEVELS_STAGE",
    "StageRunSummary",
    "TRADES_1S_STAGE",
    "ValidationIssue",
    "ValidationReport",
    "build_ew_benchmark_1s_for_date",
    "build_session_levels_for_date",
    "build_trades_1s_for_date",
    "compute_tod_baselines_for_points",
    "discover_prior_baseline_inputs",
    "load_config",
    "validate_derived_dates",
]
