"""Causal 1-second candidate trading opportunity pipeline for `forup`."""

from candidate_pipeline.bars import build_trades_1s_for_date
from candidate_pipeline.baselines import (
    build_session_levels_for_date,
    build_tod_volume_profiles_for_date,
)
from candidate_pipeline.benchmarks import EW_BENCHMARK_STAGE, build_ew_benchmark_1s_for_date
from candidate_pipeline.candidates import detect_level_touches_for_date
from candidate_pipeline.config import PipelineConfig, load_config
from candidate_pipeline.features import enrich_level_touches_nbbo_for_date
from candidate_pipeline.pipeline import CandidatePipeline, StageRunSummary
from candidate_pipeline.validate import PipelineValidationReport, validate_derived_dates

__all__ = [
    "CandidatePipeline",
    "EW_BENCHMARK_STAGE",
    "PipelineConfig",
    "PipelineValidationReport",
    "StageRunSummary",
    "build_ew_benchmark_1s_for_date",
    "build_session_levels_for_date",
    "build_tod_volume_profiles_for_date",
    "build_trades_1s_for_date",
    "detect_level_touches_for_date",
    "enrich_level_touches_nbbo_for_date",
    "load_config",
    "validate_derived_dates",
]
