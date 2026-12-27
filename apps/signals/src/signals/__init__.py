"""Modular, versioned trading signal and candidate detectors for `forup`."""

from signals.config import SignalsConfig, load_config
from signals.detectors import register_builtin_detectors as _register_builtins  # noqa: F401
from signals.registry import DEFAULT_REGISTRY, DetectorRegistry, SignalDetector
from signals.runner import SignalsRunner
from signals.validate import validate_signals_dates

__all__ = [
    "DEFAULT_REGISTRY",
    "DetectorRegistry",
    "SignalDetector",
    "SignalsConfig",
    "SignalsRunner",
    "load_config",
    "validate_signals_dates",
]
