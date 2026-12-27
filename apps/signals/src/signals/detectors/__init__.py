"""Built-in signal and feature detectors registered with `DEFAULT_REGISTRY`."""

from __future__ import annotations

from signals.detectors.level_touches import LevelTouchesDetector
from signals.detectors.level_touches_nbbo import LevelTouchesNbboDetector
from signals.registry import DEFAULT_REGISTRY, DetectorRegistry


def register_builtin_detectors(registry: DetectorRegistry = DEFAULT_REGISTRY) -> DetectorRegistry:
    """Register all built-in signal/feature detectors onto `registry`."""
    for detector in (
        LevelTouchesDetector(),
        LevelTouchesNbboDetector(),
    ):
        registry.register(detector)
    return registry


register_builtin_detectors(DEFAULT_REGISTRY)

__all__ = [
    "LevelTouchesDetector",
    "LevelTouchesNbboDetector",
    "register_builtin_detectors",
]
