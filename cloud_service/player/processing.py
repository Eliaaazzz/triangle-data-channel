"""Sensor classification: the Player's business logic, kept free of I/O.

Example: ``{"state": 25.5}`` becomes ``{"state": 25.5, "status": "normal"}``.
Everything in this module is a pure function, so the rules are tested without a mesh.

Assumption: "processes" in the brief means classifying the reading against two thresholds
into ``normal``, ``warning`` or ``critical``. The brief only shows the ``normal`` case.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from common.errors import ConfigError

STATE_FIELD = "state"
STATUS_FIELD = "status"

STATUS_NORMAL = "normal"
STATUS_WARNING = "warning"
STATUS_CRITICAL = "critical"
# The reading is missing or is no finite number. The sample is still answered, so the User
# sees that the pipeline is alive and the sensor is the part that is broken.
STATUS_INVALID = "invalid"

DEFAULT_WARNING_THRESHOLD = 30.0
DEFAULT_CRITICAL_THRESHOLD = 40.0


@dataclass(frozen=True)
class Thresholds:
    """Readings at or above ``warning`` are warnings, at or above ``critical`` critical."""

    warning: float = DEFAULT_WARNING_THRESHOLD
    critical: float = DEFAULT_CRITICAL_THRESHOLD

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` for thresholds that cannot classify a reading.

        Both must be finite, and ``warning`` must lie below ``critical``.
        """
        if not (math.isfinite(self.warning) and math.isfinite(self.critical)):
            raise ConfigError("thresholds must be finite numbers")
        if self.warning >= self.critical:
            raise ConfigError(
                f"the warning threshold ({self.warning}) must be below "
                f"the critical threshold ({self.critical})"
            )


def classify(state: object, thresholds: Thresholds) -> str:
    """Map one sensor reading to a status word."""
    # bool is a subclass of int in Python. A boolean reading is a sensor bug, never a number.
    if isinstance(state, bool) or not isinstance(state, (int, float)):
        return STATUS_INVALID
    # Only a float can be NaN or infinite. An integer too large for a float would make
    # math.isfinite raise, and it compares correctly with the thresholds as it is.
    if isinstance(state, float) and not math.isfinite(state):
        return STATUS_INVALID
    if state >= thresholds.critical:
        return STATUS_CRITICAL
    if state >= thresholds.warning:
        return STATUS_WARNING
    return STATUS_NORMAL


def process(payload: Mapping[str, Any], thresholds: Thresholds) -> dict[str, Any]:
    """Return the processed payload: the sensor payload plus its ``status``."""
    return {**payload, STATUS_FIELD: classify(payload.get(STATE_FIELD), thresholds)}
