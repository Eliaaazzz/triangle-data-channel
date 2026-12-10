"""Scalar sensor used by the Robot.

Assumption: ``state`` in the sensor payload of the brief is one scalar reading. The simulator
reports the constant 25.5 of the brief by default and can add noise.
"""

from __future__ import annotations

import random
from typing import Protocol

DEFAULT_VALUE = 25.5
DEFAULT_NOISE = 0.0
NOISE_PRECISION = 2


class Sensor(Protocol):
    def read(self) -> float:
        """The current reading. May raise when the sensor fails."""


class SimulatedSensor:
    def __init__(
        self, value: float = DEFAULT_VALUE, noise: float = DEFAULT_NOISE, seed: int | None = None
    ) -> None:
        self._value = value
        self._noise = noise
        self._rng = random.Random(seed)

    def read(self) -> float:
        if self._noise == 0:
            return self._value
        return round(self._value + self._rng.uniform(-self._noise, self._noise), NOISE_PRECISION)
