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
    """The interface the Robot reads its sensor through."""

    def read(self) -> float:
        """The current reading. May raise when the sensor fails."""


class SimulatedSensor:
    """A sensor without hardware: a fixed reading, with optional random noise."""

    def __init__(
        self, value: float = DEFAULT_VALUE, noise: float = DEFAULT_NOISE, seed: int | None = None
    ) -> None:
        """Report ``value``, moved by a random amount of at most ``noise``.

        A ``seed`` makes the noise repeatable.
        """
        self._value = value
        self._noise = noise
        self._rng = random.Random(seed)

    def read(self) -> float:
        """The fixed value.

        With noise, the value plus a random offset of at most ``noise`` either way, rounded to two
        decimals.
        """
        if self._noise == 0:
            return self._value
        return round(self._value + self._rng.uniform(-self._noise, self._noise), NOISE_PRECISION)
