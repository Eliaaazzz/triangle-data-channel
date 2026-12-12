"""JetBot style motor interface and a hardware free driver.

``RobotDriver`` mirrors the motion API of the JetBot ``Robot`` class: ``forward``,
``backward``, ``left``, ``right``, ``stop`` and ``set_motors``, with speeds in [-1, 1].
``FakeJetBot`` implements it without hardware and logs every call, which is how the demo
shows that a command reached the motors. A real JetBot plugs in by passing its ``Robot``
object where the fake one is passed today.
"""

from __future__ import annotations

import atexit
import logging
import math
from typing import Protocol, runtime_checkable

from common import teleop

FULL_SPEED = 1.0
HISTORY_LIMIT = 256
_LOG = logging.getLogger("jetbot")
_WHEELS = {
    teleop.FORWARD: (1, 1),
    teleop.BACKWARD: (-1, -1),
    teleop.LEFT: (-1, 1),
    teleop.RIGHT: (1, -1),
}


def motor_values(command: str, speed: float) -> tuple[float, float]:
    """Left and right motor values a motion command sets at ``speed``."""
    left, right = _WHEELS[command]
    return left * speed, right * speed


class Motor:
    """One motor with a ``value`` in [-1, 1], like the JetBot ``Motor`` traitlet."""

    def __init__(self, value: float = 0.0) -> None:
        """Start at ``value``, clamped like every later value."""
        self.value = value

    @property
    def value(self) -> float:
        """The current setting, a finite number in [-1, 1]."""
        return self._value

    @value.setter
    def value(self, speed: float) -> None:
        """Store ``speed`` as a float clamped to [-1, 1]. NaN becomes 0."""
        value = float(speed)
        # NaN must never reach a motor. Out of range values are clamped like on the JetBot.
        self._value = 0.0 if math.isnan(value) else min(max(value, -FULL_SPEED), FULL_SPEED)


@runtime_checkable
class RobotDriver(Protocol):
    """The part of the JetBot ``Robot`` API this project calls. Calls must return promptly."""

    def set_motors(self, left_speed: float, right_speed: float) -> None:
        """Set each motor to its own speed in [-1, 1]."""

    def forward(self, speed: float = FULL_SPEED) -> None:
        """Turn both wheels forward at ``speed``."""

    def backward(self, speed: float = FULL_SPEED) -> None:
        """Turn both wheels backward at ``speed``."""

    def left(self, speed: float = FULL_SPEED) -> None:
        """Turn on the spot to the left: the left wheel backward, the right one forward."""

    def right(self, speed: float = FULL_SPEED) -> None:
        """Turn on the spot to the right: the left wheel forward, the right one backward."""

    def stop(self) -> None:
        """Stop both motors."""


class FakeJetBot:
    """A ``RobotDriver`` without hardware. It logs every call and keeps a short history."""

    def __init__(self) -> None:
        """Create two motors at rest and an empty history. An exit hook zeroes the motors."""
        self.left_motor = Motor()
        self.right_motor = Motor()
        self.history: list[tuple[str, float, float]] = []
        self._closed = False
        # A motor driver releases its motors when the process exits, whatever happens.
        atexit.register(self._release)

    def _apply(self, name: str, args: str, left: float, right: float) -> None:
        """Set both motors, then record and log the values they took after clamping.

        ``history`` keeps the last ``HISTORY_LIMIT`` calls. A closed driver raises ``RuntimeError``
        for every call but ``stop``.
        """
        if self._closed and name != teleop.STOP:
            raise RuntimeError("motor driver is closed")
        self.left_motor.value = left
        self.right_motor.value = right
        left, right = self.left_motor.value, self.right_motor.value
        self.history.append((name, left, right))
        del self.history[:-HISTORY_LIMIT]
        _LOG.info("%s(%s) -> motors left=%+.2f right=%+.2f", name, args, left, right)

    def set_motors(self, left_speed: float, right_speed: float) -> None:
        """Set each motor to its own speed. Values outside [-1, 1] are clamped."""
        args = f"left_speed={left_speed:.2f}, right_speed={right_speed:.2f}"
        self._apply("set_motors", args, left_speed, right_speed)

    def _move(self, name: str, speed: float) -> None:
        """Apply the motor values of the named motion at ``speed``."""
        self._apply(name, f"speed={speed:.2f}", *motor_values(name, speed))

    def forward(self, speed: float = FULL_SPEED) -> None:
        """Turn both wheels forward at ``speed``."""
        self._move(teleop.FORWARD, speed)

    def backward(self, speed: float = FULL_SPEED) -> None:
        """Turn both wheels backward at ``speed``."""
        self._move(teleop.BACKWARD, speed)

    def left(self, speed: float = FULL_SPEED) -> None:
        """Turn on the spot to the left: the left wheel backward, the right one forward."""
        self._move(teleop.LEFT, speed)

    def right(self, speed: float = FULL_SPEED) -> None:
        """Turn on the spot to the right: the left wheel forward, the right one backward."""
        self._move(teleop.RIGHT, speed)

    def stop(self) -> None:
        """Set both motors to zero. A closed driver accepts this call too."""
        self._apply(teleop.STOP, "", 0.0, 0.0)

    def _release(self) -> None:
        """Zero the motors without logging: at interpreter exit the log streams are gone."""
        self.left_motor.value = 0.0
        self.right_motor.value = 0.0

    def close(self) -> None:
        """Stop the motors and drop the exit hook.

        Idempotent. Afterwards every call but ``stop`` raises ``RuntimeError``.
        """
        if not self._closed:
            self.stop()
            atexit.unregister(self._release)
            self._closed = True
