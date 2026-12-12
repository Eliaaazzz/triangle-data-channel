"""The command and robot status payloads: the contract between the Robot and the User.

Both sides import this module, so the field names and the validation rules exist once.

Assumption: a motion command carries an ``epoch`` field next to ``command``, and may carry a
``speed``. ``{"command": "stop"}`` travels exactly as the brief shows it.

Assumption: the brief does not say how long ``forward`` drives. Here a motion command is a
lease: the motors run for ``command_ttl`` seconds (3 by default), and the operator's client
resends the command every ``command_ttl / 3`` while the operator wants motion. When the
resends stop, the Robot stops by itself. ``robot/safety.py`` enforces the lease. A resend
carries ``"renewal": true``: it extends the motion it renews and starts none.

Reference: docs/DESIGN.md sections 6.5 and 7.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from common.errors import MeshError
from common.protocol import _shown

# ------------------------------------------------------------------------------- commands

FORWARD = "forward"
BACKWARD = "backward"
LEFT = "left"
RIGHT = "right"
STOP = "stop"

MOTION_COMMANDS: tuple[str, ...] = (FORWARD, BACKWARD, LEFT, RIGHT)
ALL_COMMANDS: tuple[str, ...] = (*MOTION_COMMANDS, STOP)

# Reasons carried by a ``command_rejected`` event.
REJECT_INVALID_COMMAND = "invalid_command"
REJECT_INVALID_SPEED = "invalid_speed"
REJECT_NOT_ARMED = "not_armed"
REJECT_MISSING_EPOCH = "missing_epoch"
REJECT_STALE_EPOCH = "stale_epoch"
REJECT_DRIVER_ERROR = "driver_error"
REJECT_NOT_RUNNING = "not_running"


# Reasons carried by a ``safety_stop`` event.
STOP_LEASE_EXPIRED = "lease_expired"
STOP_USER_LOST = "user_lost"
STOP_SESSION_CLOSED = "session_closed"
STOP_CONTROL_LOST = "control_lost"
STOP_DRIVER_ERROR = "driver_error"
STOP_SHUTDOWN = "shutdown"


class CommandError(MeshError):
    """A command payload failed validation. ``reason`` is one of the ``REJECT_*`` codes."""

    def __init__(self, reason: str, detail: str) -> None:
        """Keep ``reason`` and ``detail``. The exception reads ``reason: detail``."""
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True)
class Command:
    """A validated command. ``speed``, ``epoch`` and ``renewal`` are optional on the wire.

    ``renewal`` marks a resend of a motion command. The Robot accepts one only while it runs
    that motion. The first command of a motion may be lost, and a resend that arrives once
    the link returns must not start the motion late.
    """

    name: str
    speed: float | None = None
    epoch: int | None = None
    renewal: bool = False

    @property
    def is_motion(self) -> bool:
        """True for forward, backward, left and right: the commands that drive the wheels."""
        return self.name in MOTION_COMMANDS

    def to_payload(self) -> dict[str, Any]:
        """Wire payload. ``stop`` serializes to exactly ``{"command": "stop"}``."""
        payload: dict[str, Any] = {"command": self.name}
        if self.speed is not None:
            payload["speed"] = self.speed
        if self.epoch is not None:
            payload["epoch"] = self.epoch
        if self.renewal:
            payload["renewal"] = True
        return payload


def parse_command(payload: Mapping[str, Any]) -> Command:
    """Validate a command payload. Raise ``CommandError`` with a rejection reason.

    A detail quotes only the start of a value. The Robot publishes it in its status, and a
    frame larger than the transport's limit would never be sent.
    """
    # The name must be one of the five commands.
    name = payload.get("command")
    if not isinstance(name, str) or name not in ALL_COMMANDS:
        raise CommandError(
            REJECT_INVALID_COMMAND,
            f"unknown command {_shown(name)}; expected one of {ALL_COMMANDS}",
        )
    if name == STOP:
        # No field of a stop's payload is read, so none of them can turn a stop into a
        # rejected command (docs/DESIGN.md section 7.1). Only a failing driver rejects one.
        return Command(STOP)
    # ``speed`` is optional. When present it must be a number in (0, 1]. A bool, NaN, an infinity
    # and an integer too large for a float all fail.
    speed = payload.get("speed")
    if speed is not None:
        if isinstance(speed, bool) or not isinstance(speed, (int, float)):
            raise CommandError(REJECT_INVALID_SPEED, f"speed must be a number, got {_shown(speed)}")
        try:
            speed = float(speed)
        except OverflowError:  # an integer too large for a float
            speed = math.inf
        if not 0.0 < speed <= 1.0:
            raise CommandError(REJECT_INVALID_SPEED, "speed must be in (0, 1]")
    # An ``epoch`` must be a non negative integer when present. ``MotionGuard`` on the Robot checks
    # that a motion command carries one and that it is current.
    epoch = payload.get("epoch")
    if epoch is not None and (isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0):
        raise CommandError(
            REJECT_STALE_EPOCH, f"epoch must be a non negative integer, got {_shown(epoch)}"
        )
    # ``renewal`` defaults to false and must be true or false when present.
    renewal = payload.get("renewal", False)
    if not isinstance(renewal, bool):
        raise CommandError(
            REJECT_INVALID_COMMAND, f"renewal must be true or false, got {_shown(renewal)}"
        )
    return Command(name=name, speed=speed, epoch=epoch, renewal=renewal)


# ------------------------------------------------------------------------- status payloads

STATE_ONLINE = "online"
STATE_OFFLINE = "offline"
STATE_IDLE = "idle"
STATE_MOVING = "moving"

EVENT_COMMAND_EXECUTED = "command_executed"
EVENT_COMMAND_REJECTED = "command_rejected"
EVENT_SAFETY_STOP = "safety_stop"

# Carried in the ``fault`` field of a robot status while the motor driver has not confirmed
# a stop. The robot then reports ``moving``, because nobody knows that it stands still.
FAULT_STOP_FAILED = "stop_failed"

ENTITY_ROBOT = "robot"


def robot_status_fields(
    *,
    moving: bool,
    armed: bool,
    epoch: int,
    command: str,
    left: float,
    right: float,
    fault: str | None = None,
) -> dict[str, Any]:
    """Fields the Robot adds to every status message it publishes."""
    # ``state`` is ``moving`` or ``idle``, from the ``moving`` flag. ``motors`` nests the two wheel
    # values.
    fields: dict[str, Any] = {
        "state": STATE_MOVING if moving else STATE_IDLE,
        "armed": armed,
        "epoch": epoch,
        "command": command,
        "motors": {"left": left, "right": right},
    }
    # The Robot passes a ``fault`` only while a stop is pending. Otherwise the field is left out.
    if fault is not None:
        fields["fault"] = fault
    return fields


@dataclass(frozen=True)
class RobotStatus:
    """The User's typed view of a Robot status payload."""

    state: str
    armed: bool
    epoch: int
    command: str | None = None
    left: float = 0.0
    right: float = 0.0
    event: str | None = None
    reason: str | None = None
    command_seq: int | None = None
    fault: str | None = None

    @property
    def moving(self) -> bool:
        """True if the Robot reports ``moving``, as it also does while a stop is pending."""
        return self.state == STATE_MOVING

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> RobotStatus | None:
        """Parse a status payload published by the Robot. Return None if it is not one."""
        # Only a status from the Robot is parsed. Any other entity's status gives None.
        if payload.get("entity") != ENTITY_ROBOT:
            return None
        # ``state``, ``armed`` and ``epoch`` are required, with their exact types. A bool does not
        # count as an epoch.
        state, armed, epoch = payload.get("state"), payload.get("armed"), payload.get("epoch")
        if not isinstance(state, str) or not isinstance(armed, bool):
            return None
        if isinstance(epoch, bool) or not isinstance(epoch, int):
            return None
        # Motor values that are missing or are not numbers read as 0.0.
        motors = payload.get("motors")
        left = right = 0.0
        if isinstance(motors, Mapping):
            left, right = _number(motors.get("left")), _number(motors.get("right"))
        # Optional fields keep a value of the right type and become None otherwise.
        command, event, reason = payload.get("command"), payload.get("event"), payload.get("reason")
        command_seq, fault = payload.get("command_seq"), payload.get("fault")
        return cls(
            state=state,
            armed=armed,
            epoch=epoch,
            command=command if isinstance(command, str) else None,
            left=left,
            right=right,
            event=event if isinstance(event, str) else None,
            reason=reason if isinstance(reason, str) else None,
            command_seq=command_seq
            if isinstance(command_seq, int) and not isinstance(command_seq, bool)
            else None,
            fault=fault if isinstance(fault, str) else None,
        )


def _number(value: object) -> float:
    """``value`` as a float, or 0.0 if the peer sent no number a float can hold."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    try:
        return float(value)
    except OverflowError:  # an integer with hundreds of digits
        return 0.0
