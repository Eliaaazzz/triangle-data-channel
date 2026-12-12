"""Motion leases, fencing epochs and the independent motor watchdog.

``MotionGuard`` is the only code that touches the motor driver. Three rules live here:

- Lease: a motion command keeps the motors running for ``lease_ttl`` seconds. The operator
  renews it by repeating the command. When renewals stop, the motors stop.
- Fencing epoch: every safety stop increments the epoch, and a motion command must carry the
  current one. A command that was in flight when the robot stopped can never restart it.
- Watchdog: lease expiry is enforced by a thread, so it still works when the event loop of
  the robot process is blocked.

A stop that the driver did not confirm is never reported as a stop. While it is pending the
guard reports ``moving`` with a fault and the command and motor values of the last motion,
rejects motion, answers ``stop`` with a rejection and retries the driver on every watchdog
tick. ``close`` goes on retrying after the watchdog has ended, and returns False if the
driver never confirmed.

Assumption: driver calls return promptly. A driver call that blocks forever blocks the
guard, because the guard holds its lock while it talks to the motors. The lines logged under
the lock never wait on stderr: the Robot writes its log from a thread of its own
(``common.logging_utils``).

Reference: docs/DESIGN.md section 7.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from common import teleop
from common.errors import ConfigError
from common.teleop import Command
from robot.config import DEFAULT_TICK, positive
from robot.jetbot import FULL_SPEED, RobotDriver, motor_values

_LOG = logging.getLogger("robot.safety")
WATCHDOG_NAME = "robot-motion-watchdog"
# close() waits this long for the watchdog thread, which ends within one tick when healthy.
WATCHDOG_JOIN_TIMEOUT = 2.0
# close() repeats a stop the driver did not confirm for this long. It stays well below the
# time a service manager gives a process to end (Docker: 10 s by default).
CLOSE_STOP_TIMEOUT = 2.0


@dataclass(frozen=True)
class GuardState:
    """A consistent snapshot of the guard, taken under its lock."""

    armed: bool
    epoch: int
    # True while a lease runs, and also while a stop is pending: see ``stop_failed``.
    moving: bool
    command: str
    speed: float
    left: float
    right: float
    lease_remaining: float | None
    # The driver raised on the last stop. The motors may still be running.
    stop_failed: bool = False


@dataclass(frozen=True)
class SafetyStop:
    """One safety stop, as ``safety_stop`` returns it and ``on_safety_stop`` receives it.

    ``epoch`` is the new epoch, and ``was_moving`` says whether the wheels may have been turning.
    """

    reason: str
    epoch: int
    was_moving: bool


@dataclass(frozen=True)
class CommandResult:
    """An accepted command as ``execute`` carried it out.

    ``renewed`` is True when the wheels already ran this motion at this speed: only the lease
    restarted, and the driver was not called.
    """

    command: str
    speed: float
    epoch: int
    renewed: bool


class CommandRejected(teleop.CommandError):
    """The guard refused a validated command."""


class MotionGuard:
    """Thread safe gate between received commands and the motors. See the module docstring."""

    def __init__(
        self,
        driver: RobotDriver,
        *,
        lease_ttl: float,
        default_speed: float,
        clock: Callable[[], float] = time.monotonic,
        tick: float = DEFAULT_TICK,
        on_safety_stop: Callable[[SafetyStop], None] | None = None,
    ) -> None:
        """Wrap ``driver`` in a guard that starts disarmed at epoch 0.

        ``start`` launches the watchdog thread. ``on_safety_stop`` runs after each safety stop,
        outside the lock, on the thread that caused it.
        """
        # The lease and the tick must be finite and above zero, and the default speed in (0, 1].
        # Anything else raises ``ConfigError``.
        self._ttl = positive("lease_ttl", lease_ttl)
        self._tick = positive("watchdog_tick", tick)
        if not 0 < default_speed <= FULL_SPEED:
            raise ConfigError("default_speed must be in (0, 1]")
        self._default_speed = default_speed
        self._driver = driver
        self._clock = clock
        self._callback = on_safety_stop
        # The event loop and the watchdog thread share this lock. ``_done`` marks the guard closed
        # and tells the watchdog to end.
        self._lock = threading.Lock()
        self._done = threading.Event()
        self._thread: threading.Thread | None = None
        # The guard starts disarmed at epoch 0, with no lease and no stop pending.
        self._armed = False
        self._epoch = 0
        self._pending_stop = False
        self._deadline: float | None = None
        # The last motion sent to the driver. It reads stop once the driver confirmed a stop.
        self._command = teleop.STOP
        self._speed = 0.0

    def start(self) -> None:
        """Start the watchdog thread. Idempotent."""
        with self._lock:
            if self._thread is None and not self._done.is_set():
                self._thread = threading.Thread(target=self._watch, name=WATCHDOG_NAME, daemon=True)
                self._thread.start()

    def _watch(self) -> None:
        """Watchdog thread body: run ``check`` once per tick until ``close`` sets ``_done``."""
        while not self._done.wait(self._tick):
            self.check()

    def close(self) -> bool:
        """Stop the motors and the watchdog thread. Idempotent.

        Return False if the driver never confirmed the stop: the motors may still be running,
        and the caller is the last one who can say so.
        """
        # Under the lock: tell the watchdog to end, disarm and stop. A later call does this again
        # only while a stop is still pending.
        with self._lock:
            if not self._done.is_set() or self._pending_stop:
                self._done.set()
                self._armed = False
                self._stop_locked()
            thread = self._thread
        # Wait up to ``WATCHDOG_JOIN_TIMEOUT`` for the watchdog thread, unless this call runs on it:
        # a thread cannot join itself. A thread still alive then is logged as an error.
        if thread is not None and thread is not threading.current_thread():
            thread.join(WATCHDOG_JOIN_TIMEOUT)
            if thread.is_alive():
                _LOG.error(
                    "the watchdog thread did not end within %g s: "
                    "a driver call or a callback is blocking",
                    WATCHDOG_JOIN_TIMEOUT,
                )
        # From here on this call retries a pending stop itself, for up to ``CLOSE_STOP_TIMEOUT``.
        return self._insist_on_stop()

    def _insist_on_stop(self) -> bool:
        """Repeat a pending stop on every tick, as the watchdog did while it ran."""
        give_up = time.monotonic() + CLOSE_STOP_TIMEOUT
        while True:
            with self._lock:
                if not self._pending_stop or self._stop_locked():
                    return True
            if time.monotonic() >= give_up:
                _LOG.critical(
                    "the driver did not confirm the stop within %g s of the shutdown: "
                    "the motors may still be running",
                    CLOSE_STOP_TIMEOUT,
                )
                return False
            time.sleep(self._tick)

    def arm(self, lease_ttl: float | None = None) -> None:
        """Accept motion commands from now on, with ``lease_ttl`` as the lease length."""
        with self._lock:
            if self._done.is_set():
                raise RuntimeError("motion guard is closed")
            if lease_ttl is not None:
                self._ttl = positive("lease_ttl", lease_ttl)
            self._armed = True

    def disarm(self, reason: str) -> None:
        """Stop, fence the epoch, and refuse motion until ``arm`` is called again."""
        with self._lock:
            self._armed = False
            event = self._safety_stop_locked(reason)
        self._notify(event)

    def safety_stop(self, reason: str) -> SafetyStop:
        """Stop and fence the epoch. The guard stays armed for commands of the new epoch."""
        with self._lock:
            event = self._safety_stop_locked(reason)
        self._notify(event)
        return event

    def _stop_locked(self) -> bool:
        """Ask the driver to stop. Return False if it failed: the stop then stays pending.

        The lease ends at once. The command and speed of the last motion stay until the
        driver confirms the stop, because until then the wheels may still run them.
        """
        # The lease ends whether or not the driver stops.
        self._deadline = None
        # A driver that raises leaves the stop pending: the wheels may still turn.
        try:
            self._driver.stop()
        except Exception:
            if not self._pending_stop:
                # The watchdog retries on every tick. One traceback is enough.
                _LOG.critical("driver stop failed, retrying on every watchdog tick", exc_info=True)
            self._pending_stop = True
            return False
        # Confirmed: clear the fault and forget the last motion.
        if self._pending_stop:
            _LOG.warning("driver stop succeeded after earlier failures")
        self._pending_stop = False
        self._command = teleop.STOP
        self._speed = 0.0
        return True

    def _safety_stop_locked(self, reason: str) -> SafetyStop:
        """Ask the driver to stop, raise the epoch, log the stop and return it.

        Call it with the lock held, and pass the result to ``_notify`` once the lock is released.
        """
        # The wheels may turn from the moment a motion reaches the driver, lease or not, until
        # the driver confirms a stop.
        moving = self._command != teleop.STOP or self._pending_stop
        # Stop, then raise the epoch. It rises even when the driver fails, so a command that names
        # the old epoch is refused from now on.
        self._stop_locked()
        self._epoch += 1
        # Stopping a moving robot deserves attention. Fencing an idle one is routine.
        _LOG.log(
            logging.WARNING if moving else logging.INFO,
            "safety stop reason=%s epoch=%d was_moving=%s",
            reason,
            self._epoch,
            moving,
        )
        return SafetyStop(reason, self._epoch, moving)

    def _notify(self, event: SafetyStop) -> None:
        """Hand a safety stop to the ``on_safety_stop`` callback.

        Callers release the lock first. An error in the callback is logged and goes no further.
        """
        if self._callback is not None:
            try:
                self._callback(event)
            except Exception:
                _LOG.exception("safety stop callback failed")

    def _expired(self) -> bool:
        """True when a lease runs and the clock has reached its deadline."""
        return self._deadline is not None and self._clock() >= self._deadline

    def check(self) -> None:
        """One watchdog tick: end an expired lease and retry a stop that is pending."""
        with self._lock:
            if not self._expired():
                if self._pending_stop:
                    self._stop_locked()
                return
            event = self._safety_stop_locked(teleop.STOP_LEASE_EXPIRED)
        self._notify(event)

    def _validate_motion(self, command: Command) -> None:
        """Raise ``CommandRejected`` unless this motion command may run now.

        The checks run in a fixed order, and the first that fails names the reason.
        """
        # Motion needs an armed guard, the current epoch and no pending stop.
        if not self._armed:
            raise CommandRejected(teleop.REJECT_NOT_ARMED, "motion guard is disarmed")
        if command.epoch is None:
            raise CommandRejected(teleop.REJECT_MISSING_EPOCH, "motion requires an epoch")
        if command.epoch != self._epoch:
            raise CommandRejected(teleop.REJECT_STALE_EPOCH, f"current epoch is {self._epoch}")
        if self._pending_stop:
            raise CommandRejected(teleop.REJECT_DRIVER_ERROR, "driver stop is pending")
        if command.renewal and not self._runs(command):
            # The first command of this motion never arrived, or its motion has ended. A late
            # resend would start it long after the operator asked for it.
            raise CommandRejected(
                teleop.REJECT_NOT_RUNNING, "a renewal extends a running motion and starts none"
            )

    def _speed_of(self, command: Command) -> float:
        """The speed that ``command`` asks for, or the default speed when it names none."""
        return self._default_speed if command.speed is None else command.speed

    def _runs(self, command: Command) -> bool:
        """True while the wheels run the motion that ``command`` names."""
        return self._command == command.name and self._speed == self._speed_of(command)

    def execute(self, command: Command) -> CommandResult:
        """Run one validated command on the motors, or raise ``CommandRejected``."""
        # A safety stop caused here is reported once the lock is released.
        event = None
        try:
            with self._lock:
                # A stop needs no arming, epoch or lease. Only a driver that fails to carry it out
                # rejects it.
                if command.name == teleop.STOP:
                    if not self._stop_locked():
                        # Never tell the operator that a failed stop succeeded.
                        raise CommandRejected(
                            teleop.REJECT_DRIVER_ERROR, "the motor driver did not confirm the stop"
                        )
                    result = CommandResult(teleop.STOP, 0.0, self._epoch, False)
                else:
                    # A late renewal can arrive between the deadline and the next watchdog tick.
                    # It stops the motors as the tick would, and the stop fences the epoch the
                    # command was sent under. A command that names the new epoch was not sent in
                    # answer to any status, so nothing that arrives here may move the motors.
                    if self._expired():
                        event = self._safety_stop_locked(teleop.STOP_LEASE_EXPIRED)
                        raise CommandRejected(
                            teleop.REJECT_STALE_EPOCH,
                            f"the lease had ended, epoch is {self._epoch}",
                        )
                    self._validate_motion(command)
                    # Drive the motors. A driver error here is a safety stop, because the wheels may
                    # have started.
                    try:
                        result = self._move_locked(command)
                    except Exception as exc:
                        event = self._safety_stop_locked(teleop.STOP_DRIVER_ERROR)
                        raise CommandRejected(teleop.REJECT_DRIVER_ERROR, str(exc)) from exc
                # Renewals arrive several times per lease. One line per new motion is enough.
                _LOG.log(
                    logging.DEBUG if result.renewed else logging.INFO,
                    "accepted %s speed=%.2f epoch=%d",
                    result.command,
                    result.speed,
                    result.epoch,
                )
                return result
        # Log every rejection, whichever check raised it.
        except CommandRejected as exc:
            _LOG.warning("rejected %s: %s", command.name, exc)
            raise
        # Report the safety stop this call caused, if any, now that the lock is released. Such a
        # call always ends in a rejection.
        finally:
            if event is not None:
                self._notify(event)

    def _move_locked(self, command: Command) -> CommandResult:
        """Drive the motors for ``command`` and restart the lease.

        Call it with the lock held. When the wheels already run this motion at this speed, only the
        lease restarts.
        """
        speed = self._speed_of(command)
        renewed = self._runs(command)
        deadline = self._clock() + self._ttl
        # Recorded before the call: a driver call that raises may have started the wheels.
        self._command, self._speed = command.name, speed
        if not renewed:
            self._drive(command.name, speed)
        self._deadline = deadline
        return CommandResult(command.name, speed, self._epoch, renewed)

    def _drive(self, name: str, speed: float) -> None:
        """Call the JetBot style method that matches the command."""
        driver = self._driver
        moves: dict[str, Callable[[float], None]] = {
            teleop.FORWARD: driver.forward,
            teleop.BACKWARD: driver.backward,
            teleop.LEFT: driver.left,
            teleop.RIGHT: driver.right,
        }
        moves[name](speed)

    def snapshot(self) -> GuardState:
        """The state the robot reports in its status messages."""
        with self._lock:
            remaining = None
            left = right = 0.0
            # Time left on the lease. None while no lease runs.
            if self._deadline is not None:
                remaining = max(0.0, self._deadline - self._clock())
            if self._command != teleop.STOP:
                # A lease runs, or a stop is pending: the wheels may run as last driven.
                left, right = motor_values(self._command, self._speed)
            # ``moving`` holds while a lease runs or a stop is pending: either way the wheels may
            # turn.
            return GuardState(
                armed=self._armed,
                epoch=self._epoch,
                moving=remaining is not None or self._pending_stop,
                command=self._command,
                speed=self._speed,
                left=left,
                right=right,
                lease_remaining=remaining,
                stop_failed=self._pending_stop,
            )
