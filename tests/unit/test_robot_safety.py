"""Motor fencing and lease behavior with controlled time."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from unittest.mock import Mock

import pytest

from common import teleop as t
from common.errors import ConfigError
from robot.jetbot import FakeJetBot
from robot.safety import WATCHDOG_NAME, CommandRejected, GuardState, MotionGuard, SafetyStop

TTL = 0.3
SPEED = 0.5
TICK = 0.005


class Rig:
    """A ``MotionGuard`` on a fake driver, with a clock that the test moves by hand and a list of
    the safety stops it reports.
    """

    def __init__(self) -> None:
        """Build the guard with a short lease, the manual clock and a recorder for safety stop
        events.
        """
        self.driver = FakeJetBot()
        self.now = 0.0
        self.events: list[SafetyStop] = []
        self.guard = MotionGuard(
            self.driver,
            clock=lambda: self.now,
            lease_ttl=TTL,
            default_speed=SPEED,
            on_safety_stop=self.events.append,
        )

    def move(self) -> None:
        """Arm the guard and start a forward motion in its current epoch."""
        self.guard.arm()
        self.guard.execute(t.Command(t.FORWARD, epoch=self.guard.snapshot().epoch))


@pytest.fixture
def rig() -> Iterator[Rig]:
    """A fresh ``Rig`` whose guard is closed after the test."""
    rig = Rig()
    try:
        yield rig
    finally:
        rig.guard.close()


def test_guard_starts_idle_and_disarmed(rig: Rig) -> None:
    """A new guard is disarmed and idle, at epoch 0, with no lease."""
    assert rig.guard.snapshot() == GuardState(False, 0, False, t.STOP, 0, 0, 0, None)


@pytest.mark.parametrize("armed", [False, True])
@pytest.mark.parametrize("epoch", [None, 40])
def test_stop_always_calls_driver_and_preserves_epoch(
    rig: Rig, armed: bool, epoch: int | None
) -> None:
    """A stop command always reaches the driver, whether the guard is armed or not and with or
    without an epoch, and leaves the epoch as it was.
    """
    if armed:
        rig.move()
    result = rig.guard.execute(t.Command(t.STOP, epoch=epoch))
    assert result.epoch == 0
    assert not result.renewed
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    assert rig.guard.snapshot() == GuardState(armed, 0, False, t.STOP, 0, 0, 0, None)


@pytest.mark.parametrize(
    ("armed", "epoch", "reason"),
    [
        (False, None, t.REJECT_NOT_ARMED),
        (True, None, t.REJECT_MISSING_EPOCH),
        (True, 5, t.REJECT_STALE_EPOCH),
    ],
)
def test_motion_requires_arming_and_current_epoch(
    rig: Rig, armed: bool, epoch: int | None, reason: str
) -> None:
    """A motion command is rejected unless the guard is armed and the command carries the current
    epoch, and the driver is never called.
    """
    if armed:
        rig.guard.arm()
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.FORWARD, epoch=epoch))
    assert error.value.reason == reason
    assert error.value.detail
    assert rig.driver.history == []


@pytest.mark.parametrize(
    ("name", "left", "right"),
    [
        (t.FORWARD, SPEED, SPEED),
        (t.BACKWARD, -SPEED, -SPEED),
        (t.LEFT, -SPEED, SPEED),
        (t.RIGHT, SPEED, -SPEED),
    ],
)
def test_motion_sets_wheels_and_lease(rig: Rig, name: str, left: float, right: float) -> None:
    """Each motion command sets the matching wheel speeds and starts a lease of ``TTL``."""
    rig.guard.arm()
    result = rig.guard.execute(t.Command(name, epoch=0))
    assert rig.driver.history == [(name, left, right)]
    assert rig.guard.snapshot() == GuardState(True, 0, True, name, SPEED, left, right, TTL)
    assert (result.command, result.speed, result.epoch, result.renewed) == (name, SPEED, 0, False)


def test_renewal_extends_deadline_without_driver_call(rig: Rig) -> None:
    """A repeated command renews the lease without calling the driver again."""
    rig.move()
    rig.now = TTL / 2
    result = rig.guard.execute(t.Command(t.FORWARD, SPEED, 0))
    assert result.renewed
    rig.now = TTL
    rig.guard.check()
    assert rig.guard.snapshot().lease_remaining == pytest.approx(TTL / 2)
    assert len(rig.driver.history) == 1


def test_a_renewal_extends_the_motion_it_names_and_starts_none(rig: Rig) -> None:
    """A renewal extends the motion it names and never starts one.

    A renewal with no matching motion running is rejected as not running.
    """
    rig.guard.arm()
    # The first command of this motion was lost. Its renewal comes once the link returns.
    late = t.Command(t.FORWARD, epoch=0, renewal=True)
    # A renewal with no motion running is rejected.
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(late)
    assert error.value.reason == t.REJECT_NOT_RUNNING
    assert rig.driver.history == []
    assert rig.guard.snapshot().epoch == 0  # nothing moved, so there is nothing to fence

    # Start the motion for real. A renewal that names it now extends the lease.
    rig.guard.execute(t.Command(t.FORWARD, epoch=0))
    assert rig.guard.execute(late).renewed  # a default speed is the speed it runs at
    assert rig.guard.execute(t.Command(t.FORWARD, SPEED, 0, renewal=True)).renewed
    # Renewals that name another motion or another speed are rejected.
    for other in (t.Command(t.LEFT, epoch=0, renewal=True), t.Command(t.FORWARD, 1.0, 0, True)):
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(other)
        assert error.value.reason == t.REJECT_NOT_RUNNING
    # The driver ran only the first command, and the motion goes on.
    assert rig.driver.history == [(t.FORWARD, SPEED, SPEED)]
    assert rig.guard.snapshot().command == t.FORWARD  # the motion it runs goes on


def test_changed_motion_or_speed_calls_driver(rig: Rig) -> None:
    """A command for another motion or another speed is a new motion, so the driver is called."""
    rig.move()
    for name, speed in [(t.LEFT, SPEED), (t.LEFT, 1.0)]:
        result = rig.guard.execute(t.Command(name, speed, 0))
        assert not result.renewed
        assert rig.driver.history[-1] == (name, -speed, speed)


def test_expiry_at_deadline_stops_once_and_increments_epoch(rig: Rig) -> None:
    """A lease that reaches its deadline ends in one safety stop that raises the epoch, however
    often the watchdog checks.
    """
    rig.move()
    rig.now = TTL
    rig.guard.check()
    rig.guard.check()
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    assert rig.events == [SafetyStop(t.STOP_LEASE_EXPIRED, 1, True)]
    assert rig.guard.snapshot().lease_remaining is None


def test_late_renewal_before_next_tick_is_fenced(rig: Rig) -> None:
    """A command that arrives after the deadline and before the next watchdog tick is rejected as
    stale, and the expiry is handled at once.
    """
    rig.move()
    rig.now = TTL
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.FORWARD, epoch=0))
    assert error.value.reason == t.REJECT_STALE_EPOCH
    assert rig.events == [SafetyStop(t.STOP_LEASE_EXPIRED, 1, True)]


def test_a_command_on_an_ended_lease_never_moves_the_motors(rig: Rig) -> None:
    """A command that arrives after the lease ended never moves the motors, even when it names the
    epoch that the expiry begins.
    """
    # The epoch that the expiry begins was in no status yet, so no command can rightly name it.
    rig.move()
    rig.now = TTL
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.BACKWARD, epoch=1))
    assert error.value.reason == t.REJECT_STALE_EPOCH
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    assert not rig.guard.snapshot().moving
    assert rig.events == [SafetyStop(t.STOP_LEASE_EXPIRED, 1, True)]


def test_disarm_stops_motion_and_arm_adopts_session_ttl(rig: Rig) -> None:
    """``disarm`` stops the motion and refuses motion commands until ``arm``, which also sets the
    lease length of the new session.
    """
    rig.move()
    rig.guard.disarm(t.STOP_SESSION_CLOSED)
    assert not rig.guard.snapshot().armed
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.FORWARD, epoch=1))
    assert error.value.reason == t.REJECT_NOT_ARMED
    rig.guard.arm(TTL * 2)
    rig.guard.execute(t.Command(t.FORWARD, epoch=1))
    assert rig.guard.snapshot().lease_remaining == TTL * 2


def test_a_guard_without_a_callback_stops_and_fences_all_the_same(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A guard with no safety stop callback still stops the motors and fences the epoch, and logs no
    error.
    """
    # Build a guard that has no safety stop callback.
    driver = FakeJetBot()
    guard = MotionGuard(driver, lease_ttl=TTL, default_speed=SPEED)
    try:
        # Arm it and start a forward motion.
        guard.arm()
        guard.execute(t.Command(t.FORWARD, epoch=0))
        # A safety stop stops the motors and starts epoch 1.
        assert guard.safety_stop(t.STOP_USER_LOST) == SafetyStop(t.STOP_USER_LOST, 1, True)
        assert driver.history[-1] == (t.STOP, 0, 0)
        # A command of the old epoch is rejected as stale.
        with pytest.raises(CommandRejected) as error:
            guard.execute(t.Command(t.FORWARD, epoch=0))  # the command of the old epoch
        assert error.value.reason == t.REJECT_STALE_EPOCH
    finally:
        guard.close()
        driver.close()
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []  # no failed callback


@pytest.mark.parametrize("speed", [0.0, -0.5, 1.5, float("nan")])
def test_a_default_speed_outside_the_motor_range_is_refused(speed: float) -> None:
    """A default speed of 0 or below, above 1, or not a number is refused with ``ConfigError``."""
    with pytest.raises(ConfigError, match=r"default_speed must be in \(0, 1\]"):
        MotionGuard(Mock(), lease_ttl=TTL, default_speed=speed)


def test_idle_safety_stops_each_advance_epoch(rig: Rig) -> None:
    """Each safety stop of an idle robot still calls the stop of the driver and raises the epoch by
    one.
    """
    for epoch in (1, 2):
        event = rig.guard.safety_stop(t.STOP_USER_LOST)
        assert event == SafetyStop(t.STOP_USER_LOST, epoch, False)
        assert rig.events[-1] == event
    assert rig.driver.history == [(t.STOP, 0, 0)] * 2


def test_motion_driver_error_fences_and_stops(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """A driver error while a motion starts rejects the command, stops the motors and raises the
    epoch.
    """
    rig.move()
    monkeypatch.setattr(rig.driver, "right", Mock(side_effect=RuntimeError("wheel fault")))
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.RIGHT, epoch=0))
    assert error.value.reason == t.REJECT_DRIVER_ERROR
    assert "wheel fault" in error.value.detail
    assert rig.events == [SafetyStop(t.STOP_DRIVER_ERROR, 1, True)]
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


def test_failed_stop_is_retried_until_success(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A stop that the driver fails is retried on every watchdog tick until it works.

    Motion is refused meanwhile, and the failure is logged as critical.
    """
    rig.move()
    # Make the driver fail its first two stops.
    stop = Mock(side_effect=[OSError("wheel fault"), OSError("wheel fault"), None])
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", stop)
        # The safety stop fails and stays pending, so a new motion is rejected as a driver error.
        rig.guard.safety_stop(t.STOP_USER_LOST)
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.FORWARD, epoch=1))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        # Each watchdog tick retries the stop until the driver takes it.
        for _ in range(3):
            rig.guard.check()
        assert stop.call_count == 3
    # The stop went through. The failure was logged as critical, and motion in the new epoch works
    # again.
    assert rig.guard.snapshot().epoch == 1
    assert any(record.levelno == logging.CRITICAL for record in caplog.records)
    rig.guard.execute(t.Command(t.FORWARD, epoch=1))


def test_a_stop_the_driver_refuses_is_never_reported_as_a_stop(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop command that the driver refuses is rejected.

    The guard goes on reporting the robot as moving, with a failed stop, until a retry gets through.
    """
    rig.move()
    # Make the driver refuse stops, then send a stop command.
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.STOP))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        # The guard still reports the robot as moving with a failed stop, also after a watchdog
        # tick.
        state = rig.guard.snapshot()
        assert state.moving  # the wheels may still be turning
        assert state.stop_failed
        rig.guard.check()
        assert rig.guard.snapshot().stop_failed
    rig.guard.check()  # the driver answers again and the watchdog's retry gets through
    # The retry stopped the robot and cleared the failure.
    state = rig.guard.snapshot()
    assert not state.moving
    assert not state.stop_failed
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    # A stop command works again.
    assert rig.guard.execute(t.Command(t.STOP)).command == t.STOP


def test_a_stuck_driver_logs_one_traceback_and_its_recovery(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """While the driver keeps failing its stop, the guard logs one critical line with a traceback,
    and one more line when a stop finally works.
    """
    rig.move()
    # Fail the stop, retry it on five ticks, then let the driver recover.
    with caplog.at_level(logging.INFO, logger="robot.safety"):
        with monkeypatch.context() as patch:
            patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
            rig.guard.safety_stop(t.STOP_USER_LOST)
            for _ in range(5):  # the watchdog retries on every tick
                rig.guard.check()
        rig.guard.check()
    # Only the first failure logged a critical line, with its traceback. The recovery was logged.
    critical = [record for record in caplog.records if record.levelno == logging.CRITICAL]
    assert len(critical) == 1
    assert critical[0].exc_info is not None
    assert "driver stop succeeded after earlier failures" in caplog.text


def test_a_pending_stop_reports_the_wheels_as_last_driven(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While a stop is pending the guard reports the motion that the wheels last ran, and reports
    idle once a stop is confirmed.
    """
    rig.move()
    # Make the driver refuse stops, then send a stop command.
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        with pytest.raises(CommandRejected):
            rig.guard.execute(t.Command(t.STOP))
        rig.guard.check()  # the watchdog's retry fails as well
        # The guard reports the robot as moving with a failed stop.
        state = rig.guard.snapshot()
        assert (state.moving, state.stop_failed) == (True, True)
        # Nothing confirmed a stop, so the status shows the motion the wheels may still run.
        assert (state.command, state.left, state.right) == (t.FORWARD, SPEED, SPEED)
    rig.guard.check()  # the driver answers again
    # Once a stop is confirmed the guard reports the robot as idle.
    assert rig.guard.snapshot() == GuardState(True, 0, False, t.STOP, 0, 0, 0, None)


def test_a_motion_the_driver_failed_counts_as_moving_until_a_stop_is_confirmed(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A motion that the driver failed counts as moving until a stop is confirmed, because the call
    may have started the wheels.
    """
    rig.guard.arm()
    # Make the driver fail both the motion and the stop.
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "forward", Mock(side_effect=OSError("bus fault")))
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        # The motion is rejected as a driver error.
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.FORWARD, epoch=0))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        # The call that raised may have started the wheels before it failed.
        state = rig.guard.snapshot()
        assert (state.moving, state.stop_failed) == (True, True)
        assert (state.command, state.left, state.right) == (t.FORWARD, SPEED, SPEED)
    # The failure fenced the epoch once and reported a safety stop.
    assert rig.events == [SafetyStop(t.STOP_DRIVER_ERROR, 1, True)]
    rig.guard.check()  # the driver answers again
    # After a confirmed stop the robot is idle in epoch 1.
    assert rig.guard.snapshot() == GuardState(True, 1, False, t.STOP, 0, 0, 0, None)


def test_a_safety_stop_while_a_stop_is_pending_stops_a_moving_robot(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A safety stop issued while an earlier stop is still pending counts as stopping a moving
    robot, and logs a warning.
    """
    rig.move()
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        rig.guard.safety_stop(t.STOP_USER_LOST)  # ends the lease, and the stop stays pending
        with caplog.at_level(logging.INFO, logger="robot.safety"):
            event = rig.guard.safety_stop(t.STOP_SHUTDOWN)
    assert event == SafetyStop(t.STOP_SHUTDOWN, 2, True)
    [line] = [r for r in caplog.records if "reason=shutdown" in r.getMessage()]
    assert line.levelno == logging.WARNING
    assert "was_moving=True" in line.getMessage()


class Faulty(FakeJetBot):
    """A driver whose ``stop`` fails a number of times before it works."""

    def __init__(self, failures: float) -> None:
        """Fail the first ``failures`` stops. The count may be infinite."""
        super().__init__()
        self.failures = failures
        self.attempts = 0

    def stop(self) -> None:
        """Count the call and fail while the failure count lasts. After that, stop the motors."""
        self.attempts += 1
        if self.attempts <= self.failures:
            raise OSError("bus fault")
        super().stop()


def moving_guard(driver: FakeJetBot) -> MotionGuard:
    """Build a guard with its watchdog running and a forward motion in progress on ``driver``."""
    guard = MotionGuard(driver, lease_ttl=5.0, default_speed=SPEED, tick=TICK)
    guard.start()
    guard.arm()
    guard.execute(t.Command(t.FORWARD, epoch=0))
    return guard


def test_a_stop_that_fails_at_shutdown_is_repeated_until_the_driver_confirms(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``close`` repeats a stop that failed until the driver confirms it, also after the watchdog
    has ended, and returns True.
    """
    driver = Faulty(failures=3)
    guard = moving_guard(driver)
    with caplog.at_level(logging.INFO, logger="robot.safety"):
        assert guard.close() is True
    assert driver.attempts == 4  # the watchdog has ended, and the stop was still repeated
    assert (driver.left_motor.value, driver.right_motor.value) == (0.0, 0.0)
    assert not guard.snapshot().stop_failed
    assert "driver stop succeeded after earlier failures" in caplog.text
    assert all(thread.name != WATCHDOG_NAME for thread in threading.enumerate())


def test_a_stop_the_driver_never_confirms_makes_close_say_so(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """``close`` gives up on a stop that the driver never confirms after ``CLOSE_STOP_TIMEOUT``,
    returns False and says the motors may still be running. A later close that succeeds returns
    True.
    """
    # Shorten the time that ``close`` waits for a confirmed stop.
    monkeypatch.setattr("robot.safety.CLOSE_STOP_TIMEOUT", 0.05)
    driver = Faulty(failures=float("inf"))
    guard = moving_guard(driver)
    # Close the guard. It gives up soon and returns False.
    started = time.monotonic()
    assert guard.close() is False
    assert time.monotonic() - started < 2.0
    assert driver.attempts >= 3  # repeated on every tick until the time was up
    # The guard still reports a failed stop, and says that the motors may still be running.
    assert guard.snapshot().stop_failed
    assert "the motors may still be running" in caplog.text
    # One traceback for the first failure and one line for giving up. No line per attempt.
    assert sum(record.levelno == logging.CRITICAL for record in caplog.records) == 2

    driver.failures = 0  # the driver answers again
    # A later close that finds the driver working returns True.
    assert guard.close() is True
    assert not guard.snapshot().stop_failed


def test_close_does_not_wait_forever_for_a_stuck_watchdog(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """``close`` waits at most ``WATCHDOG_JOIN_TIMEOUT`` for the watchdog thread and stops the
    motors even when that thread is stuck in a callback. It logs that the thread did not end.
    """
    # Shorten the time that ``close`` waits for the watchdog thread.
    monkeypatch.setattr("robot.safety.WATCHDOG_JOIN_TIMEOUT", 0.05)
    entered, release = threading.Event(), threading.Event()
    now = [0.0]

    def stuck(event: SafetyStop) -> None:
        """Signal that the callback was entered, then block until the test releases it."""
        entered.set()
        release.wait(5.0)

    # Build a guard whose safety stop callback blocks until the test releases it.
    guard = MotionGuard(
        FakeJetBot(),
        clock=lambda: now[0],
        lease_ttl=TTL,
        default_speed=SPEED,
        tick=TICK,
        on_safety_stop=stuck,
    )
    # Start the watchdog, arm the guard and start a forward motion with a lease that the manual
    # clock can end.
    guard.start()
    guard.arm()
    guard.execute(t.Command(t.FORWARD, epoch=0))
    now[0] = TTL  # the lease ends and the watchdog thread gets stuck in the callback
    try:
        # Wait until the watchdog is stuck in the callback, then close the guard.
        assert entered.wait(2.0)
        started = time.monotonic()
        guard.close()
        assert time.monotonic() - started < 2.0
        # The stuck thread is logged, and the motors were stopped all the same.
        assert "the watchdog thread did not end" in caplog.text
        assert not guard.snapshot().moving  # the motors were stopped all the same
    finally:
        # Free the watchdog and wait for it to end.
        release.set()
        for thread in threading.enumerate():
            if thread.name == WATCHDOG_NAME:
                thread.join(2.0)


def test_callback_can_read_state_and_raise_without_breaking_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A safety stop callback that reads the guard and then raises does not break the guard.

    The callback is called for every stop and its failure is logged.
    """
    states = []

    def callback(event: SafetyStop) -> None:
        """Record the epoch that the guard reports, then fail."""
        states.append(guard.snapshot().epoch)
        raise ValueError("callback failed")

    # Build a guard whose callback reads the epoch and then raises.
    guard = MotionGuard(FakeJetBot(), lease_ttl=TTL, default_speed=SPEED, on_safety_stop=callback)
    try:
        # Two safety stops call the callback twice. Its failure is logged and the guard keeps
        # working.
        guard.safety_stop(t.STOP_USER_LOST)
        guard.safety_stop(t.STOP_SHUTDOWN)
        assert states == [1, 2]
        assert "callback failed" in caplog.text
    finally:
        guard.close()


async def test_watchdog_stops_motors_while_event_loop_is_blocked() -> None:
    """The watchdog thread stops the motors when the lease ends, even while the event loop is
    blocked. After ``close`` the thread is gone and the guard cannot be armed.
    """
    driver = FakeJetBot()
    stopped = threading.Event()
    # Build a guard with a very short lease and a callback that sets a flag.
    guard = MotionGuard(
        driver,
        lease_ttl=TICK * 3,
        default_speed=SPEED,
        tick=TICK,
        on_safety_stop=lambda event: stopped.set(),
    )
    guard.start()
    try:
        # Starting the watchdog a second time does nothing.
        guard.start()
        # Start a forward motion, then block the event loop past the end of the lease.
        guard.arm()
        guard.execute(t.Command(t.FORWARD, epoch=0))
        time.sleep(TICK * 8)  # noqa: ASYNC251  The watchdog must survive a blocked event loop.
        # The watchdog stopped the motors anyway.
        assert stopped.wait(timeout=1.0)
        assert driver.history[-1] == (t.STOP, 0, 0)
    finally:
        guard.close()
    # A second close does nothing. No watchdog thread is left, and a closed guard cannot be armed.
    guard.close()
    assert all(thread.name != WATCHDOG_NAME for thread in threading.enumerate())
    with pytest.raises(RuntimeError, match="closed"):
        guard.arm()
