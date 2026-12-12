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
    def __init__(self) -> None:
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
        self.guard.arm()
        self.guard.execute(t.Command(t.FORWARD, epoch=self.guard.snapshot().epoch))


@pytest.fixture
def rig() -> Iterator[Rig]:
    rig = Rig()
    try:
        yield rig
    finally:
        rig.guard.close()


def test_guard_starts_idle_and_disarmed(rig: Rig) -> None:
    assert rig.guard.snapshot() == GuardState(False, 0, False, t.STOP, 0, 0, 0, None)


@pytest.mark.parametrize("armed", [False, True])
@pytest.mark.parametrize("epoch", [None, 40])
def test_stop_always_calls_driver_and_preserves_epoch(
    rig: Rig, armed: bool, epoch: int | None
) -> None:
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
    rig.guard.arm()
    result = rig.guard.execute(t.Command(name, epoch=0))
    assert rig.driver.history == [(name, left, right)]
    assert rig.guard.snapshot() == GuardState(True, 0, True, name, SPEED, left, right, TTL)
    assert (result.command, result.speed, result.epoch, result.renewed) == (name, SPEED, 0, False)


def test_renewal_extends_deadline_without_driver_call(rig: Rig) -> None:
    rig.move()
    rig.now = TTL / 2
    result = rig.guard.execute(t.Command(t.FORWARD, SPEED, 0))
    assert result.renewed
    rig.now = TTL
    rig.guard.check()
    assert rig.guard.snapshot().lease_remaining == pytest.approx(TTL / 2)
    assert len(rig.driver.history) == 1


def test_a_renewal_extends_the_motion_it_names_and_starts_none(rig: Rig) -> None:
    rig.guard.arm()
    # The first command of this motion was lost. Its renewal comes once the link returns.
    late = t.Command(t.FORWARD, epoch=0, renewal=True)
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(late)
    assert error.value.reason == t.REJECT_NOT_RUNNING
    assert rig.driver.history == []
    assert rig.guard.snapshot().epoch == 0  # nothing moved, so there is nothing to fence

    rig.guard.execute(t.Command(t.FORWARD, epoch=0))
    assert rig.guard.execute(late).renewed  # a default speed is the speed it runs at
    assert rig.guard.execute(t.Command(t.FORWARD, SPEED, 0, renewal=True)).renewed
    for other in (t.Command(t.LEFT, epoch=0, renewal=True), t.Command(t.FORWARD, 1.0, 0, True)):
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(other)
        assert error.value.reason == t.REJECT_NOT_RUNNING
    assert rig.driver.history == [(t.FORWARD, SPEED, SPEED)]
    assert rig.guard.snapshot().command == t.FORWARD  # the motion it runs goes on


def test_changed_motion_or_speed_calls_driver(rig: Rig) -> None:
    rig.move()
    for name, speed in [(t.LEFT, SPEED), (t.LEFT, 1.0)]:
        result = rig.guard.execute(t.Command(name, speed, 0))
        assert not result.renewed
        assert rig.driver.history[-1] == (name, -speed, speed)


def test_expiry_at_deadline_stops_once_and_increments_epoch(rig: Rig) -> None:
    rig.move()
    rig.now = TTL
    rig.guard.check()
    rig.guard.check()
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    assert rig.events == [SafetyStop(t.STOP_LEASE_EXPIRED, 1, True)]
    assert rig.guard.snapshot().lease_remaining is None


def test_late_renewal_before_next_tick_is_fenced(rig: Rig) -> None:
    rig.move()
    rig.now = TTL
    with pytest.raises(CommandRejected) as error:
        rig.guard.execute(t.Command(t.FORWARD, epoch=0))
    assert error.value.reason == t.REJECT_STALE_EPOCH
    assert rig.events == [SafetyStop(t.STOP_LEASE_EXPIRED, 1, True)]


def test_a_command_on_an_ended_lease_never_moves_the_motors(rig: Rig) -> None:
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
    driver = FakeJetBot()
    guard = MotionGuard(driver, lease_ttl=TTL, default_speed=SPEED)
    try:
        guard.arm()
        guard.execute(t.Command(t.FORWARD, epoch=0))
        assert guard.safety_stop(t.STOP_USER_LOST) == SafetyStop(t.STOP_USER_LOST, 1, True)
        assert driver.history[-1] == (t.STOP, 0, 0)
        with pytest.raises(CommandRejected) as error:
            guard.execute(t.Command(t.FORWARD, epoch=0))  # the command of the old epoch
        assert error.value.reason == t.REJECT_STALE_EPOCH
    finally:
        guard.close()
        driver.close()
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []  # no failed callback


@pytest.mark.parametrize("speed", [0.0, -0.5, 1.5, float("nan")])
def test_a_default_speed_outside_the_motor_range_is_refused(speed: float) -> None:
    with pytest.raises(ConfigError, match=r"default_speed must be in \(0, 1\]"):
        MotionGuard(Mock(), lease_ttl=TTL, default_speed=speed)


def test_idle_safety_stops_each_advance_epoch(rig: Rig) -> None:
    for epoch in (1, 2):
        event = rig.guard.safety_stop(t.STOP_USER_LOST)
        assert event == SafetyStop(t.STOP_USER_LOST, epoch, False)
        assert rig.events[-1] == event
    assert rig.driver.history == [(t.STOP, 0, 0)] * 2


def test_motion_driver_error_fences_and_stops(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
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
    rig.move()
    stop = Mock(side_effect=[OSError("wheel fault"), OSError("wheel fault"), None])
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", stop)
        rig.guard.safety_stop(t.STOP_USER_LOST)
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.FORWARD, epoch=1))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        for _ in range(3):
            rig.guard.check()
        assert stop.call_count == 3
    assert rig.guard.snapshot().epoch == 1
    assert any(record.levelno == logging.CRITICAL for record in caplog.records)
    rig.guard.execute(t.Command(t.FORWARD, epoch=1))


def test_a_stop_the_driver_refuses_is_never_reported_as_a_stop(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.move()
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.STOP))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        state = rig.guard.snapshot()
        assert state.moving  # the wheels may still be turning
        assert state.stop_failed
        rig.guard.check()
        assert rig.guard.snapshot().stop_failed
    rig.guard.check()  # the driver answers again and the watchdog's retry gets through
    state = rig.guard.snapshot()
    assert not state.moving
    assert not state.stop_failed
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    assert rig.guard.execute(t.Command(t.STOP)).command == t.STOP


def test_a_stuck_driver_logs_one_traceback_and_its_recovery(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    rig.move()
    with caplog.at_level(logging.INFO, logger="robot.safety"):
        with monkeypatch.context() as patch:
            patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
            rig.guard.safety_stop(t.STOP_USER_LOST)
            for _ in range(5):  # the watchdog retries on every tick
                rig.guard.check()
        rig.guard.check()
    critical = [record for record in caplog.records if record.levelno == logging.CRITICAL]
    assert len(critical) == 1
    assert critical[0].exc_info is not None
    assert "driver stop succeeded after earlier failures" in caplog.text


def test_a_pending_stop_reports_the_wheels_as_last_driven(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.move()
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        with pytest.raises(CommandRejected):
            rig.guard.execute(t.Command(t.STOP))
        rig.guard.check()  # the watchdog's retry fails as well
        state = rig.guard.snapshot()
        assert (state.moving, state.stop_failed) == (True, True)
        # Nothing confirmed a stop, so the status shows the motion the wheels may still run.
        assert (state.command, state.left, state.right) == (t.FORWARD, SPEED, SPEED)
    rig.guard.check()  # the driver answers again
    assert rig.guard.snapshot() == GuardState(True, 0, False, t.STOP, 0, 0, 0, None)


def test_a_motion_the_driver_failed_counts_as_moving_until_a_stop_is_confirmed(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig.guard.arm()
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "forward", Mock(side_effect=OSError("bus fault")))
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        with pytest.raises(CommandRejected) as error:
            rig.guard.execute(t.Command(t.FORWARD, epoch=0))
        assert error.value.reason == t.REJECT_DRIVER_ERROR
        # The call that raised may have started the wheels before it failed.
        state = rig.guard.snapshot()
        assert (state.moving, state.stop_failed) == (True, True)
        assert (state.command, state.left, state.right) == (t.FORWARD, SPEED, SPEED)
    assert rig.events == [SafetyStop(t.STOP_DRIVER_ERROR, 1, True)]
    rig.guard.check()  # the driver answers again
    assert rig.guard.snapshot() == GuardState(True, 1, False, t.STOP, 0, 0, 0, None)


def test_a_safety_stop_while_a_stop_is_pending_stops_a_moving_robot(
    rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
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
        super().__init__()
        self.failures = failures
        self.attempts = 0

    def stop(self) -> None:
        self.attempts += 1
        if self.attempts <= self.failures:
            raise OSError("bus fault")
        super().stop()


def moving_guard(driver: FakeJetBot) -> MotionGuard:
    guard = MotionGuard(driver, lease_ttl=5.0, default_speed=SPEED, tick=TICK)
    guard.start()
    guard.arm()
    guard.execute(t.Command(t.FORWARD, epoch=0))
    return guard


def test_a_stop_that_fails_at_shutdown_is_repeated_until_the_driver_confirms(
    caplog: pytest.LogCaptureFixture,
) -> None:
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
    monkeypatch.setattr("robot.safety.CLOSE_STOP_TIMEOUT", 0.05)
    driver = Faulty(failures=float("inf"))
    guard = moving_guard(driver)
    started = time.monotonic()
    assert guard.close() is False
    assert time.monotonic() - started < 2.0
    assert driver.attempts >= 3  # repeated on every tick until the time was up
    assert guard.snapshot().stop_failed
    assert "the motors may still be running" in caplog.text
    # One traceback for the first failure and one line for giving up. No line per attempt.
    assert sum(record.levelno == logging.CRITICAL for record in caplog.records) == 2

    driver.failures = 0  # the driver answers again
    assert guard.close() is True
    assert not guard.snapshot().stop_failed


def test_close_does_not_wait_forever_for_a_stuck_watchdog(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("robot.safety.WATCHDOG_JOIN_TIMEOUT", 0.05)
    entered, release = threading.Event(), threading.Event()
    now = [0.0]

    def stuck(event: SafetyStop) -> None:
        entered.set()
        release.wait(5.0)

    guard = MotionGuard(
        FakeJetBot(),
        clock=lambda: now[0],
        lease_ttl=TTL,
        default_speed=SPEED,
        tick=TICK,
        on_safety_stop=stuck,
    )
    guard.start()
    guard.arm()
    guard.execute(t.Command(t.FORWARD, epoch=0))
    now[0] = TTL  # the lease ends and the watchdog thread gets stuck in the callback
    try:
        assert entered.wait(2.0)
        started = time.monotonic()
        guard.close()
        assert time.monotonic() - started < 2.0
        assert "the watchdog thread did not end" in caplog.text
        assert not guard.snapshot().moving  # the motors were stopped all the same
    finally:
        release.set()
        for thread in threading.enumerate():
            if thread.name == WATCHDOG_NAME:
                thread.join(2.0)


def test_callback_can_read_state_and_raise_without_breaking_guard(
    caplog: pytest.LogCaptureFixture,
) -> None:
    states = []

    def callback(event: SafetyStop) -> None:
        states.append(guard.snapshot().epoch)
        raise ValueError("callback failed")

    guard = MotionGuard(FakeJetBot(), lease_ttl=TTL, default_speed=SPEED, on_safety_stop=callback)
    try:
        guard.safety_stop(t.STOP_USER_LOST)
        guard.safety_stop(t.STOP_SHUTDOWN)
        assert states == [1, 2]
        assert "callback failed" in caplog.text
    finally:
        guard.close()


async def test_watchdog_stops_motors_while_event_loop_is_blocked() -> None:
    driver = FakeJetBot()
    stopped = threading.Event()
    guard = MotionGuard(
        driver,
        lease_ttl=TICK * 3,
        default_speed=SPEED,
        tick=TICK,
        on_safety_stop=lambda event: stopped.set(),
    )
    guard.start()
    try:
        guard.start()
        guard.arm()
        guard.execute(t.Command(t.FORWARD, epoch=0))
        time.sleep(TICK * 8)  # noqa: ASYNC251  The watchdog must survive a blocked event loop.
        assert stopped.wait(timeout=1.0)
        assert driver.history[-1] == (t.STOP, 0, 0)
    finally:
        guard.close()
    guard.close()
    assert all(thread.name != WATCHDOG_NAME for thread in threading.enumerate())
    with pytest.raises(RuntimeError, match="closed"):
        guard.arm()
