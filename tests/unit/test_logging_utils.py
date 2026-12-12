"""Logging from a background thread: a stderr that takes no output never holds the Robot."""

from __future__ import annotations

import io
import logging
import sys
import threading
import time
from collections.abc import Callable, Iterator

import pytest

from common import teleop
from common.logging_utils import (
    DATE_FORMAT,
    LOG_FORMAT,
    BackgroundHandler,
    SingleLineFormatter,
    drain,
    setup_logging,
)
from robot.jetbot import FakeJetBot
from robot.safety import MotionGuard

# A stalled write gives up after this long. A write that blocks its caller then fails the
# test below it instead of hanging the run.
STALL = 10.0
LEASE = 0.2
TICK = 0.02
# The watchdog stops the motors one lease plus one tick after the command. A slow CI runner
# gets ten times that.
STOP_WITHIN = 2.5


class StalledStream(io.StringIO):
    """A stderr that takes no output until ``resume``, like a terminal paused with Ctrl+S."""

    def __init__(self) -> None:
        super().__init__()
        self.writing = threading.Event()
        self.resumed = threading.Event()

    def write(self, text: str) -> int:
        self.writing.set()
        self.resumed.wait(STALL)
        return super().write(text)

    def resume(self) -> None:
        self.resumed.set()


def wait_until(condition: Callable[[], bool], timeout: float) -> bool:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.01)
    return True


def calls(driver: FakeJetBot) -> list[str]:
    return [name for name, _left, _right in driver.history]


@pytest.fixture
def stalled() -> Iterator[StalledStream]:
    stream = StalledStream()
    yield stream
    stream.resume()


@pytest.fixture
def logger() -> Iterator[logging.Logger]:
    """A logger of its own: the test leaves the root logger alone."""
    log = logging.getLogger("test.background")
    log.propagate = False
    log.setLevel(logging.INFO)
    yield log
    for handler in list(log.handlers):
        log.removeHandler(handler)
        handler.close()
    log.propagate = True


def test_a_robot_whose_stderr_takes_no_output_still_stops_its_motors(
    monkeypatch: pytest.MonkeyPatch, stalled: StalledStream
) -> None:
    # FakeJetBot logs inside the driver call and the guard logs the accepted command, both
    # while the guard holds the lock that its watchdog needs (docs/DESIGN.md section 7.3).
    monkeypatch.setattr(sys, "stderr", stalled)
    setup_logging(background=True)
    driver = FakeJetBot()
    guard = MotionGuard(driver, lease_ttl=LEASE, default_speed=0.5, tick=TICK)
    guard.start()
    guard.arm()
    command = teleop.Command(teleop.FORWARD, epoch=0)
    caller = threading.Thread(target=guard.execute, args=(command,), daemon=True)
    try:
        caller.start()
        stopped = wait_until(lambda: calls(driver) == [teleop.FORWARD, teleop.STOP], STOP_WITHIN)
        assert stopped, calls(driver)
        assert stalled.getvalue() == ""  # stderr took no output while the motors stopped
        # The Robot's exit asks the same question and leaves when the answer is no.
        assert not drain(0.05)
        stalled.resume()
        assert drain(STALL)
        assert "accepted forward" in stalled.getvalue()
    finally:
        stalled.resume()
        caller.join(STALL)
        guard.close()
        driver.close()


def test_logging_returns_at_once_and_close_writes_what_is_queued(
    logger: logging.Logger, stalled: StalledStream
) -> None:
    handler = BackgroundHandler(stalled)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    started = time.monotonic()
    for number in range(3):
        logger.info("line %d", number)
    assert time.monotonic() - started < STALL / 2
    assert stalled.getvalue() == ""
    stalled.resume()
    handler.close()
    handler.close()  # at interpreter exit after a close by hand
    assert stalled.getvalue() == "line 0\nline 1\nline 2\n"


def test_a_full_backlog_drops_lines_and_says_how_many(
    logger: logging.Logger, stalled: StalledStream
) -> None:
    handler = BackgroundHandler(stalled, backlog=2)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.info("line 0")
    assert stalled.writing.wait(STALL)  # the writer holds line 0 and waits on the stream
    for number in range(1, 5):
        logger.info("line %d", number)  # lines 1 and 2 fill the backlog
    stalled.resume()
    handler.queue.join()  # type: ignore[union-attr]  # every queued line is written
    logger.info("line 5")
    handler.close()
    assert stalled.getvalue().splitlines() == [
        "line 0",
        "line 1",
        "line 2",
        "2 log lines dropped: stderr took no output",
        "line 5",
    ]


def test_close_waits_for_room_in_a_full_backlog(
    logger: logging.Logger, stalled: StalledStream
) -> None:
    handler = BackgroundHandler(stalled, backlog=1)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.info("line 0")
    assert stalled.writing.wait(STALL)
    logger.info("line 1")  # fills the backlog
    closing = threading.Thread(target=handler.close)
    closing.start()
    time.sleep(0.1)
    assert closing.is_alive()  # waiting for room in the queue
    stalled.resume()
    closing.join(STALL)
    assert not closing.is_alive()
    assert stalled.getvalue() == "line 0\nline 1\n"


def test_a_line_written_in_the_background_reads_like_one_written_directly() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        record = logging.LogRecord(
            "robot", logging.ERROR, __file__, 1, "peer said %s", ("hi\nthere",), sys.exc_info()
        )
    direct, queued = io.StringIO(), io.StringIO()
    for handler in (logging.StreamHandler(direct), BackgroundHandler(queued)):
        handler.setFormatter(SingleLineFormatter(LOG_FORMAT, DATE_FORMAT))
        handler.handle(record)
        handler.close()
    assert queued.getvalue() == direct.getvalue()
    # The message stays on one line. The traceback keeps its line breaks.
    lines = queued.getvalue().splitlines()
    assert lines[0].endswith("peer said hi\\nthere")
    assert lines[1] == "Traceback (most recent call last):"
    assert lines[-1] == "ValueError: boom"
