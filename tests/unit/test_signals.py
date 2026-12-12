"""``common.signals``: on Windows, Ctrl+Break ends a program the way Ctrl+C does."""

from __future__ import annotations

import signal
import time
from collections.abc import Iterator
from typing import Any

import pytest

from common import signals
from common.signals import BREAK_SIGNAL, ignore_break, interrupt_on_break

windows_only = pytest.mark.skipif(BREAK_SIGNAL is None, reason="Ctrl+Break exists on Windows only")
# Every platform has SIGTERM. It stands in for the break signal of a platform that has one.
STAND_IN = signal.SIGTERM


def every_handler() -> dict[int, Any]:
    """The current handler of every signal that this platform allows."""
    return {signum: signal.getsignal(signum) for signum in signal.valid_signals()}


@pytest.fixture(autouse=True)
def handlers_put_back() -> Iterator[None]:
    """Whatever handled a signal before a test handles it again after."""
    before = every_handler()
    yield
    for signum, handler in before.items():
        if handler is not None and signal.getsignal(signum) != handler:
            signal.signal(signum, handler)


@pytest.fixture
def break_signal() -> signal.Signals:
    """The Ctrl+Break signal."""
    assert BREAK_SIGNAL is not None
    return BREAK_SIGNAL


@pytest.fixture
def stand_in_break(monkeypatch: pytest.MonkeyPatch) -> signal.Signals:
    """SIGTERM as the break signal of this platform."""
    monkeypatch.setattr(signals, "BREAK_SIGNAL", STAND_IN)
    return STAND_IN


def send_and_wait(signum: signal.Signals) -> None:
    """Raise ``signum`` in this process and wait a second, so an interrupt that the signal causes
    arrives inside this call.
    """
    signal.raise_signal(signum)
    time.sleep(1.0)  # an interrupt arrives here at the latest


@windows_only
def test_ctrl_break_becomes_a_keyboard_interrupt(break_signal: signal.Signals) -> None:
    """On Windows, Ctrl+Break raises ``KeyboardInterrupt`` once ``interrupt_on_break`` has run."""
    interrupt_on_break()
    with pytest.raises(KeyboardInterrupt):
        send_and_wait(break_signal)


@windows_only
def test_a_process_that_ignores_ctrl_break_keeps_running(break_signal: signal.Signals) -> None:
    """On Windows, a process that called ``ignore_break`` keeps running when it gets Ctrl+Break."""
    ignore_break()
    assert signal.getsignal(break_signal) is signal.SIG_IGN
    signal.raise_signal(break_signal)  # Python's default answer would end the process here
    time.sleep(0.01)


def test_where_a_break_signal_exists_it_becomes_a_keyboard_interrupt(
    stand_in_break: signal.Signals,
) -> None:
    """When a platform has a break signal, ``interrupt_on_break`` turns it into a
    ``KeyboardInterrupt``. SIGTERM plays that signal here, so the test runs on every platform.
    """
    interrupt_on_break()
    with pytest.raises(KeyboardInterrupt):
        send_and_wait(stand_in_break)


def test_where_a_break_signal_exists_a_child_ignores_it(stand_in_break: signal.Signals) -> None:
    """When a platform has a break signal, ``ignore_break`` makes the process ignore it.

    SIGTERM plays that signal here, so the test runs on every platform.
    """
    ignore_break()
    assert signal.getsignal(stand_in_break) is signal.SIG_IGN
    signal.raise_signal(stand_in_break)  # the default answer to SIGTERM ends the process
    time.sleep(0.01)


def test_where_no_break_signal_exists_both_calls_leave_every_handler_as_it_was(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a platform with no break signal, ``interrupt_on_break`` and ``ignore_break`` change no
    signal handler.
    """
    monkeypatch.setattr(signals, "BREAK_SIGNAL", None)
    before = every_handler()
    interrupt_on_break()
    ignore_break()
    assert every_handler() == before
