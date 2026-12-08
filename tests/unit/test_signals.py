"""``common.signals``: on Windows, Ctrl+Break ends a program the way Ctrl+C does."""

from __future__ import annotations

import signal
import time
from collections.abc import Iterator

import pytest

from common.signals import BREAK_SIGNAL, ignore_break, interrupt_on_break

windows_only = pytest.mark.skipif(BREAK_SIGNAL is None, reason="Ctrl+Break exists on Windows only")


@pytest.fixture
def break_signal() -> Iterator[signal.Signals]:
    """The Ctrl+Break signal. Whatever handled it before the test handles it again after."""
    assert BREAK_SIGNAL is not None
    previous = signal.getsignal(BREAK_SIGNAL)
    try:
        yield BREAK_SIGNAL
    finally:
        signal.signal(BREAK_SIGNAL, previous)


def send_and_wait(signum: signal.Signals) -> None:
    signal.raise_signal(signum)
    time.sleep(1.0)  # an interrupt arrives here at the latest


@windows_only
def test_ctrl_break_becomes_a_keyboard_interrupt(break_signal: signal.Signals) -> None:
    interrupt_on_break()
    with pytest.raises(KeyboardInterrupt):
        send_and_wait(break_signal)


@windows_only
def test_a_process_that_ignores_ctrl_break_keeps_running(break_signal: signal.Signals) -> None:
    ignore_break()
    assert signal.getsignal(break_signal) is signal.SIG_IGN
    signal.raise_signal(break_signal)  # Python's default answer would end the process here
    time.sleep(0.01)


@pytest.mark.skipif(BREAK_SIGNAL is not None, reason="for platforms without Ctrl+Break")
def test_both_calls_do_nothing_where_the_signal_does_not_exist() -> None:
    before = signal.getsignal(signal.SIGINT)
    interrupt_on_break()
    ignore_break()
    assert signal.getsignal(signal.SIGINT) is before
