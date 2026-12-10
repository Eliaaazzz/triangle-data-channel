"""``common.event_loop``: the programs run on a selector loop, which a signal wakes up."""

from __future__ import annotations

import asyncio
import signal
import sys
import threading
import time

import pytest

from common import event_loop

windows_only = pytest.mark.skipif(sys.platform != "win32", reason="Proactor is Windows only")


async def answer() -> int:
    return 42


async def running_loop() -> asyncio.AbstractEventLoop:
    return asyncio.get_running_loop()


def test_run_returns_what_the_coroutine_returns() -> None:
    assert event_loop.run(answer()) == 42


@windows_only
def test_on_windows_the_programs_run_on_a_selector_loop() -> None:
    loop = event_loop.run(running_loop())
    assert isinstance(loop, asyncio.SelectorEventLoop)
    assert loop.is_closed()


async def seconds_until_a_signal_is_handled() -> float:
    """Raise SIGINT from another thread while the loop sleeps. Measure until its handler ran."""
    loop = asyncio.get_running_loop()
    handled: asyncio.Future[float] = loop.create_future()

    def on_signal(signum: int, frame: object) -> None:
        if not handled.done():
            handled.set_result(time.monotonic())

    previous = signal.signal(signal.SIGINT, on_signal)
    try:
        sent = time.monotonic() + 0.2
        threading.Timer(0.2, signal.raise_signal, (signal.SIGINT,)).start()
        # The only timer of the loop is this timeout. Without a wakeup, select() sleeps
        # until it expires and the handler runs only then.
        done, _ = await asyncio.wait([handled], timeout=5.0)
        return handled.result() - sent if done else float("inf")
    finally:
        signal.signal(signal.SIGINT, previous)


@windows_only
def test_a_signal_wakes_the_loop_at_once() -> None:
    assert event_loop.run(seconds_until_a_signal_is_handled()) < 1.0


@windows_only
def test_run_puts_back_the_wakeup_it_found() -> None:
    before = signal.set_wakeup_fd(-1)
    signal.set_wakeup_fd(before)
    event_loop.run(answer())
    assert signal.set_wakeup_fd(before) == before


def test_run_works_outside_the_main_thread() -> None:
    # Only the main thread may install a wakeup. Elsewhere run() goes on without one.
    results: list[int] = []
    worker = threading.Thread(target=lambda: results.append(event_loop.run(answer())))
    worker.start()
    worker.join()
    assert results == [42]
