"""``common.event_loop``: the programs run on a selector loop, which a signal wakes up."""

from __future__ import annotations

import asyncio
import signal
import socket
import sys
import threading
import time

import pytest

from common import event_loop
from tests.helpers import GENEROUS

windows_only = pytest.mark.skipif(sys.platform != "win32", reason="Proactor is Windows only")


async def answer() -> int:
    """A coroutine that returns 42, to run through ``event_loop.run``."""
    return 42


async def running_loop() -> asyncio.AbstractEventLoop:
    """A coroutine that returns the event loop it runs on."""
    return asyncio.get_running_loop()


def test_run_returns_what_the_coroutine_returns() -> None:
    """``run`` returns the value that its coroutine returns."""
    assert event_loop.run(answer()) == 42


@windows_only
def test_on_windows_the_programs_run_on_a_selector_loop() -> None:
    """On Windows ``run`` uses a selector loop, and the loop is closed when ``run`` returns."""
    loop = event_loop.run(running_loop())
    assert isinstance(loop, asyncio.SelectorEventLoop)
    assert loop.is_closed()


async def seconds_until_a_signal_is_handled() -> float:
    """Raise SIGINT from another thread while the loop sleeps. Measure until its handler ran."""
    loop = asyncio.get_running_loop()
    # The handler resolves this future with the time at which it ran.
    handled: asyncio.Future[float] = loop.create_future()

    def on_signal(signum: int, frame: object) -> None:
        """Record the time at which the signal handler first ran."""
        if not handled.done():
            handled.set_result(time.monotonic())

    # Install the handler for SIGINT and restore the old one at the end.
    previous = signal.signal(signal.SIGINT, on_signal)
    try:
        # Schedule a SIGINT from another thread in 0.2 seconds, and note when it is due.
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
    """A signal that arrives while the loop sleeps is handled within a second, without waiting for
    the next timer of the loop.
    """
    assert event_loop.run(seconds_until_a_signal_is_handled()) < 1.0


@windows_only
def test_run_puts_back_the_wakeup_it_found() -> None:
    """``run`` restores the signal wakeup descriptor that was set before it started."""
    before = signal.set_wakeup_fd(-1)
    signal.set_wakeup_fd(before)
    event_loop.run(answer())
    assert signal.set_wakeup_fd(before) == before


def test_run_works_outside_the_main_thread() -> None:
    """``run`` also works in a thread other than the main one,
    where it installs no signal wakeup.
    """
    # Only the main thread may install a wakeup. Elsewhere run() goes on without one.
    results: list[int] = []
    worker = threading.Thread(target=lambda: results.append(event_loop.run(answer())))
    worker.start()
    worker.join()
    assert results == [42]


def test_the_drain_reads_every_byte_and_stops_where_a_closed_writer_ends_the_stream() -> None:
    """The drain reads every byte that was sent and stops at the end of the stream that a closed
    writer makes.
    """
    # A closed writer ends the stream with an empty read, and the drain stops there. A drain
    # that kept reading would spin. The loop removes its reader before it closes the writer.
    reader, writer = socket.socketpair()
    with reader, writer:
        reader.settimeout(GENEROUS)  # each read waits for bytes still under way
        # A socket pair on macOS holds about 8 KiB, so a thread writes while the drain reads.
        sender = threading.Thread(target=send_and_close, args=(writer, b"\x02" * 10_000))
        sender.start()  # 10,000 bytes: more than one read takes
        event_loop._drain(reader)
        sender.join(GENEROUS)
        assert not sender.is_alive()
        assert reader.recv(1) == b""


def send_and_close(writer: socket.socket, data: bytes) -> None:
    """Send all of ``data``, then shut down the writing side so that the reader sees the end of the
    stream.
    """
    writer.sendall(data)
    writer.shutdown(socket.SHUT_WR)
