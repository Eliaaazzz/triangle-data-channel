"""The event loop of the programs that use ZeroMQ: a selector loop on every platform.

On Linux and macOS that is asyncio's default loop. pyzmq needs ``add_reader``, which
asyncio's default loop on Windows (Proactor) lacks. pyzmq then lends the loop a tornado
thread that calls select() on a copy of the loop's socket list. That copy can still hold a
socket that libzmq has just closed in a thread of its own, and select() then meets an
invalid handle. Tornado recovers from the error. In a process with strict handle checks or
handle tracing turned on, the same error ends the process with 0xC0000008
(STATUS_INVALID_HANDLE). A selector loop calls select() itself, on the sockets it has at
that moment.

The Proactor loop wakes up when Ctrl+C or Ctrl+Break arrives. A selector loop on Windows
would sleep through the signal until its next timer, so ``run`` gives it that wakeup.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import socket
import sys
import threading
import warnings
from collections.abc import Coroutine, Iterator
from typing import Any, TypeVar

_T = TypeVar("_T")


def new_event_loop() -> asyncio.AbstractEventLoop:
    """A new selector loop. On Linux and macOS its class is asyncio's default loop class."""
    return asyncio.SelectorEventLoop()


def selector_policy() -> asyncio.AbstractEventLoopPolicy:
    """A loop policy whose loops come from ``new_event_loop``.

    For Python 3.10, which has no ``asyncio.Runner``, and for pytest-asyncio, which takes
    its loops from the policy. Python 3.14 deprecates the policy API.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        base: type[asyncio.AbstractEventLoopPolicy] = asyncio.DefaultEventLoopPolicy

    class Policy(base):
        """The platform's default loop policy, with its loops made by the module level
        ``new_event_loop``.
        """

        def new_event_loop(self) -> asyncio.AbstractEventLoop:
            """Return a selector loop from the module's ``new_event_loop``."""
            return new_event_loop()

    return Policy()


def run(main: Coroutine[Any, Any, _T]) -> _T:
    """Run ``main`` like ``asyncio.run``, on a loop from ``new_event_loop``."""
    if sys.platform != "win32":
        # Linux and macOS only. asyncio's own signal handlers there use the wakeup descriptor.
        return asyncio.run(main)  # pragma: no cover
    # Windows: run a selector loop that a signal can wake (see the module docstring). From Python
    # 3.11 ``asyncio.Runner`` takes the loop factory.
    if sys.version_info >= (3, 11):
        with asyncio.Runner(loop_factory=new_event_loop) as runner:
            return runner.run(_woken_by_signals(main))
    else:  # pragma: no cover
        # Python 3.10 only. It has no Runner, and its asyncio.run takes the loop from the policy.
        previous = asyncio.get_event_loop_policy()
        asyncio.set_event_loop_policy(selector_policy())
        try:
            return asyncio.run(_woken_by_signals(main))
        finally:
            asyncio.set_event_loop_policy(previous)


async def _woken_by_signals(main: Coroutine[Any, Any, _T]) -> _T:
    """Await ``main`` with the signal wakeup installed on the running loop."""
    with _signal_wakeup(asyncio.get_running_loop()):
        return await main


@contextlib.contextmanager
def _signal_wakeup(loop: asyncio.AbstractEventLoop) -> Iterator[None]:
    """While the block runs, a signal makes select() return, so its handler runs at once."""
    if threading.current_thread() is not threading.main_thread():
        yield  # Python takes a wakeup descriptor from the main thread only
        return
    # The loop watches one end of a socket pair, so a byte written to the other end wakes select().
    # ``_drain`` empties it again.
    reader, writer = socket.socketpair()
    reader.setblocking(False)
    writer.setblocking(False)
    loop.add_reader(reader.fileno(), _drain, reader)
    # On a signal, Python writes the signal number to ``writer``.
    previous = signal.set_wakeup_fd(writer.fileno())
    try:
        yield
    finally:
        # Put back the previous wakeup descriptor before the pair is closed. Then stop watching the
        # pair and close both ends.
        signal.set_wakeup_fd(previous)
        loop.remove_reader(reader.fileno())
        reader.close()
        writer.close()


def _drain(reader: socket.socket) -> None:
    """Read and discard what waits on the wakeup socket. The bytes only served to wake the loop."""
    try:
        while reader.recv(4096):
            pass
    except (BlockingIOError, InterruptedError):
        pass
