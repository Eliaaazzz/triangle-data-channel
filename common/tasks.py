"""Three rules for asyncio code that has to shut down cleanly.

- ``TaskSet``: every long lived component owns its background tasks. Closing the component
  cancels and awaits them, so nothing keeps running after ``close()`` returns and no
  exception is lost silently.
- ``wait_for``: a timeout that never loses a cancellation.
- ``Teardown``: a cleanup that a cancellation cannot interrupt halfway.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, TypeVar

_T = TypeVar("_T")

# A task that still runs this long after its cancellation is reported and cancelled again.
RECANCEL_INTERVAL = 5.0

# asyncio.wait_for is correct from this version on (see ``wait_for`` below).
_WAIT_FOR_IS_SAFE = sys.version_info >= (3, 12)


async def wait_for(awaitable: Awaitable[_T], timeout: float | None) -> _T:
    """``asyncio.wait_for`` that always passes a cancellation on.

    Before Python 3.12, ``asyncio.wait_for`` returns normally when its caller is cancelled in
    the same loop iteration in which the awaited future completes. The cancellation is lost,
    and a loop around the call runs forever: the task that was told to stop never does, and
    whoever awaits it hangs. This project supports Python 3.10, so every timeout in it goes
    through this function.
    """
    if timeout is None:
        return await awaitable
    if _WAIT_FOR_IS_SAFE:
        return await asyncio.wait_for(awaitable, timeout)
    return await _wait_for_compat(awaitable, timeout)


async def _wait_for_compat(awaitable: Awaitable[_T], timeout: float) -> _T:
    """The same contract on top of ``asyncio.wait``, which never swallows a cancellation."""
    inner: asyncio.Future[_T] = asyncio.ensure_future(awaitable)
    try:
        await asyncio.wait({inner}, timeout=max(timeout, 0.0))
    except asyncio.CancelledError:
        await _cancel_and_wait(inner)
        raise
    if not inner.done():
        # Nothing of the awaitable may still run once this function has returned.
        await _cancel_and_wait(inner)
        if inner.cancelled():
            raise asyncio.TimeoutError()
    return inner.result()


async def _cancel_and_wait(inner: asyncio.Future[Any]) -> None:
    inner.cancel()
    await asyncio.wait({inner})


class Teardown:
    """A cleanup that runs once and to its end, shared by everyone who asks for it.

    ``await teardown()`` starts the cleanup on the first call and waits for it on every
    call. A caller that is cancelled stops waiting while the cleanup carries on in a task of
    its own, so a cancellation never leaves a socket half closed or a process half stopped.
    A later caller waits for the same run and returns when everything is released.
    """

    def __init__(self, cleanup: Callable[[], Coroutine[Any, Any, None]], *, name: str) -> None:
        self._cleanup = cleanup
        self._name = name
        self._task: asyncio.Task[None] | None = None

    async def __call__(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._cleanup(), name=self._name)
        if self._task is asyncio.current_task():
            return  # the cleanup asked for itself, and it is already running
        await asyncio.shield(self._task)


class TaskSet:
    """A group of tasks with one owner."""

    def __init__(self, logger: logging.Logger) -> None:
        self._logger = logger
        self._tasks: set[asyncio.Task[Any]] = set()
        self._closed = False

    def spawn(self, coro: Coroutine[Any, Any, Any], *, name: str) -> asyncio.Task[Any]:
        """Start ``coro`` as a task owned by this set."""
        if self._closed:
            coro.close()
            raise RuntimeError(f"cannot spawn {name!r}: task set is closed")
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._on_done)
        return task

    def _on_done(self, task: asyncio.Task[Any]) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._logger.error("task %s failed", task.get_name(), exc_info=exc)

    async def close(self) -> None:
        """Cancel every task and wait for all of them to finish. Safe to call repeatedly.

        A task that is still running ``RECANCEL_INTERVAL`` seconds later is named in the log
        and cancelled again. Before Python 3.12 ``asyncio.wait_for`` can lose a cancellation
        (see ``wait_for`` above), and the libraries this project uses may call it. One lost
        cancellation must not hang whoever closes the set, and never without a trace.
        """
        self._closed = True
        current = asyncio.current_task()
        pending = {task for task in self._tasks if task is not current}
        while pending:
            for task in pending:
                task.cancel()
            _, pending = await asyncio.wait(pending, timeout=RECANCEL_INTERVAL)
            if pending:
                names = ", ".join(sorted(task.get_name() for task in pending))
                self._logger.warning(
                    "still running %g s after cancellation, cancelling again: %s",
                    RECANCEL_INTERVAL,
                    names,
                )

    def __len__(self) -> int:
        return len(self._tasks)
