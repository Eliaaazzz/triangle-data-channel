"""Four rules for asyncio code that has to shut down cleanly.

- ``TaskSet``: every long lived component owns its background tasks. Closing the component
  cancels and awaits them, so nothing keeps running after ``close()`` returns and no
  exception is lost silently.
- ``wait_for``: a timeout that never loses a cancellation.
- ``Teardown``: a cleanup that a cancellation cannot interrupt halfway.
- ``abandon``: a future that nothing awaits any more leaves no failure that nobody read.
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
    """Cancel ``inner`` and wait until it has ended.

    Its result or error stays in ``inner`` for the caller to read.
    """
    inner.cancel()
    await asyncio.wait({inner})


def abandon(future: asyncio.Future[Any]) -> None:
    """Let go of a future that nothing awaits any more, or of a task that has ended.

    A pending future is cancelled, so nothing can fail it later. A failure that it already
    holds is read here. asyncio logs a failure that nobody read when it collects the future.
    """
    if not future.cancel() and not future.cancelled():
        future.exception()


class Teardown:
    """A cleanup that runs once and to its end, shared by everyone who asks for it.

    ``await teardown()`` starts the cleanup on the first call and waits for it on every
    call. A caller that is cancelled stops waiting while the cleanup carries on in a task of
    its own, so a cancellation never leaves a socket half closed or a process half stopped.
    A later caller waits for the same run and returns when everything is released.

    A run cancelled before its first step (``asyncio.run`` cancels every task left at its
    end) released nothing, so a caller that was not cancelled itself starts a new one, and
    so does the next call. A run cancelled after its first step is not repeated, because
    half of it already happened: every caller then gets the ``CancelledError``.
    """

    def __init__(self, cleanup: Callable[[], Coroutine[Any, Any, None]], *, name: str) -> None:
        """Hold ``cleanup`` until the first call starts it in a task named ``name``."""
        self._cleanup = cleanup
        self._name = name
        self._task: asyncio.Task[None] | None = None
        self._begun: asyncio.Task[Any] | None = None  # the run that took its first step

    async def _run(self) -> None:
        """Mark this task as the run that began, then run the cleanup.

        A run cancelled before this point released nothing.
        """
        self._begun = asyncio.current_task()
        await self._cleanup()

    def _never_ran(self, task: asyncio.Task[None]) -> bool:
        """True if ``task`` was cancelled before its first step, so it released nothing."""
        return task.cancelled() and task is not self._begun

    async def __call__(self) -> None:
        """Wait for the one run of the cleanup, and start it if there is none.

        A run cancelled before its first step does not count. Raise what the cleanup raised.
        """
        while True:
            task = self._task
            if task is None or self._never_ran(task):
                task = self._task = asyncio.create_task(self._run(), name=self._name)
            if task is asyncio.current_task():
                return  # the cleanup asked for itself, and it is already running
            # asyncio.wait raises only when this caller is cancelled and leaves the task alone.
            await asyncio.wait({task})
            if not self._never_ran(task):
                return task.result()  # the cleanup's own error, if it failed


class TaskSet:
    """A group of tasks with one owner."""

    def __init__(self, logger: logging.Logger) -> None:
        """Start an empty, open set that logs its tasks' failures to ``logger``."""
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
        """Forget a finished task, and log its exception if it raised one.

        A cancelled task logs nothing.
        """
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
        # From now on ``spawn`` refuses new tasks.
        self._closed = True
        # A task of this set that closes the set does not wait for itself.
        current = asyncio.current_task()
        pending = {task for task in self._tasks if task is not current}
        # Cancel and wait. Tasks still running after ``RECANCEL_INTERVAL`` are named in the log and
        # cancelled again, until none is left.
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
        """The number of tasks that have not finished yet."""
        return len(self._tasks)
