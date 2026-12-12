"""``common.tasks``: task ownership, the timeout that never loses a cancellation, the cleanup
that a cancellation cannot interrupt, and the future that nothing awaits any more."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from common import tasks
from common.tasks import TaskSet, Teardown, abandon, wait_for
from tests.helpers import UnreadFailures

pytestmark = pytest.mark.unit

WaitFor = Callable[[Awaitable[Any], float], Awaitable[Any]]
# The public function picks the standard library where that is correct. The fallback is
# tested on every Python version, so it cannot rot on the versions that do not need it.
IMPLEMENTATIONS = [wait_for, tasks._wait_for_compat]


@pytest.fixture(params=IMPLEMENTATIONS, ids=["public", "fallback"])
def bounded(request: pytest.FixtureRequest) -> WaitFor:
    return request.param  # type: ignore[no-any-return]


async def test_the_result_is_returned(bounded: WaitFor) -> None:
    async def answer() -> int:
        await asyncio.sleep(0)
        return 42

    assert await bounded(answer(), 1.0) == 42


async def test_an_error_of_the_awaitable_is_raised(bounded: WaitFor) -> None:
    async def fail() -> None:
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await bounded(fail(), 1.0)


async def test_a_timeout_cancels_the_awaitable_and_waits_for_it(bounded: WaitFor) -> None:
    finished = asyncio.Event()

    async def slow() -> None:
        try:
            await asyncio.sleep(10)
        finally:
            finished.set()

    with pytest.raises(asyncio.TimeoutError):
        await bounded(slow(), 0.01)
    assert finished.is_set()  # nothing of the awaitable runs on after the timeout


async def test_an_awaitable_that_finishes_after_its_timeout_returns_what_it_finished_with(
    bounded: WaitFor,
) -> None:
    # The timeout cancels the awaitable, which handles the cancellation and returns a value.
    # Nothing of it runs any more, so the caller gets that value, as from asyncio.wait_for.
    async def finishes_in_its_cleanup() -> str:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            return "finished in its cleanup"
        return "finished"

    assert await bounded(finishes_in_its_cleanup(), 0.01) == "finished in its cleanup"


async def test_no_timeout_means_wait_forever() -> None:
    event = asyncio.Event()
    waiting = asyncio.create_task(wait_for(event.wait(), None))
    await asyncio.sleep(0.01)
    assert not waiting.done()
    event.set()
    assert await waiting is True


@pytest.mark.parametrize("set_first", [True, False], ids=["set then cancel", "cancel then set"])
async def test_a_cancellation_that_races_with_completion_is_never_lost(
    bounded: WaitFor, set_first: bool
) -> None:
    # The bug of asyncio.wait_for before Python 3.12: the event is set and the waiting task
    # cancelled in the same loop iteration, and the task carries on as if nobody cancelled it.
    event = asyncio.Event()
    rounds = 0

    async def loop_until_cancelled() -> None:
        nonlocal rounds
        while True:
            rounds += 1
            event.clear()
            with contextlib.suppress(asyncio.TimeoutError):
                await bounded(event.wait(), 0.05)

    task = asyncio.create_task(loop_until_cancelled())
    await asyncio.sleep(0.01)  # the task is now parked inside the wait
    if set_first:
        event.set()
        task.cancel()
    else:
        task.cancel()
        event.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(task), 1.0)
    assert rounds == 1


async def test_cancelling_the_caller_cancels_the_awaitable(bounded: WaitFor) -> None:
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def inner() -> None:
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    task = asyncio.ensure_future(bounded(inner(), 10.0))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled.is_set()


async def test_an_abandoned_future_is_cancelled_or_leaves_no_failure_unread(
    caplog: pytest.LogCaptureFixture,
) -> None:
    unread = UnreadFailures(caplog)
    loop = asyncio.get_running_loop()
    pending, failed, answered = loop.create_future(), loop.create_future(), loop.create_future()
    failed.set_exception(ValueError("nobody awaits this"))
    answered.set_result(42)
    abandon(pending)
    abandon(failed)
    abandon(answered)
    assert pending.cancelled()  # nothing can fail it later
    assert answered.result() == 42
    del pending, failed, answered
    assert await unread.collected() == []


async def test_a_task_set_cancels_and_awaits_its_tasks() -> None:
    owned = TaskSet(logging.getLogger("test.tasks"))
    stopped = asyncio.Event()

    async def worker() -> None:
        try:
            await asyncio.sleep(10)
        finally:
            stopped.set()

    owned.spawn(worker(), name="worker")
    await asyncio.sleep(0)
    assert len(owned) == 1
    await owned.close()
    assert stopped.is_set()
    assert len(owned) == 0
    await owned.close()  # idempotent


async def test_a_closed_task_set_refuses_new_tasks() -> None:
    owned = TaskSet(logging.getLogger("test.tasks"))
    await owned.close()

    async def worker() -> None:
        return None

    with pytest.raises(RuntimeError, match="closed"):
        owned.spawn(worker(), name="late")


async def test_a_failed_task_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    owned = TaskSet(logging.getLogger("test.tasks"))

    async def broken() -> None:
        raise ValueError("lost no more")

    with caplog.at_level(logging.ERROR, logger="test.tasks"):
        task = owned.spawn(broken(), name="broken")
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)
    assert "task broken failed" in caplog.text


async def test_a_task_that_outlives_its_cancellation_is_named_and_cancelled_again(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(tasks, "RECANCEL_INTERVAL", 0.05)
    owned = TaskSet(logging.getLogger("test.tasks"))
    cancellations = 0

    async def deaf() -> None:
        # What a lost cancellation looks like from outside: the first one has no effect.
        nonlocal cancellations
        while True:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancellations += 1
                if cancellations > 1:
                    raise

    owned.spawn(deaf(), name="deaf-task")
    await asyncio.sleep(0)
    with caplog.at_level(logging.WARNING, logger="test.tasks"):
        await asyncio.wait_for(owned.close(), 2.0)
    assert cancellations == 2
    assert "cancelling again: deaf-task" in caplog.text
    assert len(owned) == 0


# -------------------------------------------------------------------------------- teardown


class Cleanup:
    """A slow cleanup that counts its runs and can be held open by the test."""

    def __init__(self) -> None:
        self.runs = 0
        self.finished = False
        self.release = asyncio.Event()
        self.teardown = Teardown(self.run, name="test-cleanup")

    async def run(self) -> None:
        self.runs += 1
        await self.release.wait()
        self.finished = True


async def test_a_teardown_runs_once_for_every_caller() -> None:
    cleanup = Cleanup()
    callers = [asyncio.create_task(cleanup.teardown()) for _ in range(3)]
    await asyncio.sleep(0.01)
    assert cleanup.runs == 1
    assert not any(caller.done() for caller in callers)  # nobody returns before the end
    cleanup.release.set()
    await asyncio.gather(*callers)
    await cleanup.teardown()  # asking again later is harmless
    assert cleanup.runs == 1


async def test_a_cancelled_caller_does_not_interrupt_the_teardown() -> None:
    cleanup = Cleanup()
    impatient = asyncio.create_task(cleanup.teardown())
    await asyncio.sleep(0.01)
    impatient.cancel()
    with pytest.raises(asyncio.CancelledError):
        await impatient
    assert not cleanup.finished

    patient = asyncio.create_task(cleanup.teardown())
    await asyncio.sleep(0.01)
    assert not patient.done()  # it waits for the run the first caller began
    cleanup.release.set()
    await patient
    assert cleanup.finished
    assert cleanup.runs == 1


async def test_a_teardown_that_asks_for_itself_does_not_wait_for_itself() -> None:
    steps: list[str] = []

    async def cleanup() -> None:
        steps.append("begin")
        await teardown()  # for example a hook that closes its own owner
        steps.append("end")

    teardown = Teardown(cleanup, name="reentrant")
    await asyncio.wait_for(teardown(), 1.0)
    assert steps == ["begin", "end"]


async def test_every_caller_sees_the_error_of_a_failed_teardown() -> None:
    async def cleanup() -> None:
        raise OSError("device is gone")

    teardown = Teardown(cleanup, name="failing")
    for _ in range(2):
        with pytest.raises(OSError, match="device is gone"):
            await teardown()


async def test_a_teardown_cancelled_before_its_first_step_runs_on_the_next_call() -> None:
    """``asyncio.run`` cancels every task left at its end, a fresh cleanup task among them."""
    runs: list[str] = []

    async def cleanup() -> None:
        runs.append("ran")

    teardown = Teardown(cleanup, name="cleanup")
    first = asyncio.create_task(teardown())
    await asyncio.sleep(0)  # the caller has created the cleanup task, which has not run yet
    cleanup_task = next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup")
    cleanup_task.cancel()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert runs == []

    await asyncio.wait_for(teardown(), 1.0)
    assert runs == ["ran"]


async def test_callers_that_were_not_cancelled_restart_a_teardown_cancelled_early() -> None:
    """A caller that arrives after the cancellation but before it lands waits for a new run."""
    runs: list[str] = []

    async def cleanup() -> None:
        runs.append("ran")

    teardown = Teardown(cleanup, name="cleanup")
    first = asyncio.create_task(teardown())
    await asyncio.sleep(0)
    next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup").cancel()
    late = asyncio.create_task(teardown())
    await asyncio.wait_for(asyncio.gather(first, late), 1.0)
    assert runs == ["ran"]


async def test_a_teardown_cancelled_after_it_started_is_not_run_again() -> None:
    started = asyncio.Event()
    runs: list[str] = []

    async def cleanup() -> None:
        runs.append("started")
        started.set()
        await asyncio.Event().wait()

    teardown = Teardown(cleanup, name="cleanup")
    first = asyncio.create_task(teardown())
    await asyncio.wait_for(started.wait(), 1.0)
    next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup").cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(teardown(), 1.0)
    assert runs == ["started"]
