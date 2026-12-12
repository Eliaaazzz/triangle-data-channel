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
    """Each implementation of ``wait_for``: the public function and the fallback that Python
    versions before 3.12 use.
    """
    return request.param  # type: ignore[no-any-return]


async def test_the_result_is_returned(bounded: WaitFor) -> None:
    """A call that ends in time returns the result of the awaitable."""

    async def answer() -> int:
        """Return 42 after one turn of the event loop."""
        await asyncio.sleep(0)
        return 42

    assert await bounded(answer(), 1.0) == 42


async def test_an_error_of_the_awaitable_is_raised(bounded: WaitFor) -> None:
    """An error of the awaitable is raised to the caller."""

    async def fail() -> None:
        """Raise a ``ValueError``."""
        raise ValueError("boom")

    with pytest.raises(ValueError, match="boom"):
        await bounded(fail(), 1.0)


async def test_a_timeout_cancels_the_awaitable_and_waits_for_it(bounded: WaitFor) -> None:
    """A timeout cancels the awaitable and waits until it has finished its cleanup."""
    finished = asyncio.Event()

    async def slow() -> None:
        """Sleep for a long time and record that its cleanup ran."""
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
    """An awaitable that handles its cancellation and returns a value gives that value to the
    caller, as ``asyncio.wait_for`` does.
    """

    # The timeout cancels the awaitable, which handles the cancellation and returns a value.
    # Nothing of it runs any more, so the caller gets that value, as from asyncio.wait_for.
    async def finishes_in_its_cleanup() -> str:
        """Return a value from its cleanup when it is cancelled."""
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            return "finished in its cleanup"
        return "finished"

    assert await bounded(finishes_in_its_cleanup(), 0.01) == "finished in its cleanup"


async def test_no_timeout_means_wait_forever() -> None:
    """With no timeout the call waits until the awaitable ends."""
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
    """A cancellation that arrives in the loop iteration in which the awaited event is set is never
    lost.
    """
    # The bug of asyncio.wait_for before Python 3.12: the event is set and the waiting task
    # cancelled in the same loop iteration, and the task carries on as if nobody cancelled it.
    event = asyncio.Event()
    rounds = 0

    async def loop_until_cancelled() -> None:
        """Wait for the event with a timeout, round after round,
        until a cancellation ends the loop.
        """
        nonlocal rounds
        while True:
            rounds += 1
            event.clear()
            with contextlib.suppress(asyncio.TimeoutError):
                await bounded(event.wait(), 0.05)

    task = asyncio.create_task(loop_until_cancelled())
    await asyncio.sleep(0.01)  # the task is now parked inside the wait
    # Set the event and cancel the task in the same loop iteration, in the order of this case.
    if set_first:
        event.set()
        task.cancel()
    else:
        task.cancel()
        event.set()
    # The task ended with the cancellation after one round, so it did not loop on.
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(asyncio.shield(task), 1.0)
    assert rounds == 1


async def test_cancelling_the_caller_cancels_the_awaitable(bounded: WaitFor) -> None:
    """Cancelling the caller cancels the awaitable too."""
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def inner() -> None:
        """Report that it started, sleep, and report the cancellation when it comes."""
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    # Run the bounded call in a task, and wait until the awaitable is running.
    task = asyncio.ensure_future(bounded(inner(), 10.0))
    await started.wait()
    # Cancel the caller. The cancellation reaches the awaitable.
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert cancelled.is_set()


async def test_an_abandoned_future_is_cancelled_or_leaves_no_failure_unread(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An abandoned future is cancelled, or its failure is read, so asyncio never logs an unread
    failure for it.
    """
    unread = UnreadFailures(caplog)
    loop = asyncio.get_running_loop()
    # A pending future, a failed one and a completed one.
    pending, failed, answered = loop.create_future(), loop.create_future(), loop.create_future()
    failed.set_exception(ValueError("nobody awaits this"))
    answered.set_result(42)
    # Abandon all three.
    abandon(pending)
    abandon(failed)
    abandon(answered)
    assert pending.cancelled()  # nothing can fail it later
    assert answered.result() == 42
    # Drop the references and collect the garbage. asyncio must not log a failure as never
    # retrieved.
    del pending, failed, answered
    assert await unread.collected() == []


async def test_a_task_set_cancels_and_awaits_its_tasks() -> None:
    """A task set cancels its tasks and waits for them when it closes, and closing it twice is
    harmless.
    """
    owned = TaskSet(logging.getLogger("test.tasks"))
    stopped = asyncio.Event()

    async def worker() -> None:
        """Sleep for a long time and record that its cleanup ran."""
        try:
            await asyncio.sleep(10)
        finally:
            stopped.set()

    # Spawn a worker and let it start.
    owned.spawn(worker(), name="worker")
    await asyncio.sleep(0)
    assert len(owned) == 1
    # Closing the set cancels the worker and waits for its cleanup.
    await owned.close()
    assert stopped.is_set()
    assert len(owned) == 0
    await owned.close()  # idempotent


async def test_a_closed_task_set_refuses_new_tasks() -> None:
    """A closed task set refuses new tasks."""
    owned = TaskSet(logging.getLogger("test.tasks"))
    await owned.close()

    async def worker() -> None:
        """A task that does nothing."""
        return None

    with pytest.raises(RuntimeError, match="closed"):
        owned.spawn(worker(), name="late")


async def test_a_failed_task_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """A task that fails is logged as an error with its name."""
    owned = TaskSet(logging.getLogger("test.tasks"))

    async def broken() -> None:
        """Raise a ``ValueError``."""
        raise ValueError("lost no more")

    with caplog.at_level(logging.ERROR, logger="test.tasks"):
        task = owned.spawn(broken(), name="broken")
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)
    assert "task broken failed" in caplog.text


async def test_a_task_that_outlives_its_cancellation_is_named_and_cancelled_again(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A task that is still running after its cancellation is named in a warning and cancelled
    again, so closing the set cannot hang.
    """
    # Shorten the wait before the second cancellation.
    monkeypatch.setattr(tasks, "RECANCEL_INTERVAL", 0.05)
    owned = TaskSet(logging.getLogger("test.tasks"))
    cancellations = 0

    async def deaf() -> None:
        """Ignore the first cancellation and give in to the second."""
        # What a lost cancellation looks like from outside: the first one has no effect.
        nonlocal cancellations
        while True:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancellations += 1
                if cancellations > 1:
                    raise

    # Spawn a task that ignores its first cancellation.
    owned.spawn(deaf(), name="deaf-task")
    await asyncio.sleep(0)
    # Close the set. It names the stubborn task in a warning and cancels it a second time.
    with caplog.at_level(logging.WARNING, logger="test.tasks"):
        await asyncio.wait_for(owned.close(), 2.0)
    # The task saw two cancellations, and the set is empty.
    assert cancellations == 2
    assert "cancelling again: deaf-task" in caplog.text
    assert len(owned) == 0


# -------------------------------------------------------------------------------- teardown


class Cleanup:
    """A slow cleanup that counts its runs and can be held open by the test."""

    def __init__(self) -> None:
        """Create the cleanup with a run counter, a gate and the teardown that runs it."""
        self.runs = 0
        self.finished = False
        self.release = asyncio.Event()
        self.teardown = Teardown(self.run, name="test-cleanup")

    async def run(self) -> None:
        """Count the run, wait until the test releases it, then mark it finished."""
        self.runs += 1
        await self.release.wait()
        self.finished = True


async def test_a_teardown_runs_once_for_every_caller() -> None:
    """A teardown runs once however many callers ask, and every caller waits until it ends."""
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
    """A caller that is cancelled does not interrupt the teardown, and a later caller waits for the
    run that is under way.
    """
    cleanup = Cleanup()
    # The first caller starts the teardown and then gives up.
    impatient = asyncio.create_task(cleanup.teardown())
    await asyncio.sleep(0.01)
    impatient.cancel()
    with pytest.raises(asyncio.CancelledError):
        await impatient
    assert not cleanup.finished

    # A second caller waits for the run that the first caller began.
    patient = asyncio.create_task(cleanup.teardown())
    await asyncio.sleep(0.01)
    assert not patient.done()  # it waits for the run the first caller began
    # Let the cleanup finish. It ran once, to its end.
    cleanup.release.set()
    await patient
    assert cleanup.finished
    assert cleanup.runs == 1


async def test_a_teardown_that_asks_for_itself_does_not_wait_for_itself() -> None:
    """A teardown that asks for itself from inside its own cleanup does not wait for itself."""
    steps: list[str] = []

    async def cleanup() -> None:
        """Ask for the teardown again from inside the cleanup, as a hook that closes its own owner
        does.
        """
        steps.append("begin")
        await teardown()  # for example a hook that closes its own owner
        steps.append("end")

    teardown = Teardown(cleanup, name="reentrant")
    await asyncio.wait_for(teardown(), 1.0)
    assert steps == ["begin", "end"]


async def test_every_caller_sees_the_error_of_a_failed_teardown() -> None:
    """Every caller sees the error of a teardown that failed."""

    async def cleanup() -> None:
        """Fail like a device that is gone."""
        raise OSError("device is gone")

    teardown = Teardown(cleanup, name="failing")
    for _ in range(2):
        with pytest.raises(OSError, match="device is gone"):
            await teardown()


async def test_a_teardown_cancelled_before_its_first_step_runs_on_the_next_call() -> None:
    """``asyncio.run`` cancels every task left at its end, a fresh cleanup task among them."""
    runs: list[str] = []

    async def cleanup() -> None:
        """Record that the cleanup ran."""
        runs.append("ran")

    teardown = Teardown(cleanup, name="cleanup")
    # Start the teardown, then cancel both its caller and its fresh cleanup task before the cleanup
    # takes its first step.
    first = asyncio.create_task(teardown())
    await asyncio.sleep(0)  # the caller has created the cleanup task, which has not run yet
    cleanup_task = next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup")
    cleanup_task.cancel()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert runs == []

    # The next call starts a new cleanup, and this one runs.
    await asyncio.wait_for(teardown(), 1.0)
    assert runs == ["ran"]


async def test_callers_that_were_not_cancelled_restart_a_teardown_cancelled_early() -> None:
    """A caller that arrives after the cancellation but before it lands waits for a new run."""
    runs: list[str] = []

    async def cleanup() -> None:
        """Record that the cleanup ran."""
        runs.append("ran")

    teardown = Teardown(cleanup, name="cleanup")
    first = asyncio.create_task(teardown())
    await asyncio.sleep(0)
    next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup").cancel()
    late = asyncio.create_task(teardown())
    await asyncio.wait_for(asyncio.gather(first, late), 1.0)
    assert runs == ["ran"]


async def test_a_teardown_cancelled_after_it_started_is_not_run_again() -> None:
    """A teardown cancelled after its cleanup began is not run again, and every caller gets the
    cancellation.
    """
    started = asyncio.Event()
    runs: list[str] = []

    async def cleanup() -> None:
        """Record the start, tell the test, then wait forever."""
        runs.append("started")
        started.set()
        await asyncio.Event().wait()

    teardown = Teardown(cleanup, name="cleanup")
    # Start the teardown and wait until its cleanup has taken its first step.
    first = asyncio.create_task(teardown())
    await asyncio.wait_for(started.wait(), 1.0)
    # Cancel the cleanup task. The first caller sees the cancellation.
    next(t for t in asyncio.all_tasks() if t.get_name() == "cleanup").cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    # A later caller sees the same cancellation, and the cleanup does not run again.
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(teardown(), 1.0)
    assert runs == ["started"]
