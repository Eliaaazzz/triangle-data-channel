"""``RobotAgent`` finishes its shutdown, however the task that runs it ends."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from typing import TypeVar

import pytest

from common.topics import Role
from robot import agent as agent_module
from robot.agent import RobotAgent
from robot.config import BackoffPolicy, RobotConfig
from robot.jetbot import FakeJetBot
from robot.safety import WATCHDOG_NAME
from tests.harness import MemberHarness
from tests.helpers import ROBOT_ID, eventually
from tests.unit.test_robot_agent import CLOSE_WAIT, Rig

T = TypeVar("T")


def _watchdog_alive() -> bool:
    """True while the thread of the safety watchdog is still running."""
    return any(th.name == WATCHDOG_NAME and th.is_alive() for th in threading.enumerate())


async def test_a_run_cancelled_before_the_guard_closes_still_closes_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ``run`` that is cancelled while the close of the guard is queued but not started still gets
    the guard closed, so the watchdog thread ends.
    """
    # ``queued`` is set when the agent hands the close of the guard to a thread. ``release`` lets
    # that hand off go on.
    queued, release = asyncio.Event(), asyncio.Event()
    to_thread = asyncio.to_thread

    async def not_picked_up_yet(func: Callable[..., T], /, *args: object) -> T:
        """Stand in for ``asyncio.to_thread``.

        Report that the call is queued and hold it back until the test releases it.
        """
        # The executor has not started the call: a cancellation now would drop it.
        queued.set()
        await release.wait()
        return await to_thread(func, *args)

    # Start a robot and let it register.
    rig = Rig()
    try:
        await rig.register()
        # Replace ``asyncio.to_thread`` with the held back stand in, then ask the agent to close.
        # The close of the guard waits in the queue.
        monkeypatch.setattr(asyncio, "to_thread", not_picked_up_yet)
        closing = asyncio.create_task(rig.agent.close())
        await asyncio.wait_for(queued.wait(), CLOSE_WAIT)
        # Cancel the task that runs the agent, as ``asyncio.run`` does when the program ends or a
        # second interrupt comes. Then let the queued close go.
        rig.run.cancel()  # asyncio.run ending, or a second interrupt
        await asyncio.sleep(0)
        release.set()
        # The close finishes and the watchdog thread is gone, so the guard was closed.
        await asyncio.wait_for(closing, CLOSE_WAIT)
        assert not _watchdog_alive()  # the guard closed: no repeated stop was skipped
    finally:
        rig.run.cancel()
        await asyncio.gather(rig.run, return_exceptions=True)
        await rig.harness.close()


class _FailsToClose(FakeJetBot):
    """A fake robot driver whose ``close`` does its normal work and then raises ``OSError``."""

    def close(self) -> None:
        """Close like the fake driver does, then fail like a broken motor bus."""
        super().close()
        raise OSError("bus fault")


async def test_a_driver_of_its_own_that_fails_to_close_ends_neither_close_nor_run(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A failure while the robot closes its own motor driver is logged, and it stops neither
    ``close`` nor ``run``.
    """
    # Give the agent a driver that fails on close, and a cloud service that refuses connections, so
    # the robot keeps dialing.
    monkeypatch.setattr(agent_module, "FakeJetBot", _FailsToClose)
    harness = MemberHarness(Role.ROBOT)
    harness.refuse_connections = True
    config = RobotConfig(ROBOT_ID, backoff=BackoffPolicy(initial=0.01, maximum=0.02, jitter=0))
    agent = RobotAgent(config, transport=harness.transport, connect=harness.connect)
    # Start the agent and wait for its first dial.
    run = asyncio.create_task(agent.run())
    try:
        await eventually(lambda: harness.connect_attempts >= 1, what="a first dial")
        # Close the agent. Both ``close`` and ``run`` finish, and the failure of the driver is
        # logged.
        await asyncio.wait_for(agent.close(), CLOSE_WAIT)
        await asyncio.wait_for(run, CLOSE_WAIT)  # ends without the driver's error
        assert "closing the motor driver failed" in caplog.text
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()
