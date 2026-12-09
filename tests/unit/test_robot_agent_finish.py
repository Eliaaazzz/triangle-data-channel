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
    return any(th.name == WATCHDOG_NAME and th.is_alive() for th in threading.enumerate())


async def test_a_run_cancelled_before_the_guard_closes_still_closes_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queued, release = asyncio.Event(), asyncio.Event()
    to_thread = asyncio.to_thread

    async def not_picked_up_yet(func: Callable[..., T], /, *args: object) -> T:
        # The executor has not started the call: a cancellation now would drop it.
        queued.set()
        await release.wait()
        return await to_thread(func, *args)

    rig = Rig()
    try:
        await rig.register()
        monkeypatch.setattr(asyncio, "to_thread", not_picked_up_yet)
        closing = asyncio.create_task(rig.agent.close())
        await asyncio.wait_for(queued.wait(), CLOSE_WAIT)
        rig.run.cancel()  # asyncio.run ending, or a second interrupt
        await asyncio.sleep(0)
        release.set()
        await asyncio.wait_for(closing, CLOSE_WAIT)
        assert not _watchdog_alive()  # the guard closed: no repeated stop was skipped
    finally:
        rig.run.cancel()
        await asyncio.gather(rig.run, return_exceptions=True)
        await rig.harness.close()


class _FailsToClose(FakeJetBot):
    def close(self) -> None:
        super().close()
        raise OSError("bus fault")


async def test_a_driver_of_its_own_that_fails_to_close_ends_neither_close_nor_run(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(agent_module, "FakeJetBot", _FailsToClose)
    harness = MemberHarness(Role.ROBOT)
    harness.refuse_connections = True
    config = RobotConfig(ROBOT_ID, backoff=BackoffPolicy(initial=0.01, maximum=0.02, jitter=0))
    agent = RobotAgent(config, transport=harness.transport, connect=harness.connect)
    run = asyncio.create_task(agent.run())
    try:
        await eventually(lambda: harness.connect_attempts >= 1, what="a first dial")
        await asyncio.wait_for(agent.close(), CLOSE_WAIT)
        await asyncio.wait_for(run, CLOSE_WAIT)  # ends without the driver's error
        assert "closing the motor driver failed" in caplog.text
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()
