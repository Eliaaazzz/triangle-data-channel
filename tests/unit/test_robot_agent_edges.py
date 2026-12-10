"""``RobotAgent`` at the edges of a control connection.

A second ``run``, a close that lands as a connection opens or while a dropped one still
closes, a heartbeat that cannot leave, a heartbeat timeout while a session ends, and a
repeated ``session_active``.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import pytest

from common.control import ControlChannel
from common.errors import ChannelClosed
from common.protocol import (
    Heartbeat,
    Message,
    PeerDescriptor,
    Register,
    Registered,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
)
from common.topics import Role
from robot.agent import RobotAgent
from robot.config import BackoffPolicy, RobotConfig
from robot.safety import WATCHDOG_NAME
from tests.harness import CloudEnd, MemberHarness
from tests.helpers import FAST, ROBOT_ID, GatedCloseTransport, eventually
from tests.unit.test_robot_agent import (
    CLOSE_WAIT,
    HEARTBEAT_TIMEOUT,
    INTERVAL,
    TTL,
    WAIT,
    Rig,
    running,
)

QUICK_BACKOFF = BackoffPolicy(initial=0.01, maximum=0.02, jitter=0)


class Wrapper(ControlChannel):
    """Passes everything to the channel inside. Subclasses change one operation."""

    def __init__(self, inner: ControlChannel) -> None:
        self._inner = inner

    async def send(self, message: Message) -> None:
        await self._inner.send(message)

    async def receive(self) -> Message:
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._inner.close(code, reason)


class HeldCloseChannel(Wrapper):
    """A channel whose close waits for ``release``: the handshake with a peer that is gone."""

    def __init__(self, inner: ControlChannel) -> None:
        super().__init__(inner)
        self.closing = asyncio.Event()  # set once close was called
        self.release = asyncio.Event()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closing.set()
        await self.release.wait()
        await self._inner.close(code, reason)


class HeartbeatFailsChannel(Wrapper):
    """A channel that closed under the robot: every heartbeat finds it gone."""

    async def send(self, message: Message) -> None:
        if isinstance(message, Heartbeat):
            raise ChannelClosed("the connection closed under the heartbeat")
        await self._inner.send(message)


def first_channel(make: Callable[[ControlChannel], Wrapper]) -> Callable[..., ControlChannel]:
    """A ``Rig.wrap_channel`` that wraps the first connection only. ``.made`` holds the wrapper."""
    made: list[Wrapper] = []

    def wrap(channel: ControlChannel) -> ControlChannel:
        if made:
            return channel
        made.append(make(channel))
        return made[0]

    wrap.made = made  # type: ignore[attr-defined]
    return wrap


def sensor_tasks() -> list[asyncio.Task]:
    return [task for task in asyncio.all_tasks() if task.get_name() == "robot-sensor"]


def another_offer(rig: Rig) -> SessionOffer:
    transport = rig.harness.transport
    return SessionOffer(
        session_id="session-while-one-runs",
        robot_id=ROBOT_ID,
        role=Role.ROBOT.value,
        peers={
            role.value: PeerDescriptor(transport.new_identity().public_key, None)
            for role in (Role.USER, Role.PLAYER)
        },
        status_interval=FAST.status_interval,
        handshake_interval=FAST.handshake_interval,
        peer_timeout=FAST.peer_timeout,
        command_ttl=TTL,
    )


# --------------------------------------------------------------------------------- run


async def test_a_second_run_of_a_running_agent_is_refused() -> None:
    async with running() as rig:
        await rig.register()
        with pytest.raises(RuntimeError, match="already running"):
            await rig.agent.run()
        beats = len(rig.cloud.heartbeats)
        await eventually(lambda: len(rig.cloud.heartbeats) > beats, what="the first run beats on")
        assert rig.agent.registered


# ------------------------------------------------------------------------------- close


async def test_a_close_that_lands_as_the_connection_opens_sends_no_registration() -> None:
    harness = MemberHarness(Role.ROBOT)
    dialing, answer = asyncio.Event(), asyncio.Event()

    async def connect() -> ControlChannel:
        dialing.set()
        await answer.wait()
        return await harness.connect()

    agent = RobotAgent(RobotConfig(ROBOT_ID), transport=harness.transport, connect=connect)
    run = asyncio.create_task(agent.run())
    try:
        await asyncio.wait_for(dialing.wait(), WAIT)
        answer.set()  # the connection opens in the next turn of the loop,
        closing = asyncio.create_task(agent.close())  # and the close comes right after it
        await asyncio.wait_for(closing, CLOSE_WAIT)
        await asyncio.wait_for(run, CLOSE_WAIT)
        cloud = await harness.accept()
        await asyncio.wait_for(cloud.closed.wait(), CLOSE_WAIT)  # the robot hung up
        assert cloud.pending() == []  # before it sent a register
        assert harness.connect_attempts == 1
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()


async def test_a_close_while_a_dropped_connection_closes_waits_for_it_and_dials_no_more() -> None:
    wrap = first_channel(HeldCloseChannel)
    async with running() as rig:
        rig.wrap_channel = wrap
        await rig.register()
        await rig.cloud.close()  # the cloud service drops the robot
        (held,) = wrap.made  # type: ignore[attr-defined]
        await asyncio.wait_for(held.closing.wait(), WAIT)  # the robot closes its end
        closing = asyncio.create_task(rig.agent.close())
        await asyncio.wait({closing}, timeout=0.05)
        assert not closing.done()  # close() waits for the connection to close
        held.release.set()
        await asyncio.wait_for(closing, CLOSE_WAIT)
        assert rig.run.done()
        assert rig.run.exception() is None  # run ended without an error
        assert rig.harness.connect_attempts == 1  # no new connection after the close
        assert all(thread.name != WATCHDOG_NAME for thread in threading.enumerate())


# --------------------------------------------------------------------------- heartbeats


async def test_a_heartbeat_that_cannot_be_sent_ends_the_connection_and_the_robot_redials(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with running() as rig:
        rig.wrap_channel = first_channel(HeartbeatFailsChannel)
        with caplog.at_level(logging.WARNING, logger="robot.agent"):
            first = await rig.register()
            assert await rig.register() == first  # the same robot on a new connection
        assert "heartbeat send failed: the connection closed under the heartbeat" in caplog.text
        assert rig.harness.connect_attempts == 2
        assert rig.agent.registered


@asynccontextmanager
async def robot_whose_nodes_close_at(
    gate: asyncio.Event, clock: Callable[[], float]
) -> AsyncIterator[tuple[RobotAgent, MemberHarness, GatedCloseTransport]]:
    """A running robot whose pub/sub nodes finish ``close`` only once ``gate`` is set."""
    harness = MemberHarness(Role.ROBOT, command_ttl=TTL)
    transport = GatedCloseTransport(harness.transport, gate)
    config = RobotConfig(ROBOT_ID, watchdog_tick=0.005, backoff=QUICK_BACKOFF)
    agent = RobotAgent(config, transport=transport, connect=harness.connect, clock=clock)
    run = asyncio.create_task(agent.run())
    try:
        yield agent, harness, transport
    finally:
        gate.set()
        await asyncio.wait_for(agent.close(), CLOSE_WAIT)
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()


async def registered(agent: RobotAgent, harness: MemberHarness) -> CloudEnd:
    cloud = await harness.accept()
    await cloud.expect(Register)
    await cloud.send(Registered(ROBOT_ID, INTERVAL, HEARTBEAT_TIMEOUT))
    await agent.wait_registered(WAIT)
    return cloud


async def test_a_heartbeat_timeout_while_a_session_ends_ends_the_reading_and_the_robot_redials(
    caplog: pytest.LogCaptureFixture,
) -> None:
    gate, now = asyncio.Event(), [0.0]
    async with robot_whose_nodes_close_at(gate, lambda: now[0]) as (agent, harness, transport):
        cloud = await registered(agent, harness)
        session = await harness.open_session(cloud, public_key=agent.public_key)
        # The robot reads session_closed and releases its node, which takes a while.
        await cloud.send(SessionClosed(session.session_id, "user_requested"))
        await asyncio.wait_for(transport.closing.wait(), WAIT)
        with caplog.at_level(logging.WARNING, logger="robot.agent"):
            now[0] += HEARTBEAT_TIMEOUT  # no acknowledgement for that long
            await eventually(lambda: not agent.registered, what="the heartbeat timeout")
            gate.set()
            again = await harness.accept()
            await again.expect(Register)
        assert "heartbeat acknowledgement timed out" in caplog.text
        # The reading ended once the session was released. It read nothing more from the
        # dead connection, so no error ended it.
        assert "control connection ended" not in caplog.text
        assert transport.closed_nodes == 1
        assert harness.connect_attempts == 2


async def test_a_heartbeat_that_wakes_during_the_shutdown_ends_and_closes_the_connection() -> None:
    gate = asyncio.Event()
    async with robot_whose_nodes_close_at(gate, lambda: 0.0) as (agent, harness, transport):
        cloud = await registered(agent, harness)
        await harness.open_session(cloud, public_key=agent.public_key)
        # The shutdown ends the registration at once and then waits for the session's node.
        closing = asyncio.create_task(agent.close())
        await asyncio.wait_for(transport.closing.wait(), WAIT)
        # The heartbeat wakes within one interval, finds the robot unregistered and closes the
        # connection itself. Without that check it would beat until the teardown cancels it.
        await asyncio.wait_for(cloud.closed.wait(), WAIT)
        assert not closing.done()  # the node is still closing
        gate.set()
        await asyncio.wait_for(closing, CLOSE_WAIT)


# ----------------------------------------------------------------------------- sessions


async def test_a_repeated_session_active_starts_no_second_sensor_stream() -> None:
    async with running() as rig:
        await rig.register()
        session = await rig.session()
        await eventually(lambda: len(sensor_tasks()) == 1, what="the sensor stream")
        await rig.cloud.send(SessionActive(session.session_id))
        # The robot refuses an offer while it has a session. The refusal shows that it has
        # handled the message before the offer.
        await rig.cloud.send(another_offer(rig))
        await rig.cloud.expect(SessionFailed)
        assert len(sensor_tasks()) == 1
        assert rig.agent.guard.snapshot().armed
