"""Robot registration, control loss and motion through an in memory session."""

from __future__ import annotations

import asyncio
import logging
import random
import threading
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import Mock

import pytest

from common import teleop as t
from common.control import ControlChannel
from common.errors import ErrorCode
from common.protocol import (
    Error,
    HeartbeatAck,
    Message,
    PeerDescriptor,
    Register,
    Registered,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
)
from common.topics import Role, Topic
from robot.agent import RegistrationRejected, RobotAgent, retry_delay
from robot.config import BackoffPolicy, RobotConfig
from robot.jetbot import FakeJetBot
from robot.safety import WATCHDOG_NAME
from tests.harness import CloudEnd, HarnessSession, MemberHarness
from tests.helpers import ROBOT_ID, eventually

INTERVAL = 0.02
TTL = 0.6
# Longer than any jump of the shared fake clock, so only the lease expires in lease tests.
HEARTBEAT_TIMEOUT = 5.0
WAIT = 2.0
GRACE = 0.3
TOKEN = "mesh-test-token"


class GatedCloseChannel(ControlChannel):
    """A channel whose ``close`` returns only once the gate opens.

    This is the close handshake with a peer that no longer answers: it can take seconds.
    """

    def __init__(self, inner: ControlChannel, gate: asyncio.Event) -> None:
        self._inner = inner
        self._gate = gate

    async def send(self, message: Message) -> None:
        await self._inner.send(message)

    async def receive(self) -> Message:
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._gate.wait()
        await self._inner.close(code, reason)


def recording_backoff(attempts: list[int]) -> BackoffPolicy:
    """The test backoff, which also notes the attempt number of every delay it computes."""

    class Recording(BackoffPolicy):
        def delay(self, attempt: int, rng: random.Random) -> float:
            attempts.append(attempt)
            return super().delay(attempt, rng)

    return Recording(initial=0.01, maximum=0.02, jitter=0)


class Rig:
    def __init__(
        self,
        *,
        refuse: bool = False,
        backoff: BackoffPolicy | None = None,
        close_gate: asyncio.Event | None = None,
        **settings: Any,
    ) -> None:
        self.harness = MemberHarness(Role.ROBOT, command_ttl=TTL)
        self.harness.refuse_connections = refuse
        self.driver = FakeJetBot()
        self.now = 0.0
        self.wheels_at_connect: list[tuple[float, float]] = []
        self.connect_error: Exception | None = None  # raised once by the next connect
        self._close_gate = close_gate
        config = RobotConfig(
            ROBOT_ID,
            token=TOKEN,
            sensor_interval=0.05,
            register_timeout=0.4,
            duplicate_grace=GRACE,
            watchdog_tick=0.005,
            backoff=backoff or BackoffPolicy(initial=0.01, maximum=0.02, jitter=0),
            **settings,
        )
        self.agent = RobotAgent(
            config,
            transport=self.harness.transport,
            connect=self.connect,
            driver=self.driver,
            clock=lambda: self.now,
        )
        self.run = asyncio.create_task(self.agent.run())
        self.cloud: CloudEnd

    async def connect(self) -> ControlChannel:
        self.wheels_at_connect.append((self.driver.left_motor.value, self.driver.right_motor.value))
        if self.connect_error is not None:
            error, self.connect_error = self.connect_error, None
            raise error
        channel = await self.harness.connect()
        if self._close_gate is None:
            return channel
        return GatedCloseChannel(channel, self._close_gate)

    async def request(self) -> Register:
        self.cloud = await self.harness.accept()
        return await self.cloud.expect(Register)

    async def register(self) -> Register:
        request = await self.request()
        await self.cloud.send(Registered(ROBOT_ID, INTERVAL, HEARTBEAT_TIMEOUT))
        await self.agent.wait_registered(WAIT)
        return request

    async def session(self, *, activate: bool = True) -> HarnessSession:
        session = await self.harness.open_session(
            self.cloud, public_key=self.agent.public_key, activate=activate
        )
        if activate:
            await eventually(lambda: self.agent.guard.snapshot().armed)
        return session

    async def close(self) -> None:
        try:
            await self.agent.close()
            await asyncio.gather(self.run, return_exceptions=True)
        finally:
            await self.harness.close()


@asynccontextmanager
async def running(**options: Any) -> AsyncIterator[Rig]:
    rig = Rig(**options)
    try:
        yield rig
    finally:
        await rig.close()


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    async with running() as rig:
        await rig.register()
        yield rig


async def event(
    session: HarnessSession, name: str, *, role: Role = Role.USER, **fields: Any
) -> dict[str, Any]:
    def matching() -> list[dict[str, Any]]:
        return [
            msg
            for msg in session.inbox[role].events(Role.ROBOT)
            if msg.get("event") == name and all(msg.get(k) == v for k, v in fields.items())
        ]

    await eventually(lambda: bool(matching()), what=f"{name} {fields}")
    return matching()[0]


async def move(rig: Rig, session: HarnessSession) -> dict[str, Any]:
    epoch = rig.agent.guard.snapshot().epoch
    seq = await session.user.publish(Topic.COMMAND, {"command": "forward", "epoch": epoch})
    return await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)


async def test_registration_announces_identity_token_and_heartbeats() -> None:
    async with running() as rig:
        request = await rig.register()
        assert request == Register(ROBOT_ID, rig.agent.instance_id, rig.agent.public_key, TOKEN)
        assert uuid.UUID(hex=request.instance_id).version == 4
        assert rig.agent.driver is rig.driver
        await eventually(lambda: len(rig.cloud.heartbeats) >= 2)
        seqs = [beat.seq for beat in rig.cloud.heartbeats]
        assert seqs == list(range(1, len(seqs) + 1))


@pytest.mark.parametrize(
    "code", [ErrorCode.UNAUTHORIZED, ErrorCode.UNSUPPORTED_VERSION, ErrorCode.BAD_REQUEST]
)
async def test_fatal_registration_refusal_ends_run(code: ErrorCode) -> None:
    async with running() as rig:
        await rig.request()
        await rig.cloud.send(Error(code, "registration refused"))
        with pytest.raises(RegistrationRejected) as error:
            await asyncio.wait_for(rig.run, WAIT)
        assert (error.value.code, error.value.message) == (code, "registration refused")
        assert rig.harness.connect_attempts == 1
        assert not rig.agent.registered


async def test_duplicate_can_clear_within_grace_period() -> None:
    async with running() as rig:
        first = await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        assert await rig.register() == first


async def test_duplicate_becomes_fatal_after_grace_period() -> None:
    async with running() as rig:
        await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        await rig.request()
        rig.now += GRACE + INTERVAL
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "still busy"))
        with pytest.raises(RegistrationRejected) as error:
            await asyncio.wait_for(rig.run, WAIT)
        assert error.value.code == ErrorCode.DUPLICATE_ROBOT_ID
        assert rig.harness.connect_attempts == 2


@pytest.mark.parametrize(
    ("backoff", "grace_left", "expected"),
    [
        (0.5, 4.5, 0.5),  # early in the grace period the backoff decides
        (4.0, 1.5, 1.5),  # the last attempt happens when the period ends
        (4.0, 0.0, 4.0),  # the period is over: never a retry without a pause
        (4.0, -2.0, 4.0),
    ],
)
def test_the_wait_before_a_retry_never_passes_the_end_of_the_grace_period(
    backoff: float, grace_left: float, expected: float
) -> None:
    assert retry_delay(backoff, grace_left) == expected


async def test_a_duplicate_is_retried_when_the_grace_period_ends_whatever_the_backoff() -> None:
    slow = BackoffPolicy(initial=30.0, maximum=30.0, jitter=0)
    async with running(backoff=slow) as rig:
        await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        # The backoff alone would wait 30 s. The grace period of 0.3 s ends first.
        await asyncio.wait_for(rig.request(), WAIT)
        rig.now += GRACE
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "still busy"))
        with pytest.raises(RegistrationRejected) as error:
            await asyncio.wait_for(rig.run, WAIT)
        assert error.value.code == ErrorCode.DUPLICATE_ROBOT_ID
        assert rig.harness.connect_attempts == 2


async def test_refused_connection_retries_until_accepted() -> None:
    async with running(refuse=True) as rig:
        await eventually(lambda: rig.harness.connect_attempts >= 2)
        rig.harness.refuse_connections = False
        await rig.register()
        assert rig.agent.registered


@pytest.mark.parametrize(
    "reply",
    [
        Error(ErrorCode.INTERNAL_ERROR, "retry"),
        HeartbeatAck(1),
        None,
        Registered(ROBOT_ID, 0.0, TTL),
    ],
)
async def test_transient_registration_failures_retry(
    reply: Error | HeartbeatAck | Registered | None,
) -> None:
    async with running() as rig:
        first = await rig.request()
        if reply is not None:
            await rig.cloud.send(reply)
        assert await rig.register() == first


async def test_malformed_control_frame_and_cloud_error_leave_reader_running(rig: Rig) -> None:
    await rig.cloud.channel.send_raw("invalid")
    await rig.cloud.send(Error(ErrorCode.INTERNAL_ERROR, "test error"))
    session = await rig.session()
    assert (await move(rig, session))["state"] == t.STATE_MOVING
    assert rig.harness.connect_attempts == 1


async def test_missing_heartbeat_ack_reconnects_with_same_identity() -> None:
    async with running() as rig:
        first = await rig.request()
        rig.cloud.ack_heartbeats = False
        await rig.cloud.send(Registered(ROBOT_ID, INTERVAL, TTL))
        await eventually(lambda: bool(rig.cloud.heartbeats))
        rig.now += TTL
        assert await rig.register() == first
        assert rig.agent.guard.snapshot().epoch == 1


async def test_sensor_and_armed_status_reach_both_peers_only_after_activation(rig: Rig) -> None:
    session = await rig.session(activate=False)
    robot = rig.agent.session
    assert robot is not None
    await eventually(
        lambda: all(
            len(box.payloads(Topic.STATUS, Role.ROBOT)) >= 4 for box in session.inbox.values()
        )
    )
    assert robot.stats.sent[Topic.SENSOR] == 0
    await rig.cloud.send(SessionActive(session.session_id))
    for box in session.inbox.values():
        await eventually(lambda box=box: len(box.payloads(Topic.SENSOR, Role.ROBOT)) >= 2)
        samples = [msg for msg in box.messages if msg.topic is Topic.SENSOR]
        assert all(msg.payload == {"state": 25.5} for msg in samples)
        before_sample = box.messages[: box.messages.index(samples[0])]
        assert any(m.sender is Role.ROBOT and m.payload.get("armed") for m in before_sample)


async def test_forward_executes_and_stop_without_epoch_stops(rig: Rig) -> None:
    session = await rig.session()
    moved = await move(rig, session)
    assert moved["command"] == "forward"
    assert moved["state"] == t.STATE_MOVING
    assert moved["motors"] == {"left": 0.5, "right": 0.5}
    assert rig.driver.history[-1] == (t.FORWARD, 0.5, 0.5)
    seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
    stopped = await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)
    assert stopped["epoch"] == moved["epoch"]
    assert stopped["state"] == t.STATE_IDLE
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_unrenewed_lease_stops_motors_and_publishes_new_epoch(rig: Rig) -> None:
    session = await rig.session()
    moved = await move(rig, session)
    rig.now += TTL
    stopped = await event(session, t.EVENT_SAFETY_STOP, reason=t.STOP_LEASE_EXPIRED)
    assert stopped["epoch"] == moved["epoch"] + 1
    assert stopped["state"] == t.STATE_IDLE
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_renewals_keep_motors_moving_with_one_execution_event(rig: Rig) -> None:
    session = await rig.session()
    moved = await move(rig, session)
    robot = rig.agent.session
    assert robot is not None
    for count in range(2, 10):
        rig.now += TTL / 3
        await session.user.publish(Topic.COMMAND, {"command": "forward", "epoch": moved["epoch"]})
        await eventually(
            lambda count=count: robot.stats.received[Role.USER, Topic.COMMAND] == count
        )
        assert rig.agent.guard.snapshot().lease_remaining == pytest.approx(TTL)
    assert rig.now > 2 * TTL
    assert rig.driver.history == [(t.FORWARD, 0.5, 0.5)]
    # The stop event provides a delivery barrier for all preceding status events.
    seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
    await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)
    executions = [
        m
        for m in session.inbox[Role.USER].events(Role.ROBOT)
        if m["event"] == t.EVENT_COMMAND_EXECUTED and m["command"] == "forward"
    ]
    assert executions == [moved]


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ({"command": "backward", "epoch": 9}, t.REJECT_STALE_EPOCH),
        ({"command": "backward"}, t.REJECT_MISSING_EPOCH),
        ({"command": "jump"}, t.REJECT_INVALID_COMMAND),
        ({"command": "left", "speed": -1}, t.REJECT_INVALID_SPEED),
    ],
)
async def test_invalid_command_leaves_current_motion_unchanged(
    rig: Rig, payload: dict[str, Any], reason: str
) -> None:
    session = await rig.session()
    moved = await move(rig, session)
    seq = await session.user.publish(Topic.COMMAND, payload)
    rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq, reason=reason)
    assert rejected["detail"]
    assert rejected["motors"] == moved["motors"]
    assert rig.driver.history == [(t.FORWARD, 0.5, 0.5)]


async def test_before_activation_motion_is_rejected_and_stop_works(rig: Rig) -> None:
    session = await rig.session(activate=False)
    seq = await session.user.publish(Topic.COMMAND, {"command": "left", "epoch": 0})
    await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq, reason=t.REJECT_NOT_ARMED)
    seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
    await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)
    assert rig.driver.history == [(t.STOP, 0, 0)]


async def test_user_goodbye_stops_motors_and_fences_buffered_command(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = await rig.session()
    moved = await move(rig, session)
    publish_status = session.user.publish_status

    async def goodbye_with_late_command(**fields: Any) -> int:
        seq = await publish_status(**fields)
        if fields.get("state") == t.STATE_OFFLINE:
            await session.user.publish(Topic.COMMAND, {"command": "left", "epoch": moved["epoch"]})
        return seq

    monkeypatch.setattr(session.user, "publish_status", goodbye_with_late_command)
    await session.user.close()
    stopped = await event(session, t.EVENT_SAFETY_STOP, role=Role.PLAYER, reason=t.STOP_USER_LOST)
    assert stopped["epoch"] == moved["epoch"] + 1
    await event(session, t.EVENT_COMMAND_REJECTED, role=Role.PLAYER, reason=t.REJECT_STALE_EPOCH)
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_player_goodbye_keeps_current_motion(rig: Rig) -> None:
    session = await rig.session()
    await move(rig, session)
    await session.player.close()
    robot = rig.agent.session
    assert robot is not None
    await eventually(lambda: not robot.peer_alive(Role.PLAYER))
    assert rig.agent.guard.snapshot().moving


async def test_session_close_releases_node_and_allows_next_session(rig: Rig) -> None:
    session = await rig.session()
    await move(rig, session)
    robot = rig.agent.session
    assert robot is not None
    await rig.cloud.send(SessionClosed(session.session_id, "user_requested"))
    await eventually(lambda: rig.harness.network.node_count == 2)
    assert rig.agent.session is None
    assert rig.driver.history[-1] == (t.STOP, 0, 0)
    count = robot.stats.sent[Topic.SENSOR]
    new = await rig.session()
    assert new.session_id != session.session_id
    await eventually(lambda: len(new.inbox[Role.USER].payloads(Topic.SENSOR)) >= 2)
    assert robot.stats.sent[Topic.SENSOR] == count


async def test_control_loss_stops_motors_before_reconnecting(rig: Rig) -> None:
    session = await rig.session()
    await move(rig, session)
    await rig.cloud.close()
    request = await rig.register()
    assert request.instance_id == rig.agent.instance_id
    assert request.public_key == rig.agent.public_key
    events = session.inbox[Role.USER].events(Role.ROBOT)
    reasons = [msg["reason"] for msg in events if msg["event"] == t.EVENT_SAFETY_STOP]
    assert reasons == [t.STOP_CONTROL_LOST, t.STOP_SESSION_CLOSED]
    assert rig.wheels_at_connect == [(0, 0), (0, 0)]
    assert rig.agent.session is None


async def test_heartbeat_loss_disarms_the_guard_while_the_dead_link_is_still_closing() -> None:
    gate = asyncio.Event()
    async with running(close_gate=gate) as rig:
        try:
            await rig.register()
            session = await rig.session()
            await move(rig, session)
            rig.cloud.ack_heartbeats = False
            seen = len(rig.cloud.heartbeats)
            await eventually(lambda: len(rig.cloud.heartbeats) > seen)  # no ack is in flight
            rig.now += HEARTBEAT_TIMEOUT
            await eventually(lambda: not rig.agent.registered)

            # The close handshake with the silent cloud service is still running, and the
            # mesh still delivers commands. The guard itself refuses them.
            state = rig.agent.guard.snapshot()
            assert not state.armed
            assert not state.moving
            assert rig.driver.history[-1] == (t.STOP, 0, 0)
            command = {"command": "forward", "epoch": state.epoch}
            seq = await session.user.publish(Topic.COMMAND, command)
            rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq)
            assert rejected["reason"] == t.REJECT_NOT_ARMED
            assert rejected["armed"] is False  # the operator sees an honest status
            assert rig.driver.history[-1] == (t.STOP, 0, 0)
        finally:
            gate.set()


async def test_the_backoff_starts_over_only_after_a_connection_that_lasted() -> None:
    attempts: list[int] = []
    async with running(backoff=recording_backoff(attempts)) as rig:
        for _ in range(2):  # the cloud service registers the robot and drops it at once
            await rig.register()
            await rig.cloud.close()
        await rig.register()
        rig.now += 1.0  # this connection lasted longer than the longest delay
        await rig.cloud.close()
        await rig.register()
        assert attempts == [0, 1, 0]


async def test_an_unexpected_error_does_not_take_the_robot_off_the_network(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with running() as rig:
        await rig.register()
        rig.connect_error = RuntimeError("a bug that one connection triggers")
        with caplog.at_level(logging.ERROR, logger="robot.agent"):
            await rig.cloud.close()
            await rig.register()
        assert "control connection failed, reconnecting" in caplog.text
        assert rig.agent.registered
        assert rig.harness.connect_attempts == 2


async def test_a_lease_longer_than_the_robot_allows_is_refused() -> None:
    async with running(max_command_ttl=TTL / 2) as rig:
        await rig.register()
        transport = rig.harness.transport
        offer = SessionOffer(
            session_id="session-too-patient",
            robot_id=ROBOT_ID,
            role=Role.ROBOT.value,
            peers={
                role.value: PeerDescriptor(transport.new_identity().public_key, None)
                for role in (Role.USER, Role.PLAYER)
            },
            status_interval=0.05,
            handshake_interval=0.01,
            peer_timeout=0.3,
            command_ttl=TTL,
        )
        await rig.cloud.send(offer)
        failed = await rig.cloud.expect(SessionFailed)
        assert "exceeds this robot's limit" in failed.reason
        assert rig.agent.session is None
        assert not rig.agent.guard.snapshot().armed
        assert rig.harness.network.node_count == 0


async def test_a_stop_the_driver_refuses_is_reported_as_a_fault(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    session = await rig.session()
    await move(rig, session)
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
        rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq)
        assert rejected["reason"] == t.REJECT_DRIVER_ERROR
        assert rejected["state"] == t.STATE_MOVING  # nobody may believe the robot stands still
        assert rejected["fault"] == t.FAULT_STOP_FAILED

    def idle_without_fault() -> bool:
        latest = session.inbox[Role.USER].payloads(Topic.STATUS, Role.ROBOT)[-1]
        return latest["state"] == t.STATE_IDLE and "fault" not in latest

    await eventually(idle_without_fault)  # the watchdog's retry got through
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_concurrent_close_stops_motion_and_releases_agent_resources(rig: Rig) -> None:
    session = await rig.session()
    await move(rig, session)
    await asyncio.gather(rig.agent.close(), rig.agent.close())
    await asyncio.wait_for(rig.run, WAIT)
    assert not rig.agent.registered
    assert rig.agent.session is None
    assert rig.harness.network.node_count == 2
    assert all(th.name != WATCHDOG_NAME for th in threading.enumerate())
    assert rig.driver.left_motor.value == rig.driver.right_motor.value == 0
    assert not any(
        task.get_name() in {"robot-heartbeat", "robot-sensor", "robot-safety-status"}
        for task in asyncio.all_tasks()
    )
    await eventually(
        lambda: any(
            p["state"] == t.STATE_OFFLINE
            for p in session.inbox[Role.USER].payloads(Topic.STATUS, Role.ROBOT)
        )
    )


async def test_close_before_run_is_idempotent() -> None:
    harness = MemberHarness(Role.ROBOT)
    agent = RobotAgent(RobotConfig(ROBOT_ID), transport=harness.transport, connect=harness.connect)
    try:
        await agent.close()
        await agent.run()
        await agent.close()
        assert harness.connect_attempts == 0
    finally:
        await harness.close()
