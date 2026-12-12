"""Robot registration, control loss and motion through an in memory session."""

from __future__ import annotations

import asyncio
import logging
import random
import threading
import uuid
from collections.abc import AsyncIterator, Callable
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
    SessionReady,
)
from common.topics import Role, Topic
from robot.agent import DuplicateGrace, RegistrationRejected, RobotAgent
from robot.config import BackoffPolicy, RobotConfig
from robot.jetbot import FakeJetBot
from robot.safety import WATCHDOG_NAME
from robot.sensor import Sensor
from tests.harness import CloudEnd, HarnessSession, MemberHarness
from tests.helpers import FAST, ROBOT_ID, eventually

INTERVAL = 0.02
TTL = 0.6
# Longer than any jump of the shared fake clock, so only the lease expires in lease tests.
HEARTBEAT_TIMEOUT = 5.0
WAIT = 2.0
# The bound of a close that the test expects to finish. A slow CI machine needs the margin.
CLOSE_WAIT = 5.0
GRACE = 0.3
TOKEN = "mesh-test-token"


class GatedCloseChannel(ControlChannel):
    """A channel whose ``close`` returns only once the gate opens.

    This is the close handshake with a peer that no longer answers: it can take seconds.
    """

    def __init__(self, inner: ControlChannel, gate: asyncio.Event) -> None:
        """Wrap ``inner`` so that ``close`` waits for ``gate``."""
        self._inner = inner
        self._gate = gate

    async def send(self, message: Message) -> None:
        """Pass the message on to the wrapped channel."""
        await self._inner.send(message)

    async def receive(self) -> Message:
        """Return the next message from the wrapped channel."""
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Wait for the gate to open, then close the wrapped channel."""
        await self._gate.wait()
        await self._inner.close(code, reason)


class BlockedSendChannel(ControlChannel):
    """A channel on which one kind of message never gets out: the peer has stopped reading."""

    def __init__(self, inner: ControlChannel, kind: type[Message], stalled: asyncio.Event) -> None:
        """Wrap ``inner``.

        Messages of the type ``kind`` are held forever, and ``stalled`` is set when the first one is
        held.
        """
        self._inner = inner
        self._kind = kind
        self._stalled = stalled

    async def send(self, message: Message) -> None:
        """Hold a message of the blocked type forever and set ``stalled``.

        Pass any other message on.
        """
        if isinstance(message, self._kind):
            self._stalled.set()
            await asyncio.Event().wait()
        await self._inner.send(message)

    async def receive(self) -> Message:
        """Return the next message from the wrapped channel."""
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the wrapped channel."""
        await self._inner.close(code, reason)


def recording_backoff(attempts: list[int]) -> BackoffPolicy:
    """The test backoff, which also notes the attempt number of every delay it computes."""

    class Recording(BackoffPolicy):
        """A backoff policy that records the attempt number of every delay it computes."""

        def delay(self, attempt: int, rng: random.Random) -> float:
            """Record the attempt number, then return the usual delay."""
            attempts.append(attempt)
            return super().delay(attempt, rng)

    return Recording(initial=0.01, maximum=0.02, jitter=0)


class Rig:
    """The robot agent under test, running as a task, with a stand in for the cloud service and for
    the two other session members.
    """

    def __init__(
        self,
        *,
        refuse: bool = False,
        backoff: BackoffPolicy | None = None,
        close_gate: asyncio.Event | None = None,
        stall: type[Message] | None = None,
        sensor: Sensor | None = None,
        **settings: Any,
    ) -> None:
        """Build the agent on a harness and start it.

        The options choose refused connections, a backoff, a gate for the close, a type of message
        to stall, a sensor and other robot settings.
        """
        # The harness plays the cloud service and the two other session members.
        self.harness = MemberHarness(Role.ROBOT, command_ttl=TTL)
        self.stalled = asyncio.Event()  # set once a message of the kind ``stall`` is held back
        self._stall = stall
        self.harness.refuse_connections = refuse
        # The motors are a fake driver. The agent reads its time from ``now``, which tests advance
        # by hand.
        self.driver = FakeJetBot()
        self.now = 0.0
        self.wheels_at_connect: list[tuple[float, float]] = []
        self.connect_error: Exception | None = None  # raised once by the next connect
        # Wraps every channel the agent gets. Set it before the first await of the test.
        self.wrap_channel: Callable[[ControlChannel], ControlChannel] | None = None
        self.close_wait = CLOSE_WAIT  # how long close() lets the agent take before it fails
        self._close_gate = close_gate
        # Short timings keep each test fast.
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
        # Build the agent on the in memory transport and start it as a background task.
        self.agent = RobotAgent(
            config,
            transport=self.harness.transport,
            connect=self.connect,
            driver=self.driver,
            sensor=sensor,
            clock=lambda: self.now,
        )
        self.run = asyncio.create_task(self.agent.run())
        self.cloud: CloudEnd

    async def connect(self) -> ControlChannel:
        """Open a control connection for the agent.

        Record the wheel speeds at that moment, fail once if ``connect_error`` is set, and wrap the
        channel when the test asked for a stalled send, a gated close or its own wrapper.
        """
        self.wheels_at_connect.append((self.driver.left_motor.value, self.driver.right_motor.value))
        if self.connect_error is not None:
            error, self.connect_error = self.connect_error, None
            raise error
        channel = await self.harness.connect()
        if self._stall is not None:
            channel = BlockedSendChannel(channel, self._stall, self.stalled)
        elif self._close_gate is not None:
            channel = GatedCloseChannel(channel, self._close_gate)
        if self.wrap_channel is not None:
            channel = self.wrap_channel(channel)
        return channel

    async def request(self) -> Register:
        """Accept the next control connection of the agent and return the ``Register`` it sends."""
        self.cloud = await self.harness.accept()
        return await self.cloud.expect(Register)

    async def register(self) -> Register:
        """Accept a connection, answer the registration as the cloud service would, and wait until
        the agent counts as registered. Return the request.
        """
        request = await self.request()
        await self.cloud.send(Registered(ROBOT_ID, INTERVAL, HEARTBEAT_TIMEOUT))
        await self.agent.wait_registered(WAIT)
        return request

    async def session(self, *, activate: bool = True) -> HarnessSession:
        """Run the session handshake with the agent.

        With ``activate``, wait until its guard is armed.
        """
        session = await self.harness.open_session(
            self.cloud, public_key=self.agent.public_key, activate=activate
        )
        if activate:
            await eventually(lambda: self.agent.guard.snapshot().armed)
        return session

    async def close(self) -> None:
        """Close the agent within ``close_wait`` seconds. A close that hangs fails the test."""
        try:
            try:
                await asyncio.wait_for(self.agent.close(), self.close_wait)
            except asyncio.TimeoutError:
                await self._abandon_run()
                raise AssertionError(
                    f"RobotAgent.close() did not return within {self.close_wait:g} s"
                ) from None
            await asyncio.gather(self.run, return_exceptions=True)
        finally:
            await self.harness.close()

    async def _abandon_run(self) -> None:
        """Cancel the task that runs the agent, so the failed test leaves nothing running."""
        self.run.cancel()
        await asyncio.wait({self.run}, timeout=self.close_wait)
        if self.run.done():
            await asyncio.gather(self.run, return_exceptions=True)  # retrieves its outcome


@asynccontextmanager
async def running(**options: Any) -> AsyncIterator[Rig]:
    """Run a ``Rig`` for the body of an ``async with`` block, and close it at the end."""
    rig = Rig(**options)
    try:
        yield rig
    finally:
        await rig.close()


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    """A registered robot agent, closed after the test."""
    async with running() as rig:
        await rig.register()
        yield rig


async def event(
    session: HarnessSession, name: str, *, role: Role = Role.USER, **fields: Any
) -> dict[str, Any]:
    """Wait until the robot reports a status event of this name with these field values to the
    member that plays ``role``, and return it.
    """

    def matching() -> list[dict[str, Any]]:
        """Return the status events of the robot, as that member received them, that have this name
        and these field values.
        """
        return [
            msg
            for msg in session.inbox[role].events(Role.ROBOT)
            if msg.get("event") == name and all(msg.get(k) == v for k, v in fields.items())
        ]

    await eventually(lambda: bool(matching()), what=f"{name} {fields}")
    return matching()[0]


async def move(rig: Rig, session: HarnessSession) -> dict[str, Any]:
    """Send a forward command with the current epoch and return the event that reports it was
    executed.
    """
    epoch = rig.agent.guard.snapshot().epoch
    seq = await session.user.publish(Topic.COMMAND, {"command": "forward", "epoch": epoch})
    return await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)


async def test_registration_announces_identity_token_and_heartbeats() -> None:
    """Registration announces the robot id, a random instance id, the key and the token, and the
    robot then sends heartbeats numbered from 1.
    """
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
    """A refusal that cannot be cured (unauthorized, unsupported version, bad request) ends the run
    with ``RegistrationRejected`` after one connection attempt.
    """
    async with running() as rig:
        await rig.request()
        await rig.cloud.send(Error(code, "registration refused"))
        with pytest.raises(RegistrationRejected) as error:
            await asyncio.wait_for(rig.run, WAIT)
        assert (error.value.code, error.value.message) == (code, "registration refused")
        assert rig.harness.connect_attempts == 1
        assert not rig.agent.registered


async def test_duplicate_can_clear_within_grace_period() -> None:
    """A duplicate id refusal that clears within the grace period is retried, and the robot
    registers with the same request.
    """
    async with running() as rig:
        first = await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        assert await rig.register() == first


async def test_duplicate_becomes_fatal_after_grace_period() -> None:
    """A duplicate id refusal that lasts past the grace period ends the run with
    ``RegistrationRejected``.
    """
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


class Clock:
    """A clock that the test moves by hand."""

    def __init__(self) -> None:
        """Start at 100 seconds."""
        self.now = 100.0

    def __call__(self) -> float:
        """Return the current fake time."""
        return self.now


def test_early_in_the_grace_period_the_backoff_decides_the_wait() -> None:
    """Early in the grace period the first refusal is not
    final, and the wait follows the backoff.
    """
    clock = Clock()
    grace = DuplicateGrace(5.0, clock)
    assert grace.refused() is False
    assert grace.delay(0.5) == 0.5
    clock.now += 0.5
    assert grace.refused() is False


def test_the_attempt_that_decides_lands_on_the_end_of_the_grace_period() -> None:
    """The attempt that decides is timed to land on the end of the grace period, and its refusal is
    final even if the timer fired a little early.
    """
    clock = Clock()
    grace = DuplicateGrace(5.0, clock)
    grace.refused()
    clock.now += 3.5
    assert grace.refused() is False
    assert grace.delay(4.0) == 1.5  # the backoff alone would pass the end by 2.5 s
    # A timer may fire a few milliseconds early. The refusal of this attempt is final anyway.
    clock.now += 1.49
    assert grace.refused() is True


def test_a_period_that_ended_while_the_connection_was_closed_is_decided_at_once() -> None:
    """A grace period that ended while the connection was closing is decided at once: no wait, and
    the next refusal is final.
    """
    clock = Clock()
    grace = DuplicateGrace(5.0, clock)
    grace.refused()
    clock.now += 4.99
    assert grace.refused() is False  # refused just before the end
    clock.now += 0.05  # closing the connection took the robot past it
    assert grace.delay(4.0) == 0.0
    assert grace.refused() is True


def test_an_attempt_that_got_no_answer_waits_the_plain_backoff() -> None:
    """An attempt that got no answer waits the plain backoff, however long ago the period ended, and
    the next refusal is final.
    """
    clock = Clock()
    grace = DuplicateGrace(5.0, clock)
    grace.refused()
    assert grace.delay(0.5) == 0.5
    clock.now += 60.0  # the cloud service went away, and every attempt since failed
    assert grace.delay(4.0) == 4.0  # never a redial without a pause
    assert grace.delay(8.0) == 8.0
    assert grace.refused() is True  # the id is still taken long after the period


def test_a_registration_starts_the_grace_period_afresh() -> None:
    """A successful registration clears the refusals, so a
    later refusal starts a new grace period.
    """
    clock = Clock()
    grace = DuplicateGrace(5.0, clock)
    grace.refused()
    clock.now += 4.0
    grace.registered()
    clock.now += 60.0
    assert grace.refused() is False
    assert grace.delay(0.5) == 0.5


async def test_a_duplicate_is_decided_when_the_grace_period_ends_whatever_the_backoff() -> None:
    """The decisive attempt is made when the grace period ends, even when the backoff alone would
    wait much longer.
    """
    slow = BackoffPolicy(initial=30.0, maximum=30.0, jitter=0)
    async with running(backoff=slow) as rig:
        await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        # The backoff alone would wait 30 s. The grace period of 0.3 s ends first. The clock
        # of this test stands still: the attempt was planned as the last one, so it is.
        await asyncio.wait_for(rig.request(), WAIT)
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "still busy"))
        with pytest.raises(RegistrationRejected) as error:
            await asyncio.wait_for(rig.run, WAIT)
        assert error.value.code == ErrorCode.DUPLICATE_ROBOT_ID
        assert rig.harness.connect_attempts == 2


async def test_a_robot_that_registered_gets_a_new_grace_period_for_a_later_refusal() -> None:
    """A robot that registered between two refusals gets a new grace period for the later one."""
    async with running() as rig:
        await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy"))
        await rig.register()
        rig.now += GRACE * 10
        await rig.cloud.channel.close()  # the cloud service drops the robot
        await rig.request()
        await rig.cloud.send(Error(ErrorCode.DUPLICATE_ROBOT_ID, "busy again"))
        await rig.register()  # the refusal was the first of a new period
        assert rig.agent.registered


async def test_close_does_not_wait_for_an_answer_the_cloud_service_never_reads() -> None:
    """``close`` ends the robot even when the send of ``session_ready`` is blocked because the cloud
    service never reads it, and the node that the robot had started is released.
    """
    # The robot answers an offer, and the send of session_ready stays blocked. A shutdown
    # ends the robot all the same, and the pub/sub server it had started is released.
    async with running(stall=SessionReady) as rig:
        await rig.register()
        # Build an offer for a session whose user and Player never show up.
        keys = [rig.harness.transport.new_identity().public_key for _ in range(2)]
        peers = dict(zip((Role.USER.value, Role.PLAYER.value), keys, strict=True))
        await rig.cloud.send(
            SessionOffer(
                session_id="session-stalled",
                robot_id=ROBOT_ID,
                role=Role.ROBOT.value,
                peers={role: PeerDescriptor(key, None) for role, key in peers.items()},
                status_interval=FAST.status_interval,
                handshake_interval=FAST.handshake_interval,
                peer_timeout=FAST.peer_timeout,
                command_ttl=TTL,
            )
        )
        # Wait until the answer to the offer is stuck. The node of the robot is already up.
        await asyncio.wait_for(rig.stalled.wait(), WAIT)
        assert rig.harness.network.node_count == 1
        # Close the agent. The stuck send does not hold it back, and the node is released.
        await asyncio.wait_for(rig.agent.close(), CLOSE_WAIT)
        assert rig.run.done()
        assert rig.harness.network.node_count == 0


async def test_refused_connection_retries_until_accepted() -> None:
    """A robot whose connections are refused keeps retrying, and registers once the cloud service
    accepts.
    """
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
    """A transient registration failure (an internal error, an acknowledgement meant for a
    heartbeat, no reply, or an invalid acknowledgement) makes the robot try again with the same
    request.
    """
    async with running() as rig:
        first = await rig.request()
        if reply is not None:
            await rig.cloud.send(reply)
        assert await rig.register() == first


async def test_malformed_control_frame_and_cloud_error_leave_reader_running(rig: Rig) -> None:
    """A malformed control message and an error from the cloud service leave the reader running: the
    session still works and the robot does not reconnect.
    """
    await rig.cloud.channel.send_raw("invalid")
    await rig.cloud.send(Error(ErrorCode.INTERNAL_ERROR, "test error"))
    session = await rig.session()
    assert (await move(rig, session))["state"] == t.STATE_MOVING
    assert rig.harness.connect_attempts == 1


async def test_missing_heartbeat_ack_reconnects_with_same_identity() -> None:
    """A robot that gets no heartbeat acknowledgement in time drops the link and registers again
    with the same identity. Losing the link raised the epoch once.
    """
    async with running() as rig:
        first = await rig.request()
        rig.cloud.ack_heartbeats = False
        await rig.cloud.send(Registered(ROBOT_ID, INTERVAL, TTL))
        await eventually(lambda: bool(rig.cloud.heartbeats))
        rig.now += TTL
        assert await rig.register() == first
        assert rig.agent.guard.snapshot().epoch == 1


async def test_sensor_and_armed_status_reach_both_peers_only_after_activation(rig: Rig) -> None:
    """Before activation the robot sends status heartbeats and no sensor samples.

    After activation both peers get samples, and each peer heard a status that says the robot is
    armed before the first one.
    """
    # Open a session without activating it.
    session = await rig.session(activate=False)
    robot = rig.agent.session
    assert robot is not None
    # Wait until both peers have heard several status heartbeats.
    await eventually(
        lambda: all(
            len(box.payloads(Topic.STATUS, Role.ROBOT)) >= 4 for box in session.inbox.values()
        )
    )
    # No sample has been sent while the session is inactive.
    assert robot.stats.sent[Topic.SENSOR] == 0
    # Activate the session. Each peer should then receive samples.
    await rig.cloud.send(SessionActive(session.session_id))
    # For each peer: wait for samples, check them, and check that an armed status came before the
    # first one.
    for box in session.inbox.values():
        await eventually(lambda box=box: len(box.payloads(Topic.SENSOR, Role.ROBOT)) >= 2)
        samples = [msg for msg in box.messages if msg.topic is Topic.SENSOR]
        assert all(msg.payload == {"state": 25.5} for msg in samples)
        before_sample = box.messages[: box.messages.index(samples[0])]
        assert any(m.sender is Role.ROBOT and m.payload.get("armed") for m in before_sample)


class FlakySensor:
    """A sensor whose reads raise while ``broken`` is set."""

    def __init__(self) -> None:
        """Start with reads that work."""
        self.broken = False

    def read(self) -> float:
        """Return 25.5, or raise ``OSError`` while ``broken`` is set."""
        if self.broken:
            raise OSError("sensor bus fault")
        return 25.5


async def test_a_sensor_read_that_fails_publishes_null_and_sampling_goes_on(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failed sensor read is published as a null sample and logged once with a traceback.

    Sampling goes on, and the first good read afterwards is logged as a recovery.
    """
    # Run the robot on a sensor that the test can break.
    sensor = FlakySensor()
    async with running(sensor=sensor) as rig:
        await rig.register()
        session = await rig.session()

        def states() -> list[Any]:
            """Return the state of every sensor sample that the Player has received."""
            return [p["state"] for p in session.inbox[Role.PLAYER].payloads(Topic.SENSOR)]

        await eventually(lambda: 25.5 in states(), what="a first sample")
        # Break the sensor and wait for null samples, then repair it and wait for good ones.
        with caplog.at_level(logging.INFO, logger="robot.agent"):
            sensor.broken = True
            await eventually(lambda: states().count(None) >= 3, timeout=WAIT, what="null samples")
            sensor.broken = False
            await eventually(lambda: states()[-1] == 25.5, timeout=WAIT, what="valid samples")
        # Pick out the log lines about the sensor.
        records = [r for r in caplog.records if "sensor read" in r.getMessage()]
        # One line when the failures start, with the traceback, and one when reads work again.
        assert [r.levelno for r in records] == [logging.ERROR, logging.WARNING]
        assert records[0].exc_info is not None
        # The Player saw no gap in the numbers of the samples.
        assert session.player.stats.gaps[(Role.ROBOT, Topic.SENSOR)] == 0


async def test_forward_executes_and_stop_without_epoch_stops(rig: Rig) -> None:
    """A forward command moves the robot at the default speed and is reported as executed.

    A stop command needs no epoch and brings the robot to idle in the same epoch.
    """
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
    """A motion lease that nobody renews ends with a safety stop that moves the robot to a new
    epoch.
    """
    session = await rig.session()
    moved = await move(rig, session)
    rig.now += TTL
    stopped = await event(session, t.EVENT_SAFETY_STOP, reason=t.STOP_LEASE_EXPIRED)
    assert stopped["epoch"] == moved["epoch"] + 1
    assert stopped["state"] == t.STATE_IDLE
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_renewals_keep_motors_moving_with_one_execution_event(rig: Rig) -> None:
    """Repeated forward commands renew the lease without calling the driver again, and the robot
    reports one execution event for all of them.
    """
    session = await rig.session()
    moved = await move(rig, session)
    robot = rig.agent.session
    assert robot is not None
    # Send eight more forward commands, each after a third of a lease. Each one renews the lease.
    for count in range(2, 10):
        rig.now += TTL / 3
        await session.user.publish(Topic.COMMAND, {"command": "forward", "epoch": moved["epoch"]})
        await eventually(
            lambda count=count: robot.stats.received[Role.USER, Topic.COMMAND] == count
        )
        assert rig.agent.guard.snapshot().lease_remaining == pytest.approx(TTL)
    # The clock passed two leases, yet the driver was called only once.
    assert rig.now > 2 * TTL
    assert rig.driver.history == [(t.FORWARD, 0.5, 0.5)]
    # The stop event provides a delivery barrier for all preceding status events.
    seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
    await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)
    # Only the first command has an execution event.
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
    """A rejected command (stale epoch, missing epoch, unknown command, bad speed) gets a rejection
    event with the matching reason, and the motion goes on as before.
    """
    session = await rig.session()
    moved = await move(rig, session)
    seq = await session.user.publish(Topic.COMMAND, payload)
    rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq, reason=reason)
    assert rejected["detail"]
    assert rejected["motors"] == moved["motors"]
    assert rig.driver.history == [(t.FORWARD, 0.5, 0.5)]


async def test_before_activation_motion_is_rejected_and_stop_works(rig: Rig) -> None:
    """Before activation a motion command is rejected as not
    armed, and a stop command still works.
    """
    session = await rig.session(activate=False)
    seq = await session.user.publish(Topic.COMMAND, {"command": "left", "epoch": 0})
    await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq, reason=t.REJECT_NOT_ARMED)
    seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
    await event(session, t.EVENT_COMMAND_EXECUTED, command_seq=seq)
    assert rig.driver.history == [(t.STOP, 0, 0)]


async def test_user_goodbye_stops_motors_and_fences_buffered_command(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When the user says goodbye, the robot stops the motors and moves to a new epoch, so a command
    that the user sent just after its goodbye is rejected as stale.
    """
    session = await rig.session()
    moved = await move(rig, session)
    # Make the user send one more motion command right after its goodbye.
    publish_status = session.user.publish_status

    async def goodbye_with_late_command(**fields: Any) -> int:
        """Publish a status as usual.

        After the goodbye status of the user, also send one more motion command with the old epoch.
        """
        seq = await publish_status(**fields)
        if fields.get("state") == t.STATE_OFFLINE:
            await session.user.publish(Topic.COMMAND, {"command": "left", "epoch": moved["epoch"]})
        return seq

    # Swap in that version and close the user. It says goodbye and then sends the late command.
    monkeypatch.setattr(session.user, "publish_status", goodbye_with_late_command)
    await session.user.close()
    # The robot stops because the user is lost, and moves to a new epoch.
    stopped = await event(session, t.EVENT_SAFETY_STOP, role=Role.PLAYER, reason=t.STOP_USER_LOST)
    assert stopped["epoch"] == moved["epoch"] + 1
    # The late command names the old epoch, so it is rejected as stale.
    await event(session, t.EVENT_COMMAND_REJECTED, role=Role.PLAYER, reason=t.REJECT_STALE_EPOCH)
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_player_goodbye_keeps_current_motion(rig: Rig) -> None:
    """When the Player says goodbye the robot keeps moving, since only the loss of the user stops
    it.
    """
    session = await rig.session()
    await move(rig, session)
    await session.player.close()
    robot = rig.agent.session
    assert robot is not None
    await eventually(lambda: not robot.peer_alive(Role.PLAYER))
    assert rig.agent.guard.snapshot().moving


async def test_session_close_releases_node_and_allows_next_session(rig: Rig) -> None:
    """When the cloud service closes the session, the robot stops, releases the node of the session
    and can join a new one. The old session sends no more samples.
    """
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
    """When the control connection is lost, the robot stops the motors before it reconnects, and
    registers again with the same identity.
    """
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


async def test_a_robot_that_shuts_down_disarms_before_it_leaves_the_session(rig: Rig) -> None:
    """A robot that shuts down disarms its guard before it leaves the session, so the safety stop
    that reports the shutdown already shows ``armed`` as False and the robot as idle.
    """
    session = await rig.session()
    await move(rig, session)
    await rig.agent.close()
    stopped = await event(session, t.EVENT_SAFETY_STOP, reason=t.STOP_SHUTDOWN)
    assert stopped["armed"] is False
    assert stopped["state"] == t.STATE_IDLE
    assert not rig.agent.guard.snapshot().armed


async def test_heartbeat_loss_disarms_the_guard_while_the_dead_link_is_still_closing() -> None:
    """When heartbeat acknowledgements stop, the robot disarms its guard while the dead control
    connection is still closing, so a command that arrives meanwhile is rejected as not armed.
    """
    # Make the close of the control connection wait for the test, as a closing handshake with a dead
    # link would.
    gate = asyncio.Event()
    async with running(close_gate=gate) as rig:
        try:
            # Register, open a session and start the robot moving.
            await rig.register()
            session = await rig.session()
            await move(rig, session)
            # Stop acknowledging heartbeats, wait for one more heartbeat, then move the clock past
            # the heartbeat timeout.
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
            # A forward command that arrives now is rejected as not armed, and the status of the
            # robot says so.
            command = {"command": "forward", "epoch": state.epoch}
            seq = await session.user.publish(Topic.COMMAND, command)
            rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq)
            assert rejected["reason"] == t.REJECT_NOT_ARMED
            assert rejected["armed"] is False  # the operator sees an honest status
            assert rig.driver.history[-1] == (t.STOP, 0, 0)
        finally:
            # Let the blocked close finish, so the rig can shut down.
            gate.set()


async def test_the_backoff_starts_over_only_after_a_connection_that_lasted() -> None:
    """The retry delays start over only after a connection that lasted.

    A connection that the cloud service drops at once keeps them growing.
    """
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
    """An unexpected error in one connection is logged and the robot connects again, so a bug cannot
    take it off the network for good.
    """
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
    """A session whose lease is longer than ``max_command_ttl`` is refused with ``session_failed``,
    and the robot joins nothing.
    """
    async with running(max_command_ttl=TTL / 2) as rig:
        await rig.register()
        transport = rig.harness.transport
        # Offer a session whose lease is twice as long as the robot allows.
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
        # Send the offer. The robot refuses it and says why.
        await rig.cloud.send(offer)
        failed = await rig.cloud.expect(SessionFailed)
        assert "exceeds this robot's limit" in failed.reason
        # It joined nothing: no session, no armed guard and no node of its own.
        assert rig.agent.session is None
        assert not rig.agent.guard.snapshot().armed
        assert rig.harness.network.node_count == 0


async def test_a_stop_the_driver_refuses_is_reported_as_a_fault(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop that the driver refuses is rejected as a driver error, the robot reports itself as
    still moving with a stop failed fault, and the watchdog retries the stop until the driver takes
    it.
    """
    session = await rig.session()
    moved = await move(rig, session)
    # Make the driver refuse stops, then ask the robot to stop.
    with monkeypatch.context() as patch:
        patch.setattr(rig.driver, "stop", Mock(side_effect=OSError("bus fault")))
        seq = await session.user.publish(Topic.COMMAND, {"command": "stop"})
        # The stop is rejected as a driver error. The status says that the robot is still moving and
        # that a stop failed.
        rejected = await event(session, t.EVENT_COMMAND_REJECTED, command_seq=seq)
        assert rejected["reason"] == t.REJECT_DRIVER_ERROR
        assert rejected["state"] == t.STATE_MOVING  # nobody may believe the robot stands still
        assert rejected["fault"] == t.FAULT_STOP_FAILED
        assert rejected["motors"] == moved["motors"]  # the wheels may still turn

    def idle_without_fault() -> bool:
        """Return True if the latest status of the robot says idle and carries no fault."""
        latest = session.inbox[Role.USER].payloads(Topic.STATUS, Role.ROBOT)[-1]
        return latest["state"] == t.STATE_IDLE and "fault" not in latest

    await eventually(idle_without_fault)  # the watchdog's retry got through
    assert rig.driver.history[-1] == (t.STOP, 0, 0)


async def test_concurrent_close_stops_motion_and_releases_agent_resources(rig: Rig) -> None:
    """Two ``close`` calls at the same time stop the motors and release everything the agent holds:
    the watchdog thread, its tasks and its node. The user sees the robot go offline.
    """
    # Open a session and start the robot moving.
    session = await rig.session()
    await move(rig, session)
    # Close the agent twice at the same time.
    await asyncio.gather(rig.agent.close(), rig.agent.close())
    await asyncio.wait_for(rig.run, WAIT)
    # Nothing is left of the agent: no registration, no session, no node of its own and no watchdog
    # thread, and the wheels are stopped.
    assert not rig.agent.registered
    assert rig.agent.session is None
    assert rig.harness.network.node_count == 2
    assert all(th.name != WATCHDOG_NAME for th in threading.enumerate())
    assert rig.driver.left_motor.value == rig.driver.right_motor.value == 0
    # None of the background tasks of the agent is still running.
    assert not any(
        task.get_name() in {"robot-heartbeat", "robot-sensor", "robot-safety-status"}
        for task in asyncio.all_tasks()
    )
    # The user was told that the robot went offline.
    await eventually(
        lambda: any(
            p["state"] == t.STATE_OFFLINE
            for p in session.inbox[Role.USER].payloads(Topic.STATUS, Role.ROBOT)
        )
    )


async def test_a_channel_that_opens_as_the_run_is_cancelled_is_closed() -> None:
    """A channel that opens just as the run is cancelled is closed, so the cloud service sees the
    connection end.
    """
    # A caller cancels run() after the connect is done and before run() takes the channel.
    harness = MemberHarness(Role.ROBOT)

    async def connect() -> ControlChannel:
        """Open a connection, and schedule the cancellation of the run before ``run`` resumes with
        the channel.
        """
        channel = await harness.connect()
        asyncio.get_running_loop().call_soon(run.cancel)  # comes before run() resumes
        return channel

    # Start an agent whose connector schedules the cancellation of the run as soon as it has opened
    # a channel.
    agent = RobotAgent(RobotConfig(ROBOT_ID), transport=harness.transport, connect=connect)
    run = asyncio.create_task(agent.run())
    try:
        # The run ends cancelled.
        with pytest.raises(asyncio.CancelledError):
            await run
        # The channel it had opened was closed, and the cloud end sees it.
        cloud = await harness.accept()
        await asyncio.wait_for(cloud.closed.wait(), WAIT)  # the cloud service sees it close
    finally:
        await agent.close()
        await harness.close()


async def test_close_cancels_a_connect_that_hangs_and_ends_the_run() -> None:
    """``close`` cancels a connection attempt that never finishes, and ``run`` ends without an
    error.
    """
    harness = MemberHarness(Role.ROBOT)
    connecting = asyncio.Event()
    never: asyncio.Future[ControlChannel] = asyncio.get_running_loop().create_future()

    async def connect() -> ControlChannel:
        """Report that the attempt began, then wait on a future that never completes."""
        connecting.set()
        return await never

    # Start an agent whose connection attempt never finishes.
    agent = RobotAgent(RobotConfig(ROBOT_ID), transport=harness.transport, connect=connect)
    run = asyncio.create_task(agent.run())
    try:
        # Wait until the agent is connecting, then close it.
        await asyncio.wait_for(connecting.wait(), WAIT)
        await asyncio.wait_for(agent.close(), WAIT)
        await asyncio.wait_for(run, WAIT)  # run() ends without an error
        # The hanging attempt was cancelled.
        assert never.cancelled()
    finally:
        await agent.close()
        await harness.close()


async def test_close_before_run_is_idempotent() -> None:
    """Closing before ``run`` leaves the agent closed, so ``run`` returns at once without
    connecting. A second close does nothing.
    """
    harness = MemberHarness(Role.ROBOT)
    agent = RobotAgent(RobotConfig(ROBOT_ID), transport=harness.transport, connect=harness.connect)
    try:
        await agent.close()
        await agent.run()
        await agent.close()
        assert harness.connect_attempts == 0
    finally:
        await harness.close()
