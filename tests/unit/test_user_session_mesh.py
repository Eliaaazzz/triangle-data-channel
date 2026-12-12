"""``user.session.UserSession`` on a mesh the test runs itself.

The test can stop that mesh under the session, and hold a motion command on its way out.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable, Collection

import pytest

from common.mesh import MeshMessage
from common.pubsub.base import MessageHandler, NodeIdentity, PubSubNode, Transport
from common.pubsub.memory import MemoryNetwork
from common.teleop import (
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    FAULT_STOP_FAILED,
    REJECT_INVALID_COMMAND,
    STATE_OFFLINE,
    STOP,
    robot_status_fields,
)
from common.topics import Role, Topic
from tests.helpers import Trio, eventually, start_trio
from tests.unit.test_user_cli import _RecordingConsole
from tests.unit.test_user_session import PATIENT, _RobotState
from user.cli import CommandInterpreter, stop_unconfirmed_text
from user.session import (
    CANCEL_STATUS_STALE,
    EVENT_MOTION_CANCELLED,
    SessionEvent,
    SessionNotReady,
    UserSession,
)

TTL = 0.3


class _Outbox(Transport):
    """Wraps a transport. Its nodes send in call order and can hold one motion command.

    ``hold`` counts the motion commands from 1 and names the one to hold until ``release``
    is set. With ``lose_cancellation`` a cancelled hold sends its command all the same, as a
    send inside ``asyncio.wait_for`` can before Python 3.12. With ``after_sending`` the held
    command has left: only its publish waits.
    """

    def __init__(
        self, *, hold: int, lose_cancellation: bool = False, after_sending: bool = False
    ) -> None:
        self._inner = MemoryNetwork().transport()
        self._hold = hold
        self._lose_cancellation = lose_cancellation
        self.after_sending = after_sending
        self._motions = 0
        self.holding, self.release = asyncio.Event(), asyncio.Event()

    def new_identity(self) -> NodeIdentity:
        return self._inner.new_identity()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        return _OutboxNode(self._inner.create_node(identity), self)

    async def pass_on(self, topic: str, payload: bytes) -> None:
        """Return when the message may leave."""
        if not topic.endswith("/command") or json.loads(payload)["command"] == STOP:
            return
        self._motions += 1
        if self._motions != self._hold:
            return
        self.holding.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            if not self._lose_cancellation:
                raise


class _OutboxNode(PubSubNode):
    def __init__(self, inner: PubSubNode, owner: _Outbox) -> None:
        self._inner = inner
        self._owner = owner
        self._order = asyncio.Lock()

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        return await self._inner.start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        await self._inner.connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        async with self._order:  # one message after the other, in the order of the calls
            if self._owner.after_sending:
                await self._inner.publish(topic, header, payload)
                await self._owner.pass_on(topic, payload)
            else:
                await self._owner.pass_on(topic, payload)
                await self._inner.publish(topic, header, payload)

    async def close(self) -> None:
        await self._inner.close()


class _RobotStatusFilter(Transport):
    """Wraps a transport. While ``passing`` is False, the robot's status messages are lost.

    Its other messages still arrive, so the robot stays alive in the mesh of every peer.
    """

    def __init__(self) -> None:
        self._inner = MemoryNetwork().transport()
        self.passing = True

    def new_identity(self) -> NodeIdentity:
        return self._inner.new_identity()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        return _RobotStatusFilterNode(self._inner.create_node(identity), self)


class _RobotStatusFilterNode(PubSubNode):
    def __init__(self, inner: PubSubNode, owner: _RobotStatusFilter) -> None:
        self._inner = inner
        self._owner = owner

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        return await self._inner.start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        await self._inner.connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        robot_status = topic.endswith("/status") and json.loads(header)["sender"] == "robot"
        if self._owner.passing or not robot_status:
            await self._inner.publish(topic, header, payload)

    async def close(self) -> None:
        await self._inner.close()


async def _drivable(
    transport: Transport | None = None, *, clock: Callable[[], float] = time.monotonic
) -> tuple[Trio, UserSession, list[MeshMessage]]:
    """An active session, an armed robot that confirms every stop, and the commands it got."""
    trio = await start_trio(transport or MemoryNetwork().transport())
    await trio.wait_ready()
    session = UserSession(
        trio.user,
        command_ttl=TTL,
        arm_wait_timeout=PATIENT,
        stop_retry_interval=PATIENT,
        stop_confirm_timeout=PATIENT,
        clock=clock,
    )
    session.mark_active()
    received: list[MeshMessage] = []
    robot = trio.robot

    async def obey(message: MeshMessage) -> None:
        received.append(message)
        if message.payload.get("command") == STOP:
            await robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=message.seq)

    robot.on(Topic.COMMAND, obey)
    robot.set_status_provider(_RobotState().fields)
    await robot.publish_status()
    await eventually(lambda: session.robot is not None, what="the robot's first status")
    return trio, session, received


async def _shut(trio: Trio, session: UserSession) -> None:
    await session.close()
    await trio.close()


def _renewals(session: UserSession) -> asyncio.Task[object]:
    (task,) = [t for t in asyncio.all_tasks() if t.get_name() == f"renew-{session.session_id}"]
    return task


def _names(received: list[MeshMessage]) -> list[str]:
    return [message.payload["command"] for message in received]


async def test_a_status_that_stops_while_the_robot_stays_alive_ends_the_renewals() -> None:
    """Sensor data keeps the robot alive in the mesh. Only a status says what the wheels do."""
    network = _RobotStatusFilter()
    now = 0.0
    trio, session, received = await _drivable(network, clock=lambda: now)
    events: list[SessionEvent] = []
    session.add_listener(events.append)
    readings: list[MeshMessage] = []
    session.on_data(Topic.SENSOR, readings.append)
    try:
        await session.drive("forward")
        await eventually(lambda: len(received) >= 2, what="a renewal")
        network.passing = False
        await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
        # One queue carries all messages of the robot: the statuses sent before are in.
        await eventually(lambda: readings != [], what="the reading")
        now += trio.user.timings.peer_timeout + 1
        assert session.robot is None
        assert trio.user.peer_alive(Role.ROBOT)
        await eventually(lambda: session.intent is None, what="the end of the renewals")
        cancelled = [e.reason for e in events if e.kind == EVENT_MOTION_CANCELLED]
        assert cancelled == [CANCEL_STATUS_STALE]
        sent = len(received)
        await asyncio.sleep(TTL)  # three renewal intervals
        assert len(received) == sent
        assert session.stop_owed  # the lease stops the wheels, and a stop is still due

        network.passing = True
        await eventually(lambda: session.robot is not None, what="the next status")
    finally:
        await _shut(trio, session)


async def test_a_drive_on_a_session_whose_mesh_stopped_fails_and_owes_no_stop() -> None:
    trio, session, _ = await _drivable()
    console = _RecordingConsole()
    try:
        await trio.user.close()  # the mesh stops under the session
        await CommandInterpreter(session, console).execute("forward")
        assert console.lines == ["Drive error: mesh session is not running"]
        assert session.intent is None
        assert not session.stop_owed  # the command never left
    finally:
        await _shut(trio, session)


async def test_a_mesh_that_stops_under_a_moving_robot_ends_renewals_and_owes_the_stop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    trio, session, _ = await _drivable()
    console = _RecordingConsole()
    interpreter = CommandInterpreter(session, console)
    try:
        await interpreter.execute("forward")
        renewals = _renewals(session)
        await trio.user.close()
        await asyncio.wait_for(renewals, PATIENT)  # they end by themselves
        await interpreter.execute("stop")
        assert console.lines == ["Sent forward.", stop_unconfirmed_text(session)]
        assert session.stop_owed  # whoever ends the session still owes the robot a stop
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
    finally:
        await _shut(trio, session)


async def test_a_drive_cancelled_on_its_way_out_leaves_the_later_drive_in_charge() -> None:
    outbox = _Outbox(hold=1)
    trio, session, received = await _drivable(outbox)
    try:
        first = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        second = asyncio.create_task(session.drive("left"))
        await eventually(
            lambda: trio.user.last_sequence(Topic.COMMAND) == 2, what="the second command"
        )
        first.cancel()  # the program gives up on the first drive, whose command never left
        with pytest.raises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(second, PATIENT)
        assert session.intent is not None
        assert session.intent.name == "left"
        await eventually(lambda: len(received) >= 2, what="a renewal of the later drive")
        assert set(_names(received)) == {"left"}
        assert session.stop_owed
    finally:
        await _shut(trio, session)


@pytest.mark.parametrize("end", ["stop", "robot goodbye"])
async def test_a_renewal_whose_cancellation_was_lost_ends_by_itself(end: str) -> None:
    outbox = _Outbox(hold=2, lose_cancellation=True)  # the first renewal is held
    trio, session, received = await _drivable(outbox)
    try:
        await session.drive("forward")
        renewals = _renewals(session)
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        if end == "stop":
            assert await asyncio.wait_for(session.stop(), PATIENT) is True
        else:
            await trio.robot.publish_status(state=STATE_OFFLINE)
            await eventually(lambda: session.intent is None, what="the end of the motion")
        await asyncio.wait_for(renewals, PATIENT)  # no CancelledError: it returned
        # The renewal on its way went out, before the stop. Nothing followed it.
        last = 3 if end == "stop" else 2
        assert trio.user.last_sequence(Topic.COMMAND) == last
        assert session.stop_owed is (end != "stop")
        if end == "stop":
            assert _names(received) == ["forward", "forward", "stop"]
    finally:
        await _shut(trio, session)


async def test_a_rejection_that_comes_back_before_the_publish_returns_ends_the_motion() -> None:
    outbox = _Outbox(hold=1, after_sending=True)  # the drive's command left, its publish waits
    trio, session, received = await _drivable(outbox)
    robot = trio.robot

    async def refuse(message: MeshMessage) -> None:
        received.append(message)
        await robot.publish_status(
            event=EVENT_COMMAND_REJECTED, command_seq=message.seq, reason=REJECT_INVALID_COMMAND
        )

    robot.on(Topic.COMMAND, refuse)
    try:
        drive = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        await eventually(lambda: session.intent is None, what="the end of the motion")
        outbox.release.set()
        with pytest.raises(SessionNotReady, match="cancelled"):
            await asyncio.wait_for(drive, PATIENT)
        assert _names(received) == ["forward"]
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("renew-")]
    finally:
        outbox.release.set()
        await _shut(trio, session)


async def test_a_goodbye_leaves_what_the_robot_said_about_its_wheels_in_force() -> None:
    # A robot whose driver failed to stop leaves the session. Its goodbye says offline, and the
    # wheels may still run as its last status said.
    trio = await start_trio(MemoryNetwork().transport())
    await trio.wait_ready()
    session = UserSession(trio.user, command_ttl=TTL)
    try:
        moving = robot_status_fields(
            moving=True, armed=False, epoch=2, command="forward", left=0.5, right=0.5
        )
        stuck = {**moving, "fault": FAULT_STOP_FAILED}
        trio.robot.set_status_provider(lambda: stuck)
        await trio.robot.publish_status()
        await eventually(lambda: session.last_seen_moving, what="the moving robot")
        await trio.robot.close()  # the goodbye: these fields, with the state offline
        await eventually(lambda: not trio.user.peer_alive(Role.ROBOT), what="the goodbye")
        assert session.last_seen_moving
        assert session.robot is None  # a drive after its return waits for a new status
    finally:
        await _shut(trio, session)


async def test_a_session_closed_before_its_activation_arrived_stays_inactive() -> None:
    trio = await start_trio(MemoryNetwork().transport())
    session = UserSession(trio.user, command_ttl=TTL)
    try:
        await session.close("setup_failed")
        session.mark_active()  # the cloud's session_active comes after the end
        assert not session.active
        with pytest.raises(SessionNotReady, match="closed"):
            await session.drive("forward")
    finally:
        await _shut(trio, session)


async def test_a_program_gets_the_sensor_readings_it_asks_for_and_no_other_topic() -> None:
    trio, session, _ = await _drivable()
    try:
        readings: list[MeshMessage] = []
        session.on_data(Topic.SENSOR, readings.append)
        await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
        await eventually(lambda: readings != [], what="the sensor reading")
        assert [reading.payload for reading in readings] == [{"state": 25.5}]
        with pytest.raises(ValueError, match=r"^command is not a data topic the user receives$"):
            session.on_data(Topic.COMMAND, readings.append)
    finally:
        await _shut(trio, session)


async def test_a_note_that_is_not_text_is_refused_and_never_reaches_the_player() -> None:
    trio, session, _ = await _drivable()
    try:
        with pytest.raises(ValueError, match=r"^note text must be a string$"):
            await session.say(42)  # type: ignore[arg-type]
        await session.say("hello")

        def notes() -> list[str]:
            return [p["note"] for p in trio.inbox[Role.PLAYER].events(Role.USER) if "note" in p]

        await eventually(lambda: notes() != [], what="the note at the player")
        assert notes() == ["hello"]
    finally:
        await _shut(trio, session)
