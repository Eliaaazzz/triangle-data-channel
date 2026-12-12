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
        """Wrap a fresh in memory transport, and set which motion command to hold and how."""
        self._inner = MemoryNetwork().transport()
        self._hold = hold
        self._lose_cancellation = lose_cancellation
        self.after_sending = after_sending
        self._motions = 0
        self.holding, self.release = asyncio.Event(), asyncio.Event()

    def new_identity(self) -> NodeIdentity:
        """A new key pair from the wrapped transport."""
        return self._inner.new_identity()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """A node of the wrapped transport, wrapped so that its sends pass through the outbox."""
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
    """A node that sends in the order of the calls and lets its
    ``_Outbox`` hold one motion command.
    """

    def __init__(self, inner: PubSubNode, owner: _Outbox) -> None:
        """Wrap ``inner`` and keep a lock, so that the sends go out one after the other."""
        self._inner = inner
        self._owner = owner
        self._order = asyncio.Lock()

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Start the wrapped node and return the address that peers dial."""
        return await self._inner.start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Subscribe to the topics of a peer through the wrapped node."""
        await self._inner.connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Send one message after the one before it.

        The held motion command waits before it leaves, or after it left, as the outbox says.
        """
        async with self._order:  # one message after the other, in the order of the calls
            if self._owner.after_sending:
                await self._inner.publish(topic, header, payload)
                await self._owner.pass_on(topic, payload)
            else:
                await self._owner.pass_on(topic, payload)
                await self._inner.publish(topic, header, payload)

    async def close(self) -> None:
        """Close the wrapped node."""
        await self._inner.close()


class _RobotStatusFilter(Transport):
    """Wraps a transport. While ``passing`` is False, the robot's status messages are lost.

    Its other messages still arrive, so the robot stays alive in the mesh of every peer.
    """

    def __init__(self) -> None:
        """Wrap a fresh in memory transport.

        ``passing`` starts as True, so the robot's statuses go through.
        """
        self._inner = MemoryNetwork().transport()
        self.passing = True

    def new_identity(self) -> NodeIdentity:
        """A new key pair from the wrapped transport."""
        return self._inner.new_identity()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """A node of the wrapped transport, wrapped so that it can
        drop the robot's status messages.
        """
        return _RobotStatusFilterNode(self._inner.create_node(identity), self)


class _RobotStatusFilterNode(PubSubNode):
    """A node that drops the status messages of the robot while its ``_RobotStatusFilter`` is not
    passing them.
    """

    def __init__(self, inner: PubSubNode, owner: _RobotStatusFilter) -> None:
        """Wrap ``inner`` and remember the filter that owns this node."""
        self._inner = inner
        self._owner = owner

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Start the wrapped node and return the address that peers dial."""
        return await self._inner.start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Subscribe to the topics of a peer through the wrapped node."""
        await self._inner.connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Send the message, except for a status of the robot
        while the filter is not passing them.
        """
        robot_status = topic.endswith("/status") and json.loads(header)["sender"] == "robot"
        if self._owner.passing or not robot_status:
            await self._inner.publish(topic, header, payload)

    async def close(self) -> None:
        """Close the wrapped node."""
        await self._inner.close()


async def _drivable(
    transport: Transport | None = None, *, clock: Callable[[], float] = time.monotonic
) -> tuple[Trio, UserSession, list[MeshMessage]]:
    """An active session, an armed robot that confirms every stop, and the commands it got."""
    # Start a robot, a user and a Player on the transport and wait until the three are connected.
    trio = await start_trio(transport or MemoryNetwork().transport())
    await trio.wait_ready()
    # Build a user session on the user's mesh and mark it active, as the notice from the cloud
    # service would.
    session = UserSession(
        trio.user,
        command_ttl=TTL,
        arm_wait_timeout=PATIENT,
        stop_retry_interval=PATIENT,
        stop_confirm_timeout=PATIENT,
        clock=clock,
    )
    session.mark_active()
    # Make the robot record every command it gets, and confirm every stop as a real robot does.
    received: list[MeshMessage] = []
    robot = trio.robot

    async def obey(message: MeshMessage) -> None:
        """Record the command, and report a stop as executed."""
        received.append(message)
        if message.payload.get("command") == STOP:
            await robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=message.seq)

    robot.on(Topic.COMMAND, obey)
    # Give the robot an armed status and wait until the session has seen it.
    robot.set_status_provider(_RobotState().fields)
    await robot.publish_status()
    await eventually(lambda: session.robot is not None, what="the robot's first status")
    return trio, session, received


async def _shut(trio: Trio, session: UserSession) -> None:
    """Close the session and the three mesh members."""
    await session.close()
    await trio.close()


def _renewals(session: UserSession) -> asyncio.Task[object]:
    """The background task that renews the motion of ``session``."""
    (task,) = [t for t in asyncio.all_tasks() if t.get_name() == f"renew-{session.session_id}"]
    return task


def _names(received: list[MeshMessage]) -> list[str]:
    """The command names in ``received``, in order."""
    return [message.payload["command"] for message in received]


async def test_a_status_that_stops_while_the_robot_stays_alive_ends_the_renewals() -> None:
    """Sensor data keeps the robot alive in the mesh. Only a status says what the wheels do."""
    # Use a transport that can drop the robot's statuses, and a clock that the test moves by hand.
    network = _RobotStatusFilter()
    now = 0.0
    trio, session, received = await _drivable(network, clock=lambda: now)
    # Listen to the events of the session and to the sensor readings that reach it.
    events: list[SessionEvent] = []
    session.add_listener(events.append)
    readings: list[MeshMessage] = []
    session.on_data(Topic.SENSOR, readings.append)
    try:
        # Drive forward and wait for the first renewal.
        await session.drive("forward")
        await eventually(lambda: len(received) >= 2, what="a renewal")
        # From now on the robot's statuses are lost. Its sensor data goes on, which keeps the robot
        # alive in the mesh.
        network.passing = False
        await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
        # One queue carries all messages of the robot: the statuses sent before are in.
        await eventually(lambda: readings != [], what="the reading")
        # Move the clock past the peer timeout. The last status is too old to count, and the robot
        # still counts as alive.
        now += trio.user.timings.peer_timeout + 1
        assert session.robot is None
        assert trio.user.peer_alive(Role.ROBOT)
        # The renewals end by themselves, and the motion is cancelled with the reason
        # ``status_stale``.
        await eventually(lambda: session.intent is None, what="the end of the renewals")
        cancelled = [e.reason for e in events if e.kind == EVENT_MOTION_CANCELLED]
        assert cancelled == [CANCEL_STATUS_STALE]
        # No renewal goes out any more, and a stop is still owed.
        sent = len(received)
        await asyncio.sleep(TTL)  # three renewal intervals
        assert len(received) == sent
        assert session.stop_owed  # the lease stops the wheels, and a stop is still due

        # Let statuses through again. The session sees a status of the robot once more.
        network.passing = True
        await eventually(lambda: session.robot is not None, what="the next status")
    finally:
        await _shut(trio, session)


async def test_a_drive_on_a_session_whose_mesh_stopped_fails_and_owes_no_stop() -> None:
    """The command line reports a ``drive`` on a session whose mesh has stopped as a drive error.

    No stop is owed, because the command never left.
    """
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
    """When the mesh stops under a moving robot, the renewals end by themselves and no error is
    logged. A ``stop`` reports that it got no confirmation, and a stop stays owed.
    """
    # Start a session and the command interpreter that the command line uses.
    trio, session, _ = await _drivable()
    console = _RecordingConsole()
    interpreter = CommandInterpreter(session, console)
    try:
        # Drive forward, then stop the mesh under the moving robot.
        await interpreter.execute("forward")
        renewals = _renewals(session)
        await trio.user.close()
        await asyncio.wait_for(renewals, PATIENT)  # they end by themselves
        # Ask for a stop on the dead mesh. The console says that nothing confirmed it.
        await interpreter.execute("stop")
        assert console.lines == ["Sent forward.", stop_unconfirmed_text(session)]
        assert session.stop_owed  # whoever ends the session still owes the robot a stop
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
    finally:
        await _shut(trio, session)


async def test_a_drive_cancelled_on_its_way_out_leaves_the_later_drive_in_charge() -> None:
    """When a ``drive`` is cancelled while its command waits to go out, a later ``drive`` stays in
    charge. Its command is renewed, and the first command never goes out.
    """
    # Hold the first motion command in the outbox, so that it cannot leave.
    outbox = _Outbox(hold=1)
    trio, session, received = await _drivable(outbox)
    try:
        # Start a drive and wait until its command is held. Then start a second drive.
        first = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        second = asyncio.create_task(session.drive("left"))
        await eventually(
            lambda: trio.user.last_sequence(Topic.COMMAND) == 2, what="the second command"
        )
        first.cancel()  # the program gives up on the first drive, whose command never left
        with pytest.raises(asyncio.CancelledError):
            await first
        # The second drive succeeds, and its command is the one that is renewed.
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
    """A renewal whose cancellation was lost ends by itself, after a stop or after a goodbye of the
    robot. It sends nothing more, and a stop stays owed only after the goodbye.
    """
    outbox = _Outbox(hold=2, lose_cancellation=True)  # the first renewal is held
    trio, session, received = await _drivable(outbox)
    try:
        # Drive forward and wait until the first renewal is held on its way out.
        await session.drive("forward")
        renewals = _renewals(session)
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        # End the motion with a stop, or with a goodbye of the robot.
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
    """A rejection that comes back before the publish call returns still ends the motion.

    The ``drive`` fails with ``SessionNotReady`` and no renewal starts.
    """
    outbox = _Outbox(hold=1, after_sending=True)  # the drive's command left, its publish waits
    trio, session, received = await _drivable(outbox)
    robot = trio.robot

    # Make the robot reject every command it gets.
    async def refuse(message: MeshMessage) -> None:
        """Record the command and reject it at once."""
        received.append(message)
        await robot.publish_status(
            event=EVENT_COMMAND_REJECTED, command_seq=message.seq, reason=REJECT_INVALID_COMMAND
        )

    robot.on(Topic.COMMAND, refuse)
    try:
        # Start a drive. Its command leaves and is rejected while its publish call still waits.
        drive = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(outbox.holding.wait(), PATIENT)
        await eventually(lambda: session.intent is None, what="the end of the motion")
        # Let the publish call return. The drive reports a cancelled motion, and no renewal task is
        # left.
        outbox.release.set()
        with pytest.raises(SessionNotReady, match="cancelled"):
            await asyncio.wait_for(drive, PATIENT)
        assert _names(received) == ["forward"]
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("renew-")]
    finally:
        outbox.release.set()
        await _shut(trio, session)


async def test_a_goodbye_leaves_what_the_robot_said_about_its_wheels_in_force() -> None:
    """The goodbye of a robot (state offline) leaves in force what the robot said about its wheels.

    The session still counts the robot as last seen moving, and it holds no status of it any more.
    """
    # A robot whose driver failed to stop leaves the session. Its goodbye says offline, and the
    # wheels may still run as its last status said.
    trio = await start_trio(MemoryNetwork().transport())
    await trio.wait_ready()
    session = UserSession(trio.user, command_ttl=TTL)
    try:
        # The robot reports that it moves and that its stop failed.
        moving = robot_status_fields(
            moving=True, armed=False, epoch=2, command="forward", left=0.5, right=0.5
        )
        stuck = {**moving, "fault": FAULT_STOP_FAILED}
        trio.robot.set_status_provider(lambda: stuck)
        await trio.robot.publish_status()
        # Wait until the session has seen the moving robot, then let the robot leave.
        await eventually(lambda: session.last_seen_moving, what="the moving robot")
        await trio.robot.close()  # the goodbye: these fields, with the state offline
        await eventually(lambda: not trio.user.peer_alive(Role.ROBOT), what="the goodbye")
        # After the goodbye the session still says that the robot was moving, and the old status no
        # longer counts.
        assert session.last_seen_moving
        assert session.robot is None  # a drive after its return waits for a new status
    finally:
        await _shut(trio, session)


async def test_a_session_closed_before_its_activation_arrived_stays_inactive() -> None:
    """A session that closed before the activation notice arrived stays inactive after
    ``mark_active``, and ``drive`` is refused.
    """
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
    """A program receives the sensor readings it asks for with ``on_data``, and ``on_data`` refuses
    a topic that is no data topic.
    """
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
    """A note that is no text is refused with ``ValueError`` and never reaches the Player.

    A text note still arrives.
    """
    trio, session, _ = await _drivable()
    try:
        with pytest.raises(ValueError, match=r"^note text must be a string$"):
            await session.say(42)  # type: ignore[arg-type]
        await session.say("hello")

        def notes() -> list[str]:
            """The notes that the Player received from the user."""
            return [p["note"] for p in trio.inbox[Role.PLAYER].events(Role.USER) if "note" in p]

        await eventually(lambda: notes() != [], what="the note at the player")
        assert notes() == ["hello"]
    finally:
        await _shut(trio, session)
