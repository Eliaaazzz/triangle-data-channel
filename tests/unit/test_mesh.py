"""MeshSession on the in memory transport: routing, envelope, readiness and liveness."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import AsyncIterator, Iterator

import pytest

from common.errors import MeshError, MessageTooLarge, TopicPermissionError
from common.mesh import MeshMessage, MeshSession, MeshTimings
from common.pubsub.base import MAX_FRAME_BYTES
from common.pubsub.memory import MemoryNetwork
from common.topics import Role, Topic, topic_name
from tests.helpers import (
    FAST,
    QUICK_LOSS,
    ROBOT_ID,
    SESSION_ID,
    GatedCloseTransport,
    Trio,
    eventually,
    start_trio,
)

R, U, P = Role.ROBOT, Role.USER, Role.PLAYER
# Readiness is quick, loss is only declared when a test asks for it.
PATIENT = MeshTimings(status_interval=0.05, handshake_interval=0.01, peer_timeout=30.0)


@pytest.fixture
async def trio(network: MemoryNetwork) -> AsyncIterator[Trio]:
    """Three mesh sessions for robot, user and Player, linked
    and ready, and closed after the test.
    """
    trio = await start_trio(network.transport())
    await trio.wait_ready()
    yield trio
    await trio.close()


def header(sender: str, *, session: str = SESSION_ID, seq: int = 1, **extra: object) -> bytes:
    """The header of a frame as JSON bytes: sender, session, sequence number and timestamp, plus any
    extra fields.
    """
    return json.dumps(
        {"sender": sender, "session": session, "seq": seq, "ts_ns": 1, **extra}
    ).encode()


# ------------------------------------------------------------------------------- routing


async def test_all_six_directed_links_are_verified(trio: Trio) -> None:
    """Every member hears both other members and is heard by them, so all six directed links are
    verified.
    """
    for role, session in trio.sessions.items():
        assert session.ready
        for other in Role:
            if other is not role:
                assert session.peer_alive(other)
                assert role.value in session.peer_hears(other)


async def test_sensor_reaches_player_and_user(trio: Trio) -> None:
    """A sensor message from the robot reaches the Player and the user.

    The robot does not receive its own.
    """
    await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
    await eventually(lambda: trio.inbox[P].payloads(Topic.SENSOR) == [{"state": 25.5}])
    await eventually(lambda: trio.inbox[U].payloads(Topic.SENSOR) == [{"state": 25.5}])
    assert trio.inbox[R].payloads(Topic.SENSOR) == []


async def test_command_reaches_the_robot_only(trio: Trio) -> None:
    """A command from the user reaches the robot only."""
    await trio.user.publish(Topic.COMMAND, {"command": "stop"})
    await eventually(lambda: trio.inbox[R].payloads(Topic.COMMAND) == [{"command": "stop"}])
    await asyncio.sleep(0.05)
    assert trio.inbox[P].payloads(Topic.COMMAND) == []
    assert trio.inbox[U].payloads(Topic.COMMAND) == []


async def test_processed_reaches_the_user_only(trio: Trio) -> None:
    """A processed message from the Player reaches the user only."""
    payload = {"state": 25.5, "status": "normal"}
    await trio.player.publish(Topic.PROCESSED, payload)
    await eventually(lambda: trio.inbox[U].payloads(Topic.PROCESSED) == [payload])
    await asyncio.sleep(0.05)
    assert trio.inbox[R].payloads(Topic.PROCESSED) == []


async def test_status_from_anyone_reaches_everyone_else(trio: Trio) -> None:
    """A status message from any member reaches both other members."""
    for role, session in trio.sessions.items():
        await session.publish_status(note=f"from {role.value}")
    for receiver in Role:
        expected = {f"from {other.value}" for other in Role if other is not receiver}
        await eventually(
            lambda receiver=receiver, expected=expected: (
                {e.get("note") for e in trio.inbox[receiver].events()} == expected
            ),
            what=f"{receiver.value} sees notes from both peers",
        )


@pytest.mark.parametrize(
    ("role", "topic"),
    [
        (R, Topic.COMMAND),
        (R, Topic.PROCESSED),
        (U, Topic.SENSOR),
        (U, Topic.PROCESSED),
        (P, Topic.SENSOR),
        (P, Topic.COMMAND),
    ],
)
async def test_publishing_outside_the_matrix_is_refused(
    trio: Trio, role: Role, topic: Topic
) -> None:
    """A member cannot publish on a topic that the topic matrix withholds from its role."""
    with pytest.raises(TopicPermissionError):
        await trio.sessions[role].publish(topic, {})


# ------------------------------------------------------------------------------ envelope


async def test_envelope_carries_sender_sequence_time_and_reference(trio: Trio) -> None:
    """Each message carries its sender, a sequence number, a timestamp and, when one is given, the
    number of the message it answers.
    """
    received: list[MeshMessage] = []
    trio.user.on(Topic.PROCESSED, received.append)
    before = time.time_ns()
    first = await trio.player.publish(Topic.PROCESSED, {"n": 1}, ref=41)
    second = await trio.player.publish(Topic.PROCESSED, {"n": 2})
    await eventually(lambda: len(received) == 2)
    assert (first, second) == (1, 2)
    assert [m.seq for m in received] == [1, 2]
    assert [m.ref for m in received] == [41, None]
    assert all(m.sender is P and m.topic is Topic.PROCESSED for m in received)
    assert received[0].topic_name == f"robot/{ROBOT_ID}/processed"
    assert before <= received[0].ts_ns <= time.time_ns()


async def test_sequence_numbers_are_per_topic(trio: Trio) -> None:
    """Sequence numbers run separately for each topic."""
    assert await trio.robot.publish(Topic.SENSOR, {"state": 1.0}) == 1
    assert await trio.robot.publish(Topic.SENSOR, {"state": 2.0}) == 2
    assert trio.robot.stats.sent[Topic.SENSOR] == 2
    assert trio.robot.stats.sent[Topic.STATUS] >= 1


@pytest.mark.parametrize(
    ("payload", "error"),
    [({"state": "x" * MAX_FRAME_BYTES}, MessageTooLarge), ({"state": object()}, TypeError)],
)
async def test_a_message_that_was_never_sent_uses_no_sequence_number(
    trio: Trio, payload: dict, error: type[Exception]
) -> None:
    """A message that was never sent takes no sequence number, so receivers see no gap."""
    assert await trio.robot.publish(Topic.SENSOR, {"state": 1.0}) == 1
    with pytest.raises(error):
        await trio.robot.publish(Topic.SENSOR, payload)
    assert trio.robot.last_sequence(Topic.SENSOR) == 1
    assert await trio.robot.publish(Topic.SENSOR, {"state": 2.0}) == 2
    await eventually(lambda: len(trio.inbox[U].payloads(Topic.SENSOR)) == 2)
    assert trio.user.stats.gaps[(R, Topic.SENSOR)] == 0  # nothing was lost on the way


# ------------------------------------------------------- validation on the receive path


async def test_the_last_number_of_a_topic_can_be_read_before_the_next_publish(trio: Trio) -> None:
    """``last_sequence`` returns 0 before the first publish on a topic and then the number of the
    latest one. Each topic counts by itself.
    """
    assert trio.user.last_sequence(Topic.COMMAND) == 0
    first = await trio.user.publish(Topic.COMMAND, {"command": "stop"})
    second = await trio.user.publish(Topic.COMMAND, {"command": "stop"})
    assert (first, second) == (1, 2)
    assert trio.user.last_sequence(Topic.COMMAND) == 2
    assert trio.user.last_sequence(Topic.SENSOR) == 0  # every topic counts by itself


async def test_frame_whose_header_names_another_sender_is_dropped(trio: Trio) -> None:
    """The link identifies the sender. A member cannot speak for another member."""
    before = trio.robot.stats.dropped
    forged = (topic_name(ROBOT_ID, Topic.STATUS), header("user"), b'{"entity":"user"}')
    await trio.player._node.publish(*forged)  # arrives at the robot on its link to the player
    await eventually(lambda: trio.robot.stats.dropped == before + 1)


@pytest.mark.parametrize(
    ("peer_id", "topic", "head", "payload"),
    [
        # The player may not send commands, whatever the subscription filter let through.
        ("player", Topic.COMMAND, header("player"), b'{"command":"forward"}'),
        ("user", Topic.SENSOR, header("user"), b'{"state":1}'),
        ("robot", Topic.STATUS, header("robot"), b"{}"),  # own messages
        ("intruder", Topic.STATUS, header("intruder"), b"{}"),
        ("user", Topic.COMMAND, header("user", session="another-session"), b"{}"),
        ("user", Topic.COMMAND, b"not json", b"{}"),
        ("user", Topic.COMMAND, b"[]", b"{}"),
        ("user", Topic.COMMAND, header("user"), b"not json"),
        ("user", Topic.COMMAND, header("user"), b'["stop"]'),
        ("user", Topic.COMMAND, header("user", seq="1"), b"{}"),
        ("user", Topic.COMMAND, header("user", seq=True), b"{}"),
        ("user", Topic.COMMAND, header("user", ref="x"), b"{}"),
        ("user", Topic.COMMAND, b"\xff\xfe", b"{}"),
    ],
)
async def test_invalid_frames_never_reach_a_handler(
    trio: Trio, peer_id: str, topic: Topic, head: bytes, payload: bytes
) -> None:
    """A frame that is invalid in any way is dropped and counted, and no handler sees it."""
    robot = trio.robot
    seen: list[MeshMessage] = []
    for t in Topic:
        robot.on(t, seen.append)
    await asyncio.sleep(0.02)
    seen.clear()
    before = robot.stats.dropped
    await robot._on_frames(peer_id, topic_name(ROBOT_ID, topic), head, payload)
    assert robot.stats.dropped == before + 1
    assert [m for m in seen if m.topic is topic and m.payload != {}] == []
    assert all(m.topic is Topic.STATUS for m in seen)  # only real heartbeats, if any


async def test_a_forged_sender_is_cut_short_in_the_log(
    trio: Trio, caplog: pytest.LogCaptureFixture
) -> None:
    """A very long forged sender name is cut short in the log line about the dropped frame."""
    name = topic_name(ROBOT_ID, Topic.COMMAND)
    await trio.robot._on_frames("user", name, header("u" * 60_000), b"{}")
    [line] = [r.getMessage() for r in caplog.records if "dropped a frame" in r.getMessage()]
    assert "header names sender 'uuu" in line
    assert len(line) < 200


async def test_a_payload_may_nest_32_levels_and_no_deeper(trio: Trio) -> None:
    """A payload may nest 32 levels. One level deeper is dropped."""
    # The control plane's rule. Without it the parser's own limit decides, which differs
    # between platforms (docs/DESIGN.md section 5).
    robot = trio.robot
    seen: list[MeshMessage] = []
    robot.on(Topic.COMMAND, seen.append)
    name = topic_name(ROBOT_ID, Topic.COMMAND)
    deepest = b'{"command":"stop","x":' + b"[" * 31 + b"]" * 31 + b"}"
    too_deep = b'{"command":"stop","x":' + b"[" * 32 + b"]" * 32 + b"}"
    before = robot.stats.dropped
    await robot._on_frames("user", name, header("user", seq=1), deepest)
    await robot._on_frames("user", name, header("user", seq=2), too_deep)
    assert robot.stats.dropped == before + 1
    assert [m.seq for m in seen] == [1]


@pytest.mark.parametrize(
    "name", ["robot/other-robot/command", "robot/jetbot-01/unknown", "garbage", "a/b/c"]
)
async def test_frames_on_foreign_or_malformed_topics_are_dropped(trio: Trio, name: str) -> None:
    """A frame on the topic of another robot, or on an unknown
    or malformed topic name, is dropped.
    """
    before = trio.robot.stats.dropped
    await trio.robot._on_frames("user", name, header("user"), b"{}")
    assert trio.robot.stats.dropped == before + 1


async def test_a_failing_handler_does_not_break_the_link(trio: Trio) -> None:
    """A handler that raises an error does not stop the delivery of later messages."""
    calls: list[dict] = []

    def handler(message: MeshMessage) -> None:
        """Record the payload, and raise an error for the first message."""
        calls.append(dict(message.payload))
        if len(calls) == 1:
            raise RuntimeError("handler bug")

    trio.robot.on(Topic.COMMAND, handler)
    await trio.user.publish(Topic.COMMAND, {"command": "forward"})
    await trio.user.publish(Topic.COMMAND, {"command": "stop"})
    await eventually(lambda: calls == [{"command": "forward"}, {"command": "stop"}])


async def test_async_handlers_run_one_at_a_time_in_arrival_order(trio: Trio) -> None:
    """Async handlers run one at a time, in the order in which the messages arrived."""
    order: list[str] = []

    async def handler(message: MeshMessage) -> None:
        """Record the start and the end of one message in ``order``, with a short pause between
        them.
        """
        order.append(f"start {message.payload['n']}")
        await asyncio.sleep(0.02)
        order.append(f"end {message.payload['n']}")

    trio.robot.on(Topic.COMMAND, handler)
    for n in range(3):
        await trio.user.publish(Topic.COMMAND, {"n": n})
    await eventually(lambda: len(order) == 6)
    assert order == ["start 0", "end 0", "start 1", "end 1", "start 2", "end 2"]


# ------------------------------------------------------------------ readiness and liveness


async def test_readiness_needs_both_directions_of_every_link(network: MemoryNetwork) -> None:
    """A member is ready only when it hears every peer and every peer reports hearing it.

    With one link that works in one direction only, the two members at its ends stay unready and the
    third becomes ready.
    """
    # Start the three members without linking them yet.
    trio = await start_trio(network.transport(), timings=PATIENT, connect=False)
    try:
        # The user can hear the robot, the robot cannot hear the user.
        network.block(trio.endpoints[U], trio.endpoints[R])
        await trio.connect_all()
        await trio.player.wait_ready(2.0)  # both of the player's edges are whole
        # Give the robot and the user time to become ready, if they could.
        await asyncio.sleep(0.2)
        assert not trio.robot.ready
        assert not trio.user.ready  # it hears the robot, but the robot does not list it
        assert trio.user.peer_alive(R)
        assert "user" not in trio.user.peer_hears(R)

        # Repair the link. Now all three members become ready.
        network.unblock(trio.endpoints[U], trio.endpoints[R])
        await trio.wait_ready(2.0)
    finally:
        await trio.close()


async def test_silent_peer_is_declared_lost_then_recovers(network: MemoryNetwork) -> None:
    """A peer that goes silent is declared lost, and it is declared back when it is heard again."""
    # Start with a short peer timeout, and note which peers the user declares lost and back.
    trio = await start_trio(network.transport(), timings=QUICK_LOSS)
    lost: list[Role] = []
    back: list[Role] = []
    trio.user.on_peer_lost(lost.append)
    trio.user.on_peer_recovered(back.append)
    try:
        await trio.wait_ready()
        # Cut the link from the robot to the user. The user declares the robot lost.
        network.block(trio.endpoints[R], trio.endpoints[U])
        await eventually(lambda: lost == [R], what="user declares the robot lost")
        assert not trio.user.peer_alive(R)
        assert trio.user.peer_alive(P)
        # The user says so in its heartbeats, so the robot learns that it is not heard.
        await eventually(lambda: "robot" not in trio.robot.peer_hears(U))
        assert trio.robot.peer_alive(U)

        # Restore the link. The user hears the robot again, and says so in its heartbeats.
        network.unblock(trio.endpoints[R], trio.endpoints[U])
        await eventually(lambda: back == [R], what="user hears the robot again")
        await eventually(lambda: "robot" in trio.robot.peer_hears(U))
    finally:
        await trio.close()


async def test_goodbye_is_noticed_without_waiting_for_the_timeout(network: MemoryNetwork) -> None:
    """A peer that says goodbye is noticed at once, without waiting for the peer timeout."""
    trio = await start_trio(network.transport(), timings=PATIENT)
    lost: list[Role] = []
    trio.user.on_peer_lost(lost.append)
    try:
        await trio.wait_ready()
        started = time.monotonic()
        await trio.robot.close()
        await eventually(lambda: lost == [R])
        assert time.monotonic() - started < 2.0  # peer_timeout is 30 s
    finally:
        await trio.close()


async def test_lost_messages_show_up_as_sequence_gaps(network: MemoryNetwork) -> None:
    """Messages that were lost on a link show up as a gap in the sequence numbers."""
    trio = await start_trio(network.transport(), timings=PATIENT)
    try:
        await trio.wait_ready()
        # The user receives the first sensor message.
        await trio.robot.publish(Topic.SENSOR, {"n": 1})
        await eventually(lambda: len(trio.inbox[U].payloads(Topic.SENSOR)) == 1)
        # Cut the link to the user while three more messages go out, then restore it and publish a
        # fifth.
        network.block(trio.endpoints[R], trio.endpoints[U])
        for n in (2, 3, 4):
            await trio.robot.publish(Topic.SENSOR, {"n": n})
        network.unblock(trio.endpoints[R], trio.endpoints[U])
        await trio.robot.publish(Topic.SENSOR, {"n": 5})
        # The user got messages 1 and 5 and counts the 3 lost ones. The Player heard all of them.
        await eventually(lambda: len(trio.inbox[U].payloads(Topic.SENSOR)) == 2)
        assert trio.user.stats.gaps[(R, Topic.SENSOR)] == 3
        assert trio.player.stats.gaps[(R, Topic.SENSOR)] == 0
        assert trio.user.stats.received[(R, Topic.SENSOR)] == 2
    finally:
        await trio.close()


# -------------------------------------------------------------------------------- status


async def test_status_provider_fields_and_overrides(trio: Trio) -> None:
    """A status message carries the fields of the status provider, those given to
    ``publish_status``, and the list of peers that the sender hears.
    """
    trio.robot.set_status_provider(lambda: {"state": "idle", "armed": True, "epoch": 3})
    await trio.robot.publish_status(event="safety_stop", state="idle")
    await eventually(lambda: len(trio.inbox[U].events(R)) == 1)
    event = trio.inbox[U].events(R)[0]
    assert event["entity"] == "robot"
    assert (event["state"], event["armed"], event["epoch"]) == ("idle", True, 3)
    assert event["event"] == "safety_stop"
    assert event["hears"] == ["player", "user"]


async def test_periodic_heartbeats_carry_the_provider_fields(trio: Trio) -> None:
    """The periodic status heartbeats carry the fields of the status provider."""
    trio.robot.set_status_provider(lambda: {"state": "moving", "epoch": 9})
    await eventually(
        lambda: any(p.get("epoch") == 9 for p in trio.inbox[P].payloads(Topic.STATUS, R))
    )


# ------------------------------------------------------------------------------- logging


async def test_every_received_message_is_logged(
    trio: Trio, caplog: pytest.LogCaptureFixture
) -> None:
    """Every message a member receives is logged at INFO level with its topic, sender, sequence
    number and payload.
    """
    with caplog.at_level(logging.INFO, logger="user:test"):
        await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
        await eventually(lambda: len(trio.inbox[U].payloads(Topic.SENSOR)) == 1)
    lines = [r.getMessage() for r in caplog.records if r.name == "user:test"]
    assert 'RECV robot/jetbot-01/sensor from=robot seq=1 {"state": 25.5}' in lines


class _LogCapture(logging.Handler):
    """A logging handler that keeps every record it gets."""

    def __init__(self) -> None:
        """Start with no records."""
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the record."""
        self.records.append(record)


@contextlib.contextmanager
def _capture_logger(name: str) -> Iterator[list[logging.LogRecord]]:
    """Collect the records of the logger ``name``, at debug
    level and above, while the block runs.
    """
    logger = logging.getLogger(name)
    logger.setLevel(logging.DEBUG)
    capture = _LogCapture()
    logger.addHandler(capture)
    try:
        yield capture.records
    finally:
        logger.removeHandler(capture)


@contextlib.asynccontextmanager
async def _quiet_pair(network: MemoryNetwork) -> AsyncIterator[tuple[MeshSession, MeshSession]]:
    """A robot session and a user session, linked and ready, where the user logs its heartbeats at
    debug level (quiet mode). Both are closed when the block ends.
    """
    # One transport, and one key for each of the two members.
    transport = network.transport()
    keys = {role: transport.new_identity() for role in (R, U)}
    # The robot session logs its heartbeats as usual.
    robot = MeshSession(
        role=R,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=transport.create_node(keys[R]),
        peers={U: keys[U].public_key},
        timings=FAST,
        label="quiet",
    )
    # The user session is the same except that it logs its heartbeats at debug level.
    user = MeshSession(
        role=U,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=transport.create_node(keys[U]),
        peers={R: keys[R].public_key},
        timings=FAST,
        label="quiet",
        quiet_heartbeats=True,
    )
    # Start both sessions, link them in both directions, and wait until the user is ready.
    try:
        robot_endpoint, user_endpoint = await robot.start(), await user.start()
        await user.connect_peer(R, robot_endpoint)
        await robot.connect_peer(U, user_endpoint)
        await user.wait_ready(2.0)
        yield robot, user
    # Close both sessions, even if the test failed.
    finally:
        await asyncio.gather(robot.close(), user.close())


async def test_quiet_mode_moves_heartbeats_to_debug(network: MemoryNetwork) -> None:
    """In quiet mode heartbeats are logged at debug level, while events stay at info level."""
    # Capture what the quiet user logs while it receives an event and a sensor message from the
    # robot.
    with _capture_logger("user:quiet") as records:
        async with _quiet_pair(network) as (robot, _user):
            await robot.publish_status(event="command_executed")
            await robot.publish(Topic.SENSOR, {"state": 1.0})
            await eventually(lambda: any("sensor" in r.getMessage() for r in records))
    # Sort the received lines into periodic heartbeats and events.
    received = [r for r in records if r.getMessage().startswith("RECV")]
    heartbeats = [
        r for r in received if "status" in r.getMessage() and "event" not in r.getMessage()
    ]
    events = [r for r in received if "command_executed" in r.getMessage()]
    # Heartbeats are logged at debug level, except the goodbye, and events at info level.
    assert heartbeats
    assert all(r.levelno == logging.DEBUG for r in heartbeats if '"offline"' not in r.getMessage())
    assert events
    assert all(r.levelno == logging.INFO for r in events)


# ------------------------------------------------------------------------------ lifecycle


async def test_close_is_idempotent_and_releases_every_node(network: MemoryNetwork) -> None:
    """``close`` can be called twice, releases every node, and makes later publishes fail."""
    trio = await start_trio(network.transport())
    await trio.wait_ready()
    assert network.node_count == 3
    await trio.close()
    await trio.close()
    assert network.node_count == 0
    with pytest.raises(MeshError):
        await trio.robot.publish(Topic.SENSOR, {})


async def test_context_manager_starts_and_closes(network: MemoryNetwork) -> None:
    """A session used in an ``async with`` block starts at its beginning and closes at its end."""
    transport = network.transport()
    keys = {role: transport.new_identity() for role in (R, U)}
    session = MeshSession(
        role=R,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=transport.create_node(keys[R]),
        peers={U: keys[U].public_key},
    )
    async with session:
        assert network.node_count == 1
    assert network.node_count == 0


async def test_misuse_is_rejected(network: MemoryNetwork) -> None:
    """A session refuses misuse: listing its own role as a peer, use before the start, a second
    start, and dialing a role that is not a member.
    """
    transport = network.transport()
    keys = {role: transport.new_identity() for role in Role}
    # A session may not list its own role as a peer.
    with pytest.raises(ValueError, match="own peer"):
        MeshSession(
            role=R,
            robot_id=ROBOT_ID,
            session_id=SESSION_ID,
            node=transport.create_node(keys[R]),
            peers={R: keys[R].public_key},
        )
    # A properly built session refuses to publish or to dial before it has started.
    session = MeshSession(
        role=R,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=transport.create_node(keys[R]),
        peers={U: keys[U].public_key},
    )
    with pytest.raises(MeshError):
        await session.publish(Topic.SENSOR, {})  # not started
    with pytest.raises(MeshError):
        await session.connect_peer(U, "tcp://memory-node-1:1")  # not started
    # After the start, a second start is refused, and so is dialing a role that is not a member.
    await session.start()
    try:
        with pytest.raises(MeshError):
            await session.start()
        with pytest.raises(ValueError, match="not a member"):
            await session.connect_peer(P, "tcp://memory-node-1:1")
        # Dialing a peer works, and dialing the same peer again changes nothing.
        await session.connect_peer(U, "tcp://memory-node-99:1")
        await session.connect_peer(U, "tcp://memory-node-99:1")  # idempotent
    finally:
        await session.close()


async def test_a_cancelled_close_still_releases_the_node(network: MemoryNetwork) -> None:
    """A close whose caller is cancelled still releases the node, and a later close returns only
    when the node is released.
    """
    # Build a session whose node finishes closing only when the test opens the gate.
    gate = asyncio.Event()
    transport = GatedCloseTransport(network.transport(), gate)
    session = MeshSession(
        role=R,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=transport.create_node(transport.new_identity()),
        peers={U: "user-key", P: "player-key"},
        timings=FAST,
    )
    # Start the session, begin closing it, and cancel that caller while the node is closing.
    await session.start()
    impatient = asyncio.create_task(session.close())
    await transport.closing.wait()
    impatient.cancel()
    await asyncio.gather(impatient, return_exceptions=True)
    assert network.node_count == 1  # the teardown goes on without the caller that gave up

    # A second caller waits until the node is really released.
    patient = asyncio.create_task(session.close())
    await asyncio.sleep(0.02)
    assert not patient.done()  # close() returns when the node is released, and no earlier
    # Open the gate. The node is released, the second caller returns, and publishing is refused.
    gate.set()
    await patient
    assert network.node_count == 0
    assert transport.closed_nodes == 1
    with pytest.raises(MeshError):
        await session.publish(Topic.SENSOR, {"state": 1.0})


@pytest.mark.parametrize(
    "timings",
    [
        {"status_interval": 0.0},
        {"status_interval": -1.0},
        {"handshake_interval": float("nan")},
        {"peer_timeout": float("inf")},
        {"peer_timeout": True},
        {"status_interval": "1"},
    ],
)
def test_timings_that_would_spin_or_stall_a_member_are_refused(timings: dict) -> None:
    """Timings that are zero, negative, NaN, infinite, a bool or a string are refused, because they
    would make a member spin or stall.
    """
    with pytest.raises(ValueError, match="must be a positive number"):
        MeshTimings(**timings)
