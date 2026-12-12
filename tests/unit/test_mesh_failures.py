"""MeshSession when something around it fails: its node, a status, a handler or a peer."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Collection

import pytest

from common.errors import MessageTooLarge
from common.mesh import MeshSession, MeshTimings
from common.pubsub.base import MAX_FRAME_BYTES, MessageHandler, PubSubNode
from common.pubsub.memory import MemoryNetwork
from common.topics import Role, Topic, topic_name
from tests.helpers import ROBOT_ID, SESSION_ID, eventually, start_trio

R, U = Role.ROBOT, Role.USER
# Readiness is quick, and no peer is declared lost for silence during a test.
PATIENT = MeshTimings(status_interval=0.05, handshake_interval=0.01, peer_timeout=30.0)
# The bound of a wait that the test expects to finish. A slow CI machine needs the margin.
WAIT = 5.0
LABEL = "failures"
# A status field too large for one frame.
TOO_LARGE = "x" * MAX_FRAME_BYTES


class FakeNode(PubSubNode):
    """A node without peers. It accepts every publish and notes that it was closed."""

    def __init__(self) -> None:
        """Start open, with ``closed`` unset."""
        self.closed = False

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Return a made up endpoint."""
        return "tcp://fake-node:1"

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Accept a link to a peer and do nothing with it."""
        return None

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Accept the message and send it nowhere."""
        return None

    async def close(self) -> None:
        """Record that the node was closed."""
        self.closed = True


class RefusingNode(FakeNode):
    """Holds the first sensor message until ``refuse`` is set, then refuses it as too large.

    A node may refuse a message after a wait. Meanwhile a later message can take the next
    sequence number.
    """

    def __init__(self) -> None:
        """Create the events that show the first sensor message is held and that let the test refuse
        it.
        """
        super().__init__()
        self.holding = asyncio.Event()
        self.refuse = asyncio.Event()

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Hold the first sensor message until ``refuse`` is set, then refuse it as too large.

        Every other message is accepted at once.
        """
        if topic.endswith("/sensor") and not self.holding.is_set():
            self.holding.set()
            await self.refuse.wait()
            raise MessageTooLarge("the node refused the message after a wait")


class DeafNode(FakeNode):
    """Holds the first message, which is a heartbeat, and swallows the cancellation of its wait.

    Before Python 3.12, ``asyncio.wait_for`` can return normally although its caller was
    cancelled (see ``common.tasks.wait_for``). A library that uses it inside ``publish``
    loses the cancellation in the same way.
    """

    def __init__(self) -> None:
        """Create the event that shows the first message is held, and a count of the cancellations
        swallowed.
        """
        super().__init__()
        self.holding = asyncio.Event()
        self.cancellations = 0

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Hold the first message forever and swallow the cancellation that ends the wait.

        Later messages are accepted at once.
        """
        if self.holding.is_set():
            return
        self.holding.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancellations += 1  # and the cancellation goes no further


def robot_session(node: PubSubNode) -> MeshSession:
    """Build a robot ``MeshSession`` on ``node``, with a user and a Player as its peers and patient
    timings.
    """
    return MeshSession(
        role=R,
        robot_id=ROBOT_ID,
        session_id=SESSION_ID,
        node=node,
        peers={U: "user-key", Role.PLAYER: "player-key"},
        timings=PATIENT,
        label=LABEL,
    )


def status_frame(seq: int, state: str) -> tuple[str, bytes, bytes]:
    """A status frame of the robot, as a peer's node hands it to the session."""
    header = {"sender": R.value, "session": SESSION_ID, "seq": seq, "ts_ns": 1}
    return (
        topic_name(ROBOT_ID, Topic.STATUS),
        json.dumps(header).encode(),
        json.dumps({"entity": R.value, "state": state}).encode(),
    )


# ------------------------------------------------------------------------------ the node


async def test_a_refused_message_keeps_its_number_once_a_later_one_took_the_next() -> None:
    """A message that the node refuses after a wait keeps its sequence number when a later message
    took the next one, so no number is used twice.
    """
    # Start a robot on a node that holds its first sensor message.
    node = RefusingNode()
    robot = robot_session(node)
    await robot.start()
    try:
        # Publish a first sample that the node holds, then a second one that goes through as number
        # 2.
        first = asyncio.create_task(robot.publish(Topic.SENSOR, {"state": 1.0}))
        await asyncio.wait_for(node.holding.wait(), WAIT)
        assert await robot.publish(Topic.SENSOR, {"state": 2.0}) == 2
        # Release the first sample, which the node refuses as too large.
        node.refuse.set()
        with pytest.raises(MessageTooLarge):
            await asyncio.wait_for(first, WAIT)
        # Number 1 stays used: receivers count it as lost, and no later message repeats it.
        assert robot.last_sequence(Topic.SENSOR) == 2
        # The next sample takes number 3, and only the two that left count as sent.
        assert await robot.publish(Topic.SENSOR, {"state": 3.0}) == 3
        assert robot.stats.sent[Topic.SENSOR] == 2
    finally:
        await robot.close()
    assert node.closed


async def test_a_heartbeat_whose_cancellation_is_lost_still_ends_when_the_session_closes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A heartbeat that the node holds and whose cancellation it swallows still ends when the
    session closes. The close does not wait for a second cancellation.
    """
    node = DeafNode()
    robot = robot_session(node)
    await robot.start()
    await asyncio.wait_for(node.holding.wait(), WAIT)  # the first heartbeat is in the node
    with caplog.at_level(logging.WARNING, logger=f"robot:{LABEL}"):
        await asyncio.wait_for(robot.close(), WAIT)
    assert node.cancellations == 1
    assert node.closed
    # The loop ended on the closed flag. Without it, the task set would have waited for the
    # heartbeat task for seconds and then named it in a warning.
    assert "cancelling again" not in caplog.text


# ---------------------------------------------------------------------------- the status


async def test_a_heartbeat_too_large_to_send_is_skipped_and_the_next_one_goes_out(
    network: MemoryNetwork, caplog: pytest.LogCaptureFixture
) -> None:
    """A heartbeat whose status is too large to send is skipped with a debug line, and the next
    heartbeat goes out once the status fits.
    """
    # Start the three sessions. The robot reports a status field that is too large for one frame.
    trio = await start_trio(network.transport(), timings=PATIENT)
    fields = {"blob": TOO_LARGE}
    trio.robot.set_status_provider(lambda: fields)

    def user_heard(blob: str) -> bool:
        """Return True if the user has received a status of the robot whose ``blob`` field equals
        ``blob``.
        """
        return any(p.get("blob") == blob for p in trio.inbox[U].payloads(Topic.STATUS, R))

    try:
        # Wait for a skipped heartbeat, then shrink the field and wait until the user hears the next
        # heartbeat.
        with caplog.at_level(logging.DEBUG, logger="robot:test"):
            await eventually(lambda: "status heartbeat skipped" in caplog.text, what="a skip")
            fields["blob"] = "fits"
            await eventually(lambda: user_heard("fits"), what="the next heartbeat")
        # Each skip is logged at debug level and names the size limit.
        skipped = [r for r in caplog.records if "status heartbeat skipped" in r.getMessage()]
        assert {r.levelno for r in skipped} == {logging.DEBUG}
        assert "exceeds the limit" in skipped[0].getMessage()
    finally:
        await trio.close()


async def test_a_goodbye_too_large_to_send_does_not_keep_close_from_releasing_the_node(
    network: MemoryNetwork, caplog: pytest.LogCaptureFixture
) -> None:
    """A goodbye that is too large to send is logged, and ``close`` still releases the node of the
    robot.
    """
    trio = await start_trio(network.transport(), timings=PATIENT)
    try:
        trio.robot.set_status_provider(lambda: {"blob": TOO_LARGE})
        with caplog.at_level(logging.DEBUG, logger="robot:test"):
            await asyncio.wait_for(trio.robot.close(), WAIT)
        assert network.node_count == 2  # the robot's node is gone, the others stay
        assert "could not publish the offline status" in caplog.text
    finally:
        await trio.close()


# ----------------------------------------------------------------------------- the peers


async def test_a_peer_handler_that_raises_is_logged_and_the_next_one_still_runs(
    network: MemoryNetwork, caplog: pytest.LogCaptureFixture
) -> None:
    """A handler for the loss of a peer that raises is logged once with its traceback, and the
    handlers registered after it still run.
    """
    # Start the three sessions, then register a handler that raises and one that works on the user.
    trio = await start_trio(network.transport(), timings=PATIENT)
    lost: list[Role] = []

    def broken(role: Role) -> None:
        """Fail as a handler with a bug would."""
        raise RuntimeError("a bug in a peer handler")

    trio.user.on_peer_lost(broken)
    trio.user.on_peer_lost(lost.append)
    try:
        # Wait until the three sessions have met.
        await trio.wait_ready()
        # The robot says goodbye. Both handlers are called, and the failure of the first is logged.
        with caplog.at_level(logging.ERROR, logger="user:test"):
            await trio.robot.close()  # the robot says goodbye
            await eventually(lambda: lost == [R], what="the handler after the broken one")
        # The failure is logged once, with its traceback.
        failures = [r for r in caplog.records if r.getMessage() == "peer handler failed for robot"]
        assert len(failures) == 1
        assert failures[0].exc_info is not None
    finally:
        await trio.close()


async def test_a_peer_is_reported_lost_once_however_many_goodbyes_it_sends(
    network: MemoryNetwork, caplog: pytest.LogCaptureFixture
) -> None:
    """A peer that sends several goodbyes is reported lost once, and every goodbye still counts as
    received.
    """
    # No links: the user hears only the frames this test hands to it.
    trio = await start_trio(network.transport(), timings=PATIENT, connect=False)
    lost: list[Role] = []
    # Count the losses that the user reports.
    trio.user.on_peer_lost(lost.append)
    try:
        with caplog.at_level(logging.INFO, logger="user:test"):
            # Hear the robot online, then hear it say goodbye twice.
            await trio.user._on_frames(R.value, *status_frame(1, "online"))
            assert trio.user.peer_alive(R)
            for seq in (2, 3):
                await trio.user._on_frames(R.value, *status_frame(seq, "offline"))
        # The loss is reported once, with the reason goodbye, and all three frames count as
        # received.
        assert lost == [R]
        reports = [r.getMessage() for r in caplog.records if "peer robot lost" in r.getMessage()]
        assert reports == ["peer robot lost: said goodbye"]
        assert trio.user.stats.received[(R, Topic.STATUS)] == 3  # every goodbye arrived
    finally:
        await trio.close()
