"""MeshParticipant: the entity side of the session handshake, with the test as the cloud."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Collection

import pytest

from common.errors import ChannelClosed
from common.mesh import MeshSession
from common.participant import LOCAL_CLOSE, SETUP_FAILED, MeshParticipant
from common.protocol import (
    Heartbeat,
    MeshReady,
    Message,
    PeerDescriptor,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
    SessionPeers,
    SessionReady,
)
from common.pubsub.base import MessageHandler, NodeIdentity, PubSubNode, Transport
from common.pubsub.memory import MemoryNetwork, MemoryPubSubNode, MemoryTransport
from common.topics import Role, Topic
from tests.helpers import ROBOT_ID, SESSION_ID, GatedCloseTransport, eventually

R, U, P = Role.ROBOT, Role.USER, Role.PLAYER
# The bound of a wait that the test expects to finish. A slow CI machine needs the margin.
WAIT = 5.0
# The participant logs under this name: the role and the label of ``Member``.
LOGGER = "robot:test"


class Member:
    """One participant plus a record of what it sent and which hooks ran."""

    def __init__(self, role: Role, transport: Transport) -> None:
        """Create a participant for ``role`` on ``transport``, with its sends and its hook calls
        recorded.
        """
        self.role = role
        # A new key for this member, and the records that the test reads afterwards.
        self.identity = transport.new_identity()
        self.sent: list[Message] = []
        self.hooks: list[tuple] = []
        self.fail_send = False
        # The participant under test. Each hook appends a record of its call to ``hooks``.
        self.participant = MeshParticipant(
            role=role,
            label="test",
            identity=self.identity,
            transport=transport,
            send=self._send,
            configure=lambda session, offer: self.hooks.append(("configure", offer.command_ttl)),
            on_active=lambda session: self.hooks.append(("active", session.session_id)),
            on_end=lambda reason, detail: self.hooks.append(("end", reason, detail)),
        )

    async def _send(self, message: Message) -> None:
        """Record the message, or raise ``ChannelClosed`` when the
        test has cut the control channel.
        """
        if self.fail_send:
            raise ChannelClosed("control channel is gone")
        self.sent.append(message)

    def sent_of(self, kind: type) -> list:
        """The messages sent so far that are of type ``kind``."""
        return [m for m in self.sent if isinstance(m, kind)]

    @property
    def endpoint(self) -> str:
        """The pub/sub endpoint that this member reported in its ``session_ready``."""
        return self.sent_of(SessionReady)[0].endpoint


class Cloud:
    """Drives three members through the handshake the way the cloud service does."""

    def __init__(self, network: MemoryNetwork) -> None:
        """Create one member for each role on a shared in memory transport."""
        self.network = network
        self.transport = network.transport()
        self.members = {role: Member(role, self.transport) for role in Role}

    def offer(
        self, role: Role, *, session_id: str = SESSION_ID, known: Collection[Role] = ()
    ) -> SessionOffer:
        """The ``session_offer`` for ``role``.

        Peers in ``known`` are listed with their endpoint, as the cloud service does for members
        that are already ready.
        """
        # Describe the two other members. A peer has an endpoint only if it is already known.
        peers = {
            other.value: PeerDescriptor(
                public_key=self.members[other].identity.public_key,
                endpoint=self.members[other].endpoint if other in known else None,
            )
            for other in Role
            if other is not role
        }
        # Build the offer with short timings and a command lease of 3 seconds.
        return SessionOffer(
            session_id=session_id,
            robot_id=ROBOT_ID,
            role=role.value,
            peers=peers,
            status_interval=0.05,
            handshake_interval=0.01,
            peer_timeout=0.3,
            command_ttl=3.0,
        )

    def peers(self, role: Role, others: Collection[Role]) -> SessionPeers:
        """The ``session_peers`` message that lists ``others`` with their keys and endpoints."""
        return SessionPeers(
            session_id=SESSION_ID,
            peers={
                other.value: PeerDescriptor(
                    public_key=self.members[other].identity.public_key,
                    endpoint=self.members[other].endpoint,
                )
                for other in others
            },
        )

    async def handshake(self) -> None:
        """Send every offer and every list of peers, in the order of the cloud service."""
        m = self.members
        await m[P].participant.handle(self.offer(P))
        await m[R].participant.handle(self.offer(R, known=[P]))
        await m[U].participant.handle(self.offer(U, known=[P]))
        await m[P].participant.handle(self.peers(P, [R, U]))
        await m[R].participant.handle(self.peers(R, [U]))
        await m[U].participant.handle(self.peers(U, [R]))

    async def run_to_mesh_ready(self) -> None:
        """Run the handshake and wait until every member has sent its ``mesh_ready``."""
        await self.handshake()
        for member in self.members.values():
            await eventually(
                lambda member=member: member.sent_of(MeshReady) != [],
                what=f"{member.role.value} reports mesh_ready",
            )

    async def activate(self) -> None:
        """Send ``session_active`` to every member."""
        for member in self.members.values():
            await member.participant.handle(SessionActive(session_id=SESSION_ID))

    async def close(self) -> None:
        """Close every participant."""
        await asyncio.gather(*(m.participant.close() for m in self.members.values()))


@pytest.fixture
async def cloud(network: MemoryNetwork) -> AsyncIterator[Cloud]:
    """Three members and the driver that plays the cloud service, on a fresh in memory network,
    closed after the test.
    """
    cloud = Cloud(network)
    yield cloud
    await cloud.close()


async def test_full_handshake_reaches_active_on_all_three(cloud: Cloud) -> None:
    """The full handshake brings all three members to active, each having sent ``session_ready`` and
    then ``mesh_ready``.
    """
    await cloud.run_to_mesh_ready()
    for member in cloud.members.values():
        assert [type(m) for m in member.sent] == [SessionReady, MeshReady]
        assert member.sent_of(MeshReady)[0].session_id == SESSION_ID
        assert not member.participant.active
    await cloud.activate()
    for member in cloud.members.values():
        assert member.participant.active
        assert member.hooks == [("configure", 3.0), ("active", SESSION_ID)]
    assert cloud.network.node_count == 3


async def test_the_pub_sub_server_is_up_before_session_ready_is_sent(cloud: Cloud) -> None:
    """A member starts its pub/sub server before it sends ``session_ready``, so the endpoint it
    reports is live.
    """
    player = cloud.members[P]
    await player.participant.handle(cloud.offer(P))
    assert cloud.network.node_count == 1
    assert player.sent == [SessionReady(session_id=SESSION_ID, endpoint=player.endpoint)]


async def test_session_closed_runs_the_hook_and_releases_the_node(cloud: Cloud) -> None:
    """``session_closed`` runs the end hook, drops the session and releases the node, and a repeated
    close message changes nothing.
    """
    await cloud.run_to_mesh_ready()
    await cloud.activate()
    robot = cloud.members[R]
    closed = SessionClosed(session_id=SESSION_ID, reason="user_requested", detail="bye")
    assert await robot.participant.handle(closed) is True
    assert robot.hooks[-1] == ("end", "user_requested", "bye")
    assert robot.participant.session is None
    assert not robot.participant.active
    assert cloud.network.node_count == 2
    # A repeated close for the finished session is ignored.
    await robot.participant.handle(closed)
    assert [h for h in robot.hooks if h[0] == "end"] == [("end", "user_requested", "bye")]


async def test_local_close_reports_the_given_reason(cloud: Cloud) -> None:
    """A local close runs the end hook with the reason ``LOCAL_CLOSE``, and a close with no session
    runs no hook.
    """
    await cloud.run_to_mesh_ready()
    robot = cloud.members[R]
    await robot.participant.close()
    assert robot.hooks[-1] == ("end", LOCAL_CLOSE, "")
    await robot.participant.close("control_lost", "socket closed")  # no session: no hook
    assert [h for h in robot.hooks if h[0] == "end"] == [("end", LOCAL_CLOSE, "")]


async def test_a_member_can_join_a_new_session_after_the_previous_one_ended(cloud: Cloud) -> None:
    """A member can join a new session after the previous one ended."""
    robot = cloud.members[R]
    await robot.participant.handle(cloud.offer(R, session_id="first"))
    await robot.participant.handle(SessionClosed(session_id="first", reason="user_requested"))
    await robot.participant.handle(cloud.offer(R, session_id="second"))
    assert [m.session_id for m in robot.sent_of(SessionReady)] == ["first", "second"]
    assert robot.participant.session is not None
    assert robot.participant.session.session_id == "second"
    assert cloud.network.node_count == 1


async def test_messages_for_another_session_are_ignored(cloud: Cloud) -> None:
    """Messages that name another session are ignored."""
    await cloud.run_to_mesh_ready()
    robot = cloud.members[R]
    await robot.participant.handle(SessionActive(session_id="stale"))
    assert not robot.participant.active
    await robot.participant.handle(SessionClosed(session_id="stale", reason="user_requested"))
    assert robot.participant.session is not None
    await robot.participant.handle(SessionPeers(session_id="stale", peers={}))
    assert all(h[0] != "end" for h in robot.hooks)


async def test_a_second_offer_is_refused_and_the_running_session_survives(cloud: Cloud) -> None:
    """A second offer is refused with ``session_failed``, and the running session goes on."""
    robot = cloud.members[R]
    await robot.participant.handle(cloud.offer(R))
    await robot.participant.handle(cloud.offer(R, session_id="other"))
    failures = robot.sent_of(SessionFailed)
    assert [f.session_id for f in failures] == ["other"]
    assert robot.participant.session is not None
    assert robot.participant.session.session_id == SESSION_ID


async def test_an_offer_for_another_role_is_refused(cloud: Cloud) -> None:
    """An offer meant for another role is refused with ``session_failed`` and starts nothing."""
    robot = cloud.members[R]
    await robot.participant.handle(cloud.offer(U))
    assert [type(m) for m in robot.sent] == [SessionFailed]
    assert robot.participant.session is None
    assert cloud.network.node_count == 0


async def test_an_offer_naming_an_unknown_role_is_refused(cloud: Cloud) -> None:
    """An offer that lists an unknown role as a peer is refused with ``session_failed``."""
    robot = cloud.members[R]
    offer = cloud.offer(R)
    broken = SessionOffer(**{**offer.__dict__, "peers": {"observer": PeerDescriptor("key")}})
    await robot.participant.handle(broken)
    assert [type(m) for m in robot.sent] == [SessionFailed]
    assert robot.participant.session is None


class _BrokenNode(PubSubNode):
    """A pub/sub node whose ``start`` always fails, as when the address is already in use."""

    def __init__(self) -> None:
        """Start with the node not closed."""
        self.closed = False

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Fail like a server that cannot bind its address."""
        raise OSError("address already in use")

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Never called, because the node cannot start. Raise ``AssertionError`` if it is."""
        raise AssertionError("unreachable")

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Never called, because the node cannot start. Raise ``AssertionError`` if it is."""
        raise AssertionError("unreachable")

    async def close(self) -> None:
        """Remember that the node was closed."""
        self.closed = True


class _BrokenTransport(Transport):
    """A transport whose nodes cannot start."""

    def __init__(self) -> None:
        """Start with no nodes made."""
        self.nodes: list[_BrokenNode] = []

    def new_identity(self) -> NodeIdentity:
        """A fixed key pair."""
        return NodeIdentity("public", "secret")

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """Make a broken node and remember it."""
        self.nodes.append(_BrokenNode())
        return self.nodes[-1]


async def test_a_node_that_cannot_start_is_reported_and_cleaned_up(cloud: Cloud) -> None:
    """A node that cannot start is reported with ``session_failed``, closed, and the session is
    dropped.
    """
    transport = _BrokenTransport()
    member = Member(R, transport)
    await member.participant.handle(cloud.offer(R))
    failures = member.sent_of(SessionFailed)
    assert len(failures) == 1
    assert "address already in use" in failures[0].reason
    assert member.participant.session is None
    assert transport.nodes[0].closed


async def test_a_failing_configure_hook_is_reported(cloud: Cloud) -> None:
    """A ``configure`` hook that raises is reported with ``session_failed``, and the node is
    released.
    """

    def configure(session: MeshSession, offer: SessionOffer) -> None:
        """Fail like a driver that cannot be found."""
        raise RuntimeError("driver not found")

    sent: list[Message] = []

    async def send(message: Message) -> None:
        """Keep the message that the participant sends."""
        sent.append(message)

    # Build a participant whose configure hook fails.
    participant = MeshParticipant(
        role=R,
        label="test",
        identity=cloud.transport.new_identity(),
        transport=cloud.transport,
        send=send,
        configure=configure,
    )
    # Offer it the session. The failure is reported to the cloud service, and no node is left.
    await participant.handle(cloud.offer(R))
    assert [type(m) for m in sent] == [SessionFailed]
    assert "driver not found" in sent[0].reason
    assert cloud.network.node_count == 0


async def test_a_dead_control_channel_during_the_offer_discards_the_session(cloud: Cloud) -> None:
    """A control channel that dies while the participant answers the offer raises ``ChannelClosed``
    to the caller, ends the session and leaves no node.
    """
    robot = cloud.members[R]
    robot.fail_send = True
    with pytest.raises(ChannelClosed):
        await robot.participant.handle(cloud.offer(R))
    assert robot.participant.session is None
    assert cloud.network.node_count == 0


async def test_losing_a_peer_before_activation_withdraws_readiness(cloud: Cloud) -> None:
    """Losing a peer before activation withdraws readiness: the member reports ``session_failed``
    and names the peer.
    """
    await cloud.run_to_mesh_ready()
    robot, user = cloud.members[R], cloud.members[U]
    await user.participant.close()  # the user says goodbye on the mesh
    await eventually(lambda: robot.sent_of(SessionFailed) != [])
    failure = robot.sent_of(SessionFailed)[0]
    assert failure.session_id == SESSION_ID
    assert "user" in failure.reason


def hold_the_ready_reports(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Hold every report of a ready mesh after the mesh became ready, until the event is set."""
    report = asyncio.Event()
    wait_ready = MeshSession.wait_ready

    async def ready_then_held(session: MeshSession, timeout: float | None = None) -> None:
        """Wait until the mesh is ready, then wait until the test releases the report."""
        await wait_ready(session, timeout)
        await report.wait()

    monkeypatch.setattr(MeshSession, "wait_ready", ready_then_held)
    return report


async def test_a_peer_lost_before_mesh_ready_left_is_reported_in_its_place(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A peer lost after the mesh became ready and before ``mesh_ready`` was sent is reported with
    ``session_failed`` in place of ``mesh_ready``.
    """
    # The mesh became ready, and the task that reports it has not run yet. A peer that drops
    # in that moment must not be followed by a mesh_ready for links that are gone.
    # Hold back every ``mesh_ready`` report until the test releases it.
    report = hold_the_ready_reports(monkeypatch)
    robot, user = cloud.members[R], cloud.members[U]
    # Run the handshake until the mesh of the robot is ready.
    await cloud.handshake()
    session = robot.participant.session
    assert session is not None
    await eventually(lambda: session.ready, what="the robot's mesh is ready")
    # The user says goodbye, and the robot notices the loss.
    await user.participant.close()  # the user says goodbye on the mesh
    await eventually(lambda: not session.peer_alive(U), what="the robot noticed the loss")
    # Release the held report. The robot sends ``session_failed`` where ``mesh_ready`` would have
    # gone.
    report.set()
    await eventually(lambda: len(robot.sent) == 2, what="the robot's report")
    assert [type(m) for m in robot.sent] == [SessionReady, SessionFailed]
    assert "user" in robot.sent[1].reason


async def test_the_report_names_the_first_of_two_peers_lost_before_mesh_ready_left(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When two peers are lost before ``mesh_ready`` was sent, the failure report names the first
    one lost.
    """
    # Hold back the report, and run the handshake until the mesh of the robot is ready.
    report = hold_the_ready_reports(monkeypatch)
    robot = cloud.members[R]
    await cloud.handshake()
    session = robot.participant.session
    assert session is not None
    await eventually(lambda: session.ready, what="the robot's mesh is ready")
    for peer in (U, P):  # both say goodbye on the mesh, the user first
        await cloud.members[peer].participant.close()
        await eventually(lambda peer=peer: not session.peer_alive(peer), what=f"{peer.value} lost")
    # Release the held report. The robot names the user, the first peer it lost.
    report.set()
    await eventually(lambda: len(robot.sent) == 2, what="the robot's report")
    assert [type(m) for m in robot.sent] == [SessionReady, SessionFailed]
    assert robot.sent[1].reason == "lost user before activation"


async def test_losing_a_peer_after_activation_is_left_to_the_entity(cloud: Cloud) -> None:
    """A peer lost after activation does not fail the session: the entity decides what to do, and
    the member stays active.
    """
    await cloud.run_to_mesh_ready()
    await cloud.activate()
    robot, user = cloud.members[R], cloud.members[U]
    lost: list[Role] = []
    assert robot.participant.session is not None
    robot.participant.session.on_peer_lost(lost.append)
    await user.participant.close()
    await eventually(lambda: lost == [U])
    await asyncio.sleep(0.05)
    assert robot.sent_of(SessionFailed) == []
    assert robot.participant.active


async def test_messages_that_are_not_session_messages_are_left_to_the_caller(cloud: Cloud) -> None:
    """A message that is not a session message makes ``handle`` return False, so the caller can deal
    with it.
    """
    assert await cloud.members[R].participant.handle(Heartbeat(seq=1)) is False


async def test_async_hooks_are_awaited(cloud: Cloud) -> None:
    """Async hooks are awaited: both ``on_active`` and ``on_end`` run to their end."""
    # Record the hook calls and the messages that the participant sends.
    calls: list[str] = []
    sent: list[Message] = []

    async def send(message: Message) -> None:
        """Keep the message that the participant sends."""
        sent.append(message)

    async def on_active(session: MeshSession) -> None:
        """Record the activation after one turn of the event loop."""
        await asyncio.sleep(0)
        calls.append("active")

    async def on_end(reason: str, detail: str) -> None:
        """Record the end of the session, with its reason, after one turn of the event loop."""
        await asyncio.sleep(0)
        calls.append(f"end {reason}")

    # Build a participant with the async hooks.
    participant = MeshParticipant(
        role=R,
        label="test",
        identity=cloud.transport.new_identity(),
        transport=cloud.transport,
        send=send,
        on_active=on_active,
        on_end=on_end,
    )
    # Offer, activate and close the session in turn.
    await participant.handle(cloud.offer(R))
    await participant.handle(SessionActive(session_id=SESSION_ID))
    await participant.handle(SessionClosed(session_id=SESSION_ID, reason="server_shutdown"))
    # Both hooks ran to their end, in order.
    assert calls == ["active", "end server_shutdown"]


async def test_handlers_registered_in_configure_receive_data(cloud: Cloud) -> None:
    """A topic handler registered in the ``configure`` hook receives the data that peers publish."""
    received: list[dict] = []
    sent: list[Message] = []

    async def send(message: Message) -> None:
        """Keep the message in ``sent``.

        The test does not use it, because the Player sends through its member.
        """
        sent.append(message)

    def configure(session: MeshSession, offer: SessionOffer) -> None:
        """Register a handler that records the payload of every sensor message."""
        session.on(Topic.SENSOR, lambda m: received.append(dict(m.payload)))

    # Give the Player a participant whose configure hook listens for sensor messages.
    player = cloud.members[P]
    player.participant = MeshParticipant(
        role=P,
        label="test",
        identity=player.identity,
        transport=cloud.transport,
        send=player._send,
        configure=configure,
    )
    await cloud.run_to_mesh_ready()
    # The robot publishes sensor data, and the handler that the Player registered in its configure
    # hook receives it.
    robot_session = cloud.members[R].participant.session
    assert robot_session is not None
    await robot_session.publish(Topic.SENSOR, {"state": 25.5})
    await eventually(lambda: received == [{"state": 25.5}])


async def test_everyone_who_ends_a_session_waits_for_the_same_teardown(cloud: Cloud) -> None:
    """Everyone who ends a session waits for the same teardown, and a new offer is refused until
    that teardown is over.
    """
    # Give the robot a transport whose nodes finish closing only when the gate opens, and offer it a
    # session.
    gate = asyncio.Event()
    robot = cloud.members[R] = Member(R, GatedCloseTransport(cloud.transport, gate))
    await robot.participant.handle(cloud.offer(R))
    assert cloud.network.node_count == 1

    # The cloud closes the session and the control connection drops at the same moment.
    closed = SessionClosed(session_id=SESSION_ID, reason="user_requested")
    from_cloud = asyncio.create_task(robot.participant.handle(closed))
    await asyncio.sleep(0)
    local = asyncio.create_task(robot.participant.close("control_lost"))
    await asyncio.sleep(0.02)
    assert not from_cloud.done()
    assert not local.done()

    local.cancel()  # one of them gives up waiting, which interrupts nothing
    await asyncio.gather(local, return_exceptions=True)
    # A late caller joins the same teardown and waits as well.
    late = asyncio.create_task(robot.participant.close())
    await asyncio.sleep(0.02)
    assert not late.done()
    assert cloud.network.node_count == 1

    # A new session has to wait until the old one is gone.
    await robot.participant.handle(cloud.offer(R, session_id="next"))
    assert robot.sent_of(SessionFailed)[-1].session_id == "next"

    # Open the gate. The teardown finishes and every waiting caller returns.
    gate.set()
    await asyncio.gather(from_cloud, late)
    assert cloud.network.node_count == 0
    assert robot.participant.session is None
    # The hook ran once, with the reason of whoever asked first.
    assert [h for h in robot.hooks if h[0] == "end"] == [("end", "user_requested", "")]

    # A new offer is accepted once the teardown is over.
    await robot.participant.handle(cloud.offer(R, session_id="after"))
    assert robot.sent_of(SessionReady)[-1].session_id == "after"
    gate.set()


async def test_an_offer_with_timings_that_cannot_work_is_refused(cloud: Cloud) -> None:
    """An offer whose timings cannot work, such as a zero interval or an infinite timeout, is
    refused with ``session_failed`` and leaves no node.
    """
    robot = cloud.members[R]
    offer = cloud.offer(R)
    for broken in ({"status_interval": 0.0}, {"peer_timeout": float("inf")}):
        await robot.participant.handle(dataclasses.replace(offer, **broken))
        assert "must be a positive number" in robot.sent_of(SessionFailed)[-1].reason
    assert robot.participant.session is None
    assert cloud.network.node_count == 0


class Held:
    """Holds back one kind of control message of a member until ``release`` is set."""

    def __init__(self, member: Member, kind: type[Message]) -> None:
        """Wrap the send of ``member`` so that a message of type ``kind`` waits until ``release`` is
        set.
        """
        self.entered, self.release = asyncio.Event(), asyncio.Event()
        send = member.participant._send

        async def slow(message: Message) -> None:
            """Hold a message of the held kind until the test releases it, then send it as usual."""
            if isinstance(message, kind):
                self.entered.set()
                await self.release.wait()
            await send(message)

        member.participant._send = slow


def tasks_named(name: str) -> list[asyncio.Task]:
    """The tasks that are alive now and have this name."""
    return [task for task in asyncio.all_tasks() if task.get_name() == name]


async def test_a_close_while_the_offer_is_still_answered_leaves_no_task_behind(
    cloud: Cloud,
) -> None:
    """A close while the offer is still being answered leaves no ``player-report-ready`` task
    behind.
    """
    member = cloud.members[P]
    held = Held(member, SessionReady)
    answering = asyncio.create_task(member.participant.handle(cloud.offer(P)))
    await asyncio.wait_for(held.entered.wait(), 1.0)
    await member.participant.close()
    held.release.set()
    await answering
    assert member.participant.session is None
    assert tasks_named("player-report-ready") == []
    assert cloud.network.node_count == 0


async def test_a_close_while_the_offer_is_still_answered_dials_no_known_peer(
    cloud: Cloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A close while the offer is still being answered dials no peer, even one whose endpoint is
    known.
    """
    # The robot takes its offer first, so the Player is offered a peer whose endpoint is known.
    await cloud.members[R].participant.handle(cloud.offer(R))
    # Spy on every peer that a session dials.
    dialled: list[Role] = []
    dial = MeshSession.connect_peer

    async def spy(session: MeshSession, role: Role, endpoint: str) -> None:
        """Record the role being dialed, then dial as usual."""
        dialled.append(role)
        await dial(session, role, endpoint)

    monkeypatch.setattr(MeshSession, "connect_peer", spy)
    # The Player takes its offer, which names the endpoint of the robot. Its answer is held back.
    member = cloud.members[P]
    held = Held(member, SessionReady)
    answering = asyncio.create_task(member.participant.handle(cloud.offer(P, known=[R])))
    await asyncio.wait_for(held.entered.wait(), WAIT)
    # Close the Player while the answer is held, then let the answer go.
    await member.participant.close()
    held.release.set()
    await asyncio.wait_for(answering, WAIT)
    # No peer was dialed, and the session is gone.
    assert dialled == []
    assert member.participant.session is None


async def test_a_withdrawal_that_is_still_on_its_way_ends_with_the_session(cloud: Cloud) -> None:
    """A withdrawal that is still on its way is dropped when the member closes: no task is left, and
    nothing is sent after the close.
    """
    member = cloud.members[P]
    held = Held(member, SessionFailed)
    await cloud.run_to_mesh_ready()
    await cloud.members[R].participant.close()  # the robot leaves before activation
    await asyncio.wait_for(held.entered.wait(), 1.0)
    await member.participant.close()
    assert tasks_named("withdraw-readiness") == []
    held.release.set()
    await asyncio.sleep(0.05)
    assert member.sent_of(SessionFailed) == []  # nothing is written after the close


async def test_an_activation_that_crosses_a_withdrawal_still_activates(cloud: Cloud) -> None:
    """An activation that arrives after the member withdrew its readiness still activates the
    member, which follows the decision of the cloud service.
    """
    # The member lost a peer and said so, and the cloud service had already declared the
    # session active. The cloud service decides: the member is active, with one link down,
    # which is the state of a link that drops right after activation.
    member = cloud.members[P]
    await cloud.run_to_mesh_ready()
    cloud.network.block(cloud.members[R].endpoint, member.endpoint)
    await eventually(lambda: member.sent_of(SessionFailed) != [], what="the withdrawal")
    assert member.participant.session is not None
    assert not member.participant.session.peer_alive(R)
    await member.participant.handle(SessionActive(session_id=SESSION_ID))
    assert member.participant.active
    assert ("active", SESSION_ID) in member.hooks


class GatedFailureTransport(MemoryTransport):
    """A transport whose nodes fail in one call, ``start`` or ``connect``.

    The call waits for ``release`` and then raises, as a call does when the node was closed
    under it. ``entered`` is set when a node reaches the call.
    """

    def __init__(self, network: MemoryNetwork, fails_in: str) -> None:
        """Create the transport on ``network``.

        ``fails_in`` names the call that fails, ``start`` or ``connect``.
        """
        super().__init__(network)
        self.fails_in = fails_in
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """Make a node that fails in the chosen call."""
        return _GatedFailureNode(identity, self._network, self)

    async def fail(self) -> None:
        """Tell the test that the call was reached, wait until ``release`` is set, then raise."""
        self.entered.set()
        await self.release.wait()
        raise RuntimeError("the node was closed under the call")


class _GatedFailureNode(MemoryPubSubNode):
    """A memory node that lets its transport fail the call that the transport names."""

    def __init__(
        self, identity: NodeIdentity, network: MemoryNetwork, owner: GatedFailureTransport
    ) -> None:
        """Create the node on ``network`` and remember the transport that owns it."""
        super().__init__(identity, network)
        self._owner = owner

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Fail first if this transport fails in ``start``, then start as usual."""
        if self._owner.fails_in == "start":
            await self._owner.fail()
        return await super().start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Fail first if this transport fails in ``connect``, then dial as usual."""
        if self._owner.fails_in == "connect":
            await self._owner.fail()
        await super().connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )


async def member_before_a_failing_step(
    cloud: Cloud, transport: GatedFailureTransport
) -> tuple[Member, Message]:
    """A robot member, and the message whose handling fails in ``transport``.

    A node that fails in ``start`` fails on the offer. A node that fails in ``connect``
    takes the offer and fails on the peers that follow it.
    """
    member = Member(R, transport)
    offer = cloud.offer(R)
    if transport.fails_in == "start":
        return member, offer
    await member.participant.handle(offer)
    user = PeerDescriptor(cloud.members[U].identity.public_key, "tcp://memory-node-99:1")
    return member, SessionPeers(session_id=SESSION_ID, peers={U.value: user})


@pytest.mark.parametrize("fails_in", ["start", "connect"])
async def test_a_step_that_fails_after_close_ended_the_session_is_not_reported(
    cloud: Cloud, caplog: pytest.LogCaptureFixture, fails_in: str
) -> None:
    """A step that fails after a close ended the session is not reported to the cloud service.

    Only one debug line records it.
    """
    # Make a member whose node fails in the chosen step, once the test releases the failure.
    transport = GatedFailureTransport(cloud.network, fails_in)
    member, message = await member_before_a_failing_step(cloud, transport)
    # Start the failing step, close the member while the step is stuck, then let the step fail.
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        handling = asyncio.create_task(member.participant.handle(message))
        await asyncio.wait_for(transport.entered.wait(), WAIT)
        await asyncio.wait_for(member.participant.close(), WAIT)
        transport.release.set()
        await asyncio.wait_for(handling, WAIT)
    # The late failure leaves no warning and no error, only one debug line that names the session.
    records = [r for r in caplog.records if r.name == LOGGER]
    assert [r for r in records if r.levelno >= logging.WARNING] == []
    debug = [r for r in records if r.levelno == logging.DEBUG]
    assert len(debug) == 1
    assert SESSION_ID in debug[0].getMessage()
    # Nothing is reported to the cloud service. The end hook ran once, with the reason of the local
    # close, and the node is released.
    assert member.sent_of(SessionFailed) == []
    assert member.participant.session is None
    assert [h for h in member.hooks if h[0] == "end"] == [("end", LOCAL_CLOSE, "")]
    assert cloud.network.node_count == 0


@pytest.mark.parametrize("fails_in", ["start", "connect"])
async def test_a_step_that_fails_in_the_current_session_is_reported_and_logged(
    cloud: Cloud, caplog: pytest.LogCaptureFixture, fails_in: str
) -> None:
    """A step that fails in the current session is reported with ``session_failed``, logged as an
    error, and ends the session with ``SETUP_FAILED``.
    """
    # Make the transport fail at once in the chosen step.
    transport = GatedFailureTransport(cloud.network, fails_in)
    transport.release.set()
    member, message = await member_before_a_failing_step(cloud, transport)
    # Run the failing step.
    with caplog.at_level(logging.DEBUG, logger=LOGGER):
        await asyncio.wait_for(member.participant.handle(message), WAIT)
    # The member reports the failure to the cloud service, with the session id and the type of the
    # error.
    failures = member.sent_of(SessionFailed)
    assert [f.session_id for f in failures] == [SESSION_ID]
    assert "RuntimeError" in failures[0].reason
    # The failure is also logged once as an error, with its traceback.
    errors = [r for r in caplog.records if r.name == LOGGER and r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert errors[0].exc_info is not None
    # The session is over: the end hook ran with the reason ``SETUP_FAILED`` and the node is
    # released.
    assert member.participant.session is None
    assert [h for h in member.hooks if h[0] == "end"] == [("end", SETUP_FAILED, failures[0].reason)]
    assert cloud.network.node_count == 0
