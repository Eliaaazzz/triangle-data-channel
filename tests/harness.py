"""A stand-in for the cloud service and the two other session members.

Unit tests for one entity (the Robot agent, the User client or the Player runtime) use it
to play everything else: the test holds the server end of the control channel and runs the
two other corners of the triangle as plain ``MeshSession`` objects on the in memory
transport.

Typical use for an entity that registers as a robot::

    harness = MemberHarness(Role.ROBOT)
    agent = RobotAgent(config, transport=harness.transport, connect=harness.connect)
    task = asyncio.create_task(agent.run())
    cloud = await harness.accept()
    register = await cloud.expect(Register)
    await cloud.send(Registered(robot_id=register.robot_id, heartbeat_interval=0.05,
                                heartbeat_timeout=0.3))
    session = await harness.open_session(cloud, public_key=register.public_key)
    await session.user.publish(Topic.COMMAND, {"command": "stop"})
    ...
    await harness.close()
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from typing import TypeVar

from common import teleop
from common.control import ControlChannel, MemoryChannel
from common.errors import ChannelClosed, ControlConnectError, ProtocolError
from common.mesh import MeshMessage, MeshSession, MeshTimings
from common.protocol import (
    Heartbeat,
    HeartbeatAck,
    MeshReady,
    Message,
    PeerDescriptor,
    SessionActive,
    SessionClosed,
    SessionOffer,
    SessionPeers,
    SessionReady,
    validate_tcp_endpoint,
)
from common.pubsub.base import NodeIdentity
from common.pubsub.memory import MemoryNetwork
from common.topics import Role, Topic
from tests.helpers import FAST, GENEROUS, ROBOT_ID, Inbox

_T = TypeVar("_T", bound=Message)

DEFAULT_COMMAND_TTL = 0.6


class CloudEnd:
    """The server side of one control connection.

    A background reader answers heartbeats and queues every other message for ``expect``.
    """

    def __init__(self, channel: MemoryChannel) -> None:
        """Start the background reader on ``channel``.

        Heartbeats are answered until a test sets ``ack_heartbeats`` to False.
        """
        self.channel = channel
        self.ack_heartbeats = True
        self.heartbeats: list[Heartbeat] = []
        self.closed = asyncio.Event()
        self._inbox: asyncio.Queue[Message] = asyncio.Queue()
        self._reader = asyncio.create_task(self._pump(), name="harness-cloud-end")

    async def _pump(self) -> None:
        """Read until the channel closes.

        Heartbeats are recorded and answered, and every other message waits for ``expect``.
        """
        try:
            while True:
                # Skip a message that cannot be decoded. The channel stays usable.
                try:
                    message = await self.channel.receive()
                except ProtocolError:
                    continue
                # A heartbeat never reaches ``expect``. It is recorded, and answered unless the test
                # turned that off.
                if isinstance(message, Heartbeat):
                    self.heartbeats.append(message)
                    if self.ack_heartbeats:
                        await self.channel.send(HeartbeatAck(seq=message.seq))
                    continue
                # Every other message waits in the queue for ``expect``.
                self._inbox.put_nowait(message)
        # A closed channel ends the reader, and ``closed`` tells the test.
        except ChannelClosed:
            self.closed.set()

    async def expect(self, kind: type[_T], timeout: float = GENEROUS) -> _T:
        """Return the next message, which must be of type ``kind``."""
        try:
            message = await asyncio.wait_for(self._inbox.get(), timeout)
        except asyncio.TimeoutError:
            raise AssertionError(f"no {kind.__name__} within {timeout} s") from None
        assert isinstance(message, kind), f"expected {kind.__name__}, got {message!r}"
        return message

    def pending(self) -> list[Message]:
        """Messages received and not yet consumed by ``expect``."""
        return list(self._inbox._queue)  # type: ignore[attr-defined]

    async def send(self, message: Message) -> None:
        """Send ``message`` to the other end of the connection."""
        await self.channel.send(message)

    async def close(self) -> None:
        """Drop the connection, as a crashed or restarted cloud service would."""
        await self.channel.close()
        self._reader.cancel()
        await asyncio.gather(self._reader, return_exceptions=True)
        self.closed.set()


class HarnessSession:
    """The two members the test plays, already meshed with the entity under test."""

    def __init__(
        self,
        session_id: str,
        robot_id: str,
        command_ttl: float,
        peers: dict[Role, MeshSession],
        endpoint: str,
        endpoints: dict[Role, str] | None = None,
    ) -> None:
        """Keep the session's details and its two played members, each with an ``Inbox``."""
        # The session's id, its robot and ``command_ttl``, and the two played members by role.
        self.session_id = session_id
        self.robot_id = robot_id
        self.command_ttl = command_ttl
        self.peers = peers
        self.endpoint = endpoint  # the endpoint announced by the entity under test
        self.endpoints = endpoints or {}  # the endpoints of the two played members
        # Record what each played member receives, so the test can check it.
        self.inbox = {role: Inbox(session) for role, session in peers.items()}

    @property
    def robot(self) -> MeshSession:
        """The Robot the test plays. Only a test of the User or the Player has one."""
        return self.peers[Role.ROBOT]

    @property
    def user(self) -> MeshSession:
        """The User the test plays. Only a test of the Robot or the Player has one."""
        return self.peers[Role.USER]

    @property
    def player(self) -> MeshSession:
        """The Player the test plays. Only a test of the Robot or the User has one."""
        return self.peers[Role.PLAYER]

    def answer_stops(self) -> None:
        """Make the scripted robot answer every stop command the way the real robot does.

        The real robot reports the command as executed, with the command's number and its
        state. The state comes from the status provider the test has set, so a test decides
        whether this robot stands still.
        """
        record = self.inbox[Role.ROBOT].messages.append

        async def answer(message: MeshMessage) -> None:
            """Record the command, and report a stop as executed under its sequence number."""
            record(message)
            if message.payload.get("command") == teleop.STOP:
                await self.robot.publish_status(
                    event=teleop.EVENT_COMMAND_EXECUTED, command_seq=message.seq
                )

        self.robot.on(Topic.COMMAND, answer)

    async def close(self) -> None:
        """Close both played members together."""
        await asyncio.gather(*(peer.close() for peer in self.peers.values()))


class MemberHarness:
    """See the module docstring. ``role`` is the role of the entity under test."""

    def __init__(
        self,
        role: Role,
        *,
        network: MemoryNetwork | None = None,
        timings: MeshTimings = FAST,
        command_ttl: float = DEFAULT_COMMAND_TTL,
        robot_id: str = ROBOT_ID,
    ) -> None:
        """Set up the in memory network and the settings that every session offer carries.

        Nothing runs yet.
        """
        # The role of the entity under test, and the in memory network that its transport shares
        # with the played members.
        self.role = role
        self.network = network or MemoryNetwork()
        self.transport = self.network.transport()
        # Settings that every session offer carries.
        self.timings = timings
        self.command_ttl = command_ttl
        self.robot_id = robot_id
        # A test sets ``refuse_connections`` to make ``connect`` fail, and reads
        # ``connect_attempts``.
        self.refuse_connections = False
        self.connect_attempts = 0
        # What ``close`` releases, the connections that wait for ``accept``, and the source of
        # session ids.
        self.sessions: list[HarnessSession] = []
        self._ends: list[CloudEnd] = []
        self._accepted: asyncio.Queue[CloudEnd] = asyncio.Queue()
        self._session_ids = itertools.count(1)

    # ------------------------------------------------------------------ control plane

    async def connect(self) -> ControlChannel:
        """Pass this as the entity's connector. Each call is a new control connection."""
        self.connect_attempts += 1
        if self.refuse_connections:
            raise ControlConnectError("connection refused by the test harness")
        client, server = MemoryChannel.pair()
        end = CloudEnd(server)
        self._ends.append(end)
        self._accepted.put_nowait(end)
        return client

    async def accept(self, timeout: float = GENEROUS) -> CloudEnd:
        """The server side of the entity's next control connection."""
        try:
            return await asyncio.wait_for(self._accepted.get(), timeout)
        except asyncio.TimeoutError:
            raise AssertionError(f"the entity did not connect within {timeout} s") from None

    # ------------------------------------------------------------------ session setup

    async def _start_peers(
        self, session_id: str, public_key: str
    ) -> tuple[dict[Role, MeshSession], dict[Role, str], dict[Role, str]]:
        """Create and start the two played members of ``session_id``.

        Return them, their endpoints and the keys of all three members.
        """
        # A fresh identity for each played member. The entity's key is the one it announced.
        others = [role for role in Role if role is not self.role]
        identities: dict[Role, NodeIdentity] = {r: self.transport.new_identity() for r in others}
        keys = {**{r: i.public_key for r, i in identities.items()}, self.role: public_key}
        # Each played member trusts the keys of its two peers and uses the harness timings.
        peers = {
            role: MeshSession(
                role=role,
                robot_id=self.robot_id,
                session_id=session_id,
                node=self.transport.create_node(identities[role]),
                peers={other: keys[other] for other in Role if other is not role},
                timings=self.timings,
                label="harness",
            )
            for role in others
        }
        # Starting binds each node and returns the endpoint that its peers dial.
        endpoints = {role: await peer.start() for role, peer in peers.items()}
        return peers, endpoints, keys

    def _build_offer(
        self, session_id: str, keys: dict[Role, str], endpoints: dict[Role, str]
    ) -> SessionOffer:
        """Build the ``session_offer`` that the cloud service would send the entity.

        It names the keys of both peers, the Player's endpoint when the Player is a peer, the
        timings and ``command_ttl``.
        """
        # The offer names the Player's endpoint.
        # The third member's endpoint follows in session_peers.
        others = [role for role in Role if role is not self.role]
        return SessionOffer(
            session_id=session_id,
            robot_id=self.robot_id,
            role=self.role.value,
            peers={
                role.value: PeerDescriptor(
                    public_key=keys[role],
                    endpoint=endpoints[role] if role is Role.PLAYER else None,
                )
                for role in others
            },
            status_interval=self.timings.status_interval,
            handshake_interval=self.timings.handshake_interval,
            peer_timeout=self.timings.peer_timeout,
            command_ttl=self.command_ttl,
        )

    async def _connect_peers(
        self,
        cloud: CloudEnd,
        session_id: str,
        peers: dict[Role, MeshSession],
        keys: dict[Role, str],
        endpoints: dict[Role, str],
        entity_endpoint: str,
    ) -> None:
        """Close the triangle: link the played members to each other and to the entity.

        Then send the entity the endpoints that its offer left out.
        """
        # The two played members link to each other.
        first, second = list(peers)
        await peers[first].connect_peer(second, endpoints[second])
        await peers[second].connect_peer(first, endpoints[first])
        # Both link to the entity, at the endpoint it reported in ``session_ready``.
        for peer in peers.values():
            await peer.connect_peer(self.role, entity_endpoint)
        # The offer carried at most the Player's endpoint. ``session_peers`` delivers the endpoints
        # of the played members that are not the Player.
        late = [role for role in peers if role is not Role.PLAYER]
        if late:
            await cloud.send(
                SessionPeers(
                    session_id=session_id,
                    peers={
                        role.value: PeerDescriptor(public_key=keys[role], endpoint=endpoints[role])
                        for role in late
                    },
                )
            )

    async def open_session(
        self,
        cloud: CloudEnd,
        *,
        public_key: str,
        activate: bool = True,
        req_id: str | None = None,
        session_id: str | None = None,
    ) -> HarnessSession:
        """Run the session handshake against the entity, in the cloud service's order.

        ``public_key`` is the key the entity announced (in ``register``, ``hello`` or
        ``player_hello``). With ``activate`` the entity also receives ``session_active``,
        carrying ``req_id`` (pass the ``req_id`` of a user's ``connect_robot``).
        """
        # Pick a session id, bring up the two played members and offer the session to the entity.
        session_id = session_id or f"session-{next(self._session_ids)}"
        peers, endpoints, keys = await self._start_peers(session_id, public_key)
        await cloud.send(self._build_offer(session_id, keys, endpoints))
        # The entity starts its node and reports its endpoint.
        ready = await cloud.expect(SessionReady)
        assert ready.session_id == session_id
        validate_tcp_endpoint(ready.endpoint)
        # Record the session, so that ``close`` stops its played members.
        session = HarnessSession(
            session_id, self.robot_id, self.command_ttl, peers, ready.endpoint, endpoints
        )
        self.sessions.append(session)
        # Close the triangle, then wait for the entity's ``mesh_ready`` and for both played members
        # to be ready.
        await self._connect_peers(cloud, session_id, peers, keys, endpoints, ready.endpoint)
        mesh_ready = await cloud.expect(MeshReady)
        assert mesh_ready.session_id == session_id
        await asyncio.gather(*(peer.wait_ready(GENEROUS) for peer in peers.values()))
        # Send ``session_active`` last, as the cloud service does, unless the test turned
        # ``activate`` off.
        if activate:
            await cloud.send(SessionActive(session_id=session_id, req_id=req_id))
        return session

    async def close_session(
        self, cloud: CloudEnd, session: HarnessSession, reason: str = "user_requested"
    ) -> None:
        """Tell the entity the session is over, then stop the two played members."""
        with contextlib.suppress(ChannelClosed):
            await cloud.send(SessionClosed(session_id=session.session_id, reason=reason))
        await session.close()

    # ------------------------------------------------------------------ teardown

    async def close(self) -> None:
        """Close every played member and every control connection."""
        await asyncio.gather(*(session.close() for session in self.sessions))
        await asyncio.gather(*(end.close() for end in self._ends))
