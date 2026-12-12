"""Helpers shared by the test modules."""

from __future__ import annotations

import asyncio
import gc
import threading
import time
from collections import Counter
from collections.abc import Callable, Collection

import pytest

from common.mesh import MeshMessage, MeshSession, MeshTimings
from common.pubsub.base import MessageHandler, NodeIdentity, PubSubNode, Transport
from common.topics import Role, Topic

# Timings that make liveness tests finish in a fraction of a second.
# The bound of a wait that a test expects to end well before it. A paused or slow machine needs
# the margin; a test that wants a timeout to expire passes a short value of its own.
GENEROUS = 10.0
FAST = MeshTimings(status_interval=0.05, handshake_interval=0.01, peer_timeout=5.0)
# For a test that waits for a peer to be declared lost. 1 s is well above the longest pause a
# busy machine puts between two heartbeats, so only the outage the test makes counts as a loss.
QUICK_LOSS = MeshTimings(status_interval=0.05, handshake_interval=0.01, peer_timeout=1.0)
ROBOT_ID = "jetbot-01"
SESSION_ID = "session-1"


async def eventually(
    predicate: Callable[[], bool],
    *,
    timeout: float = GENEROUS,
    interval: float = 0.005,
    what: str = "",
) -> None:
    """Wait until ``predicate()`` is true. Fail the test with ``what`` on timeout."""
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(f"condition not met within {timeout} s: {what or predicate}")
        await asyncio.sleep(interval)


def worker_threads() -> Counter[str]:
    """The threads alive now, counted per name, for a leak check: ``now <= baseline``.

    Two threads with the same name count twice, so a second copy of a thread that was
    already there shows as a leak. asyncio's executor keeps idle worker threads by design,
    so they are left out.
    """
    return Counter(t.name for t in threading.enumerate() if not t.name.startswith("asyncio_"))


class UnreadFailures:
    """The failures that asyncio logs as never retrieved while a test runs.

    asyncio logs such a failure when it collects the future or task that holds it. Make this
    at the start of a test. It first collects what earlier tests left behind, so only the
    garbage of this test counts.
    """

    def __init__(self, caplog: pytest.LogCaptureFixture) -> None:
        """Collect what earlier tests left behind, and clear the captured records."""
        self._caplog = caplog
        gc.collect()
        caplog.clear()

    async def collected(self) -> list[str]:
        """Collect the garbage and return what asyncio logged about it.

        The test drops its own references to the objects it made first, or they stay alive.
        """
        await asyncio.sleep(0)  # the loop lets go of the callbacks of tasks that just finished
        gc.collect()
        return [
            record.getMessage()
            for record in self._caplog.records
            if "exception was never retrieved" in record.getMessage()
        ]


class Inbox:
    """Collects the messages a mesh session receives, per topic."""

    def __init__(self, session: MeshSession) -> None:
        """Register this inbox for every topic of ``session``, replacing earlier handlers."""
        self.messages: list[MeshMessage] = []
        for topic in Topic:
            session.on(topic, self.messages.append)

    def payloads(self, topic: Topic, sender: Role | None = None) -> list[dict]:
        """The payloads received on ``topic``, as plain dicts in arrival order.

        With ``sender``, only that peer's.
        """
        return [
            dict(m.payload)
            for m in self.messages
            if m.topic is topic and (sender is None or m.sender is sender)
        ]

    def events(self, sender: Role | None = None) -> list[dict]:
        """Status messages that are events or notes, without the periodic heartbeats."""
        return [p for p in self.payloads(Topic.STATUS, sender) if "event" in p or "note" in p]


class Trio:
    """Three mesh sessions on one transport: the triangle of the brief."""

    def __init__(self, sessions: dict[Role, MeshSession], endpoints: dict[Role, str]) -> None:
        """Keep the three sessions and their endpoints, and give each session an ``Inbox``."""
        self.sessions = sessions
        self.endpoints = endpoints
        self.inbox = {role: Inbox(session) for role, session in sessions.items()}

    @property
    def robot(self) -> MeshSession:
        """The ``MeshSession`` in the Robot's role."""
        return self.sessions[Role.ROBOT]

    @property
    def user(self) -> MeshSession:
        """The ``MeshSession`` in the User's role."""
        return self.sessions[Role.USER]

    @property
    def player(self) -> MeshSession:
        """The ``MeshSession`` in the Player's role."""
        return self.sessions[Role.PLAYER]

    async def connect_all(self) -> None:
        """Every member subscribes to both others: six directed links."""
        for role, session in self.sessions.items():
            for other in Role:
                if other is not role:
                    await session.connect_peer(other, self.endpoints[other])

    async def wait_ready(self, timeout: float = GENEROUS) -> None:
        """Wait until every member hears both peers and is heard by both, ``timeout`` at most."""
        await asyncio.gather(*(s.wait_ready(timeout) for s in self.sessions.values()))

    async def close(self) -> None:
        """Close all three sessions together."""
        await asyncio.gather(*(s.close() for s in self.sessions.values()))


async def start_trio(
    transport: Transport,
    *,
    timings: MeshTimings = FAST,
    robot_id: str = ROBOT_ID,
    session_id: str = SESSION_ID,
    identities: dict[Role, NodeIdentity] | None = None,
    connect: bool = True,
) -> Trio:
    """Start robot, user and player sessions. With ``connect``, also link every pair."""
    # A fresh identity per role, unless the test brings its own.
    identities = identities or {role: transport.new_identity() for role in Role}
    # Each member trusts the keys of the other two.
    sessions = {
        role: MeshSession(
            role=role,
            robot_id=robot_id,
            session_id=session_id,
            node=transport.create_node(identities[role]),
            peers={other: identities[other].public_key for other in Role if other is not role},
            timings=timings,
            label="test",
        )
        for role in Role
    }
    # Starting binds each node and returns the endpoint that its peers dial.
    endpoints = {role: await session.start() for role, session in sessions.items()}
    trio = Trio(sessions, endpoints)
    # Link every pair, unless the test wants to link them itself.
    if connect:
        await trio.connect_all()
    return trio


class GatedCloseTransport(Transport):
    """Wraps a transport. Its nodes finish ``close()`` only once ``gate`` is set.

    Releasing real sockets takes a moment. Tests use this to look at what happens meanwhile.
    """

    def __init__(self, inner: Transport, gate: asyncio.Event) -> None:
        """Wrap ``inner``. Each node this transport makes holds its close until ``gate`` is set."""
        self._inner = inner
        self.gate = gate
        self.closing = asyncio.Event()  # set when the first node began to close
        self.closed_nodes = 0

    def new_identity(self) -> NodeIdentity:
        """A key pair from the wrapped transport."""
        return self._inner.new_identity()

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """A node of the wrapped transport, whose close waits for the gate."""
        return _GatedCloseNode(self._inner.create_node(identity), self)


class _GatedCloseNode(PubSubNode):
    """A wrapped node whose ``close`` waits for the gate. Other calls pass straight through."""

    def __init__(self, inner: PubSubNode, owner: GatedCloseTransport) -> None:
        """Wrap ``inner``, and report to ``owner`` when the close begins and when it ends."""
        self._inner = inner
        self._owner = owner

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Start the wrapped node and return its endpoint."""
        return await self._inner.start(authorized_keys=authorized_keys, on_message=on_message)

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Subscribe the wrapped node to a peer."""
        await self._inner.connect(
            peer_id=peer_id, endpoint=endpoint, public_key=public_key, topics=topics
        )

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Publish through the wrapped node, without waiting for the gate."""
        await self._inner.publish(topic, header, payload)

    async def close(self) -> None:
        """Set ``closing``, wait for the gate, then close the wrapped node and count it."""
        self._owner.closing.set()
        await self._owner.gate.wait()
        await self._inner.close()
        self._owner.closed_nodes += 1
