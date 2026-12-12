"""In process implementation of ``PubSubNode`` for tests.

It mirrors the ZeroMQ semantics that the layers above depend on:

- delivery is asynchronous and best effort,
- a subscriber only receives topics it asked for,
- a subscriber whose key is not on the publisher's allowlist is rejected, and a rejected
  link stays dead (libzmq does not retry after a failed CURVE handshake),
- frames carry the identity of the link they arrived on.

``MemoryNetwork`` can also block traffic in one direction to simulate a broken link.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
from collections.abc import Collection
from dataclasses import dataclass

from common.pubsub.base import (
    MAX_FRAME_BYTES,
    MessageHandler,
    NodeIdentity,
    PubSubNode,
    Transport,
    check_frame_sizes,
)

_QUEUE_LIMIT = 1000


class MemoryNetwork:
    """The set of nodes that can reach each other, plus fault injection."""

    def __init__(self) -> None:
        """Start an empty network with no nodes and no blocked directions."""
        self._nodes: dict[str, MemoryPubSubNode] = {}
        self._ports = itertools.count(1)
        self._keys = itertools.count(1)
        self._blocked: set[tuple[str, str]] = set()

    def transport(self) -> MemoryTransport:
        """Return a ``Transport`` whose nodes join this network."""
        return MemoryTransport(self)

    def block(self, source_endpoint: str, destination_endpoint: str) -> None:
        """Drop frames published by ``source`` on their way to ``destination``."""
        self._blocked.add((source_endpoint, destination_endpoint))

    def unblock(self, source_endpoint: str, destination_endpoint: str) -> None:
        """Let frames from ``source_endpoint`` reach ``destination_endpoint`` again."""
        self._blocked.discard((source_endpoint, destination_endpoint))

    def is_blocked(self, source_endpoint: str, destination_endpoint: str) -> bool:
        """True if ``block`` stops frames from ``source_endpoint`` to ``destination_endpoint``."""
        return (source_endpoint, destination_endpoint) in self._blocked

    @property
    def node_count(self) -> int:
        """Number of nodes currently bound. Tests use it to detect leaks."""
        return len(self._nodes)

    def _register(self, node: MemoryPubSubNode) -> str:
        """Give ``node`` a fresh endpoint on this network and return it."""
        # Same shape as a real endpoint, so code that validates endpoints behaves the same.
        endpoint = f"tcp://memory-node-{next(self._ports)}:1"
        self._nodes[endpoint] = node
        return endpoint

    def _unregister(self, endpoint: str) -> None:
        """Remove the node bound at ``endpoint``, if there is one."""
        self._nodes.pop(endpoint, None)

    def _lookup(self, endpoint: str) -> MemoryPubSubNode | None:
        """The node bound at ``endpoint``, or None."""
        return self._nodes.get(endpoint)

    def _next_key(self) -> int:
        """The next key number, unique on this network."""
        return next(self._keys)


class MemoryTransport(Transport):
    """The ``Transport`` of one ``MemoryNetwork``: numbered stand in key pairs, and nodes that join
    that network.
    """

    def __init__(self, network: MemoryNetwork) -> None:
        """Use ``network`` for every node this transport creates."""
        self._network = network

    def new_identity(self) -> NodeIdentity:
        """Return a numbered stand in key pair, unique on this network.

        Nodes compare the public keys as plain text.
        """
        number = self._network._next_key()
        return NodeIdentity(
            public_key=f"memory-public-{number}", secret_key=f"memory-secret-{number}"
        )

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """Return an unstarted ``MemoryPubSubNode`` on this network."""
        return MemoryPubSubNode(identity, self._network)


@dataclass
class _Subscription:
    """A link from a subscriber to a publisher, as the publisher sees it."""

    subscriber: MemoryPubSubNode
    peer_id: str  # how the subscriber names the publisher
    topics: frozenset[str]
    queue: asyncio.Queue[tuple[str, bytes, bytes]]


class MemoryPubSubNode(PubSubNode):
    """A ``PubSubNode`` whose links are queues on a ``MemoryNetwork``."""

    def __init__(self, identity: NodeIdentity, network: MemoryNetwork) -> None:
        """Prepare an unstarted node with ``identity`` on ``network``."""
        self._identity = identity
        self._network = network
        self._logger = logging.getLogger("mesh.memory")
        self._authorized: frozenset[str] = frozenset()
        self._on_message: MessageHandler | None = None
        self._endpoint: str | None = None
        self._subscribers: list[_Subscription] = []
        self._links: dict[str, tuple[_Subscription, asyncio.Task[None]]] = {}
        self._started = False
        self._closed = False

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Register on the network with ``authorized_keys`` as the allowlist.

        Return the new endpoint. Raise RuntimeError on a second start or after close.
        """
        if self._started or self._closed:
            raise RuntimeError("node was already started")
        self._started = True
        self._authorized = frozenset(authorized_keys)
        self._on_message = on_message
        self._endpoint = self._network._register(self)
        return self._endpoint

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Subscribe to ``topics`` at ``endpoint`` and deliver what arrives under ``peer_id``.

        A link the publisher refuses, or with nothing bound behind it, stays silent.
        """
        if not self._started or self._closed:
            raise RuntimeError("node is not running")
        # One link per peer. A repeated call does nothing.
        if peer_id in self._links:
            return
        # The link is recorded before the publisher decides, so a refused link is never tried again.
        subscription = _Subscription(
            subscriber=self,
            peer_id=peer_id,
            topics=frozenset(topics),
            queue=asyncio.Queue(maxsize=_QUEUE_LIMIT),
        )
        task = asyncio.create_task(self._deliver(subscription), name=f"memory-recv-{peer_id}")
        self._links[peer_id] = (subscription, task)
        publisher = self._network._lookup(endpoint)
        if publisher is None:
            return  # nothing is bound there, so nothing ever arrives
        # The publisher admits the link only if this node's key is on its allowlist and its own key
        # is the one pinned here.
        admitted = (
            self._identity.public_key in publisher._authorized
            and publisher._identity.public_key == public_key
        )
        if admitted:
            publisher._subscribers.append(subscription)
        else:
            self._logger.warning("link %s -> %s rejected by the allowlist", peer_id, endpoint)

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Queue the frames for every open subscriber of ``topic`` that the network does not block.

        Raise ``MessageTooLarge`` for an oversized frame.
        """
        if not self._started or self._closed:
            raise RuntimeError("node is not running")
        assert self._endpoint is not None
        # Refuse an oversized frame, as the ZeroMQ node does.
        check_frame_sizes(MAX_FRAME_BYTES, topic, header, payload)
        # Forget subscribers whose nodes have closed.
        self._subscribers = [s for s in self._subscribers if not s.subscriber._closed]
        # Each subscriber gets only the topics it asked for, and nothing while the network blocks
        # that direction.
        for subscription in self._subscribers:
            if topic not in subscription.topics:
                continue
            destination = subscription.subscriber._endpoint or ""
            if self._network.is_blocked(self._endpoint, destination):
                continue
            # A full queue drops the frame, the same outcome as a full high water mark.
            with contextlib.suppress(asyncio.QueueFull):
                subscription.queue.put_nowait((topic, header, payload))

    async def close(self) -> None:
        """Leave the network, stop the delivery task of every link and forget the subscribers.

        Idempotent.
        """
        if self._closed:
            return
        self._closed = True
        if self._endpoint is not None:
            self._network._unregister(self._endpoint)
        links, self._links = self._links, {}
        for _, task in links.values():
            task.cancel()
        if links:
            await asyncio.gather(*(task for _, task in links.values()), return_exceptions=True)
        self._subscribers.clear()

    async def _deliver(self, subscription: _Subscription) -> None:
        """Pass each message queued on ``subscription`` to the message handler, in order and under
        the link's ``peer_id``. A handler that raises is logged, and delivery goes on until the task
        is cancelled.
        """
        assert self._on_message is not None
        while True:
            topic, header, payload = await subscription.queue.get()
            try:
                await self._on_message(subscription.peer_id, topic, header, payload)
            except Exception:
                self._logger.exception("message handler failed for %s", topic)
