"""The transport interface: one ``PubSubNode`` is one entity's pub/sub server.

A node binds one publishing endpoint and accepts subscriptions from authorized peers. It
holds one outgoing subscription link per peer. Everything above this interface
(``common.mesh``) is transport agnostic.

Reference: docs/DESIGN.md section 6.2.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field

from common.errors import MessageTooLarge

# Largest frame a node sends or accepts. Receivers enforce it against peers, and senders
# enforce it against themselves so an honest member never trips a peer's limit.
MAX_FRAME_BYTES = 64 * 1024

# Called for every frame a node receives: (peer_id, topic, header, payload).
# ``peer_id`` names the link the frame arrived on, which the transport guarantees.
MessageHandler = Callable[[str, str, bytes, bytes], Awaitable[None]]


@dataclass(frozen=True)
class NodeIdentity:
    """A node's key pair. The secret key never leaves the process that generated it."""

    public_key: str
    secret_key: str = field(repr=False)


def check_frame_sizes(limit: int, topic: str, header: bytes, payload: bytes) -> None:
    """Raise ``MessageTooLarge`` if any frame of a message exceeds ``limit`` bytes."""
    largest = max(len(topic.encode("utf-8")), len(header), len(payload))
    if largest > limit:
        raise MessageTooLarge(f"frame of {largest} bytes exceeds the limit of {limit} on {topic}")


class PubSubNode(ABC):
    """One entity's pub/sub server for one session."""

    @abstractmethod
    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Bind the publishing endpoint and return the address peers should dial.

        ``authorized_keys`` is the complete allowlist. It is fixed here, before the endpoint
        exists, which is the ordering invariant of docs/DESIGN.md section 4.3.
        """

    @abstractmethod
    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Subscribe to ``topics`` published by the peer at ``endpoint``.

        ``public_key`` pins the peer's identity. Frames from this link are reported to the
        message handler under ``peer_id``. Calling it again for the same peer is a no-op.
        """

    @abstractmethod
    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Send one message to every connected subscriber of ``topic``. Best effort.

        A subscriber receives the messages of one node in the order of the calls, also
        when a call has not returned before the next one begins.
        Raise ``MessageTooLarge`` if a frame exceeds the transport's limit.
        """

    @abstractmethod
    async def close(self) -> None:
        """Release every socket, task and thread. Idempotent."""


class Transport(ABC):
    """Factory for identities and nodes of one transport implementation."""

    @abstractmethod
    def new_identity(self) -> NodeIdentity:
        """Generate a fresh key pair."""

    @abstractmethod
    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """Create an unstarted node that will use ``identity``."""
