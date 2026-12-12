"""Behavior every ``PubSubNode`` implementation must have.

The in memory transport and the ZeroMQ transport both run this suite, so for the behavior
it checks, tests written against the in memory one say something true about the real one.
The in memory transport leaves out endpoint checks and reconnects, and queues up to 1000
messages per link where ZeroMQ queues 100.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from common.errors import MessageTooLarge
from common.pubsub.base import MAX_FRAME_BYTES, NodeIdentity, PubSubNode, Transport
from tests.helpers import eventually

TOPIC = "robot/jetbot-01/status"
OTHER_TOPIC = "robot/jetbot-01/sensor"
Frame = tuple[str, str, bytes, bytes]


class Endpoint:
    """A started node plus everything it has received."""

    def __init__(self, transport: Transport, identity: NodeIdentity | None = None) -> None:
        """Create an unstarted node with ``identity``, or with a fresh one."""
        self.identity = identity or transport.new_identity()
        self.node: PubSubNode = transport.create_node(self.identity)
        self.received: list[Frame] = []
        self.address = ""

    async def start(self, *authorized: Endpoint) -> Endpoint:
        """Start the node with the keys of ``authorized`` as its allowlist, and keep its address.

        Return this ``Endpoint``, so a test can chain the call.
        """
        self.address = await self.node.start(
            authorized_keys=[peer.identity.public_key for peer in authorized],
            on_message=self._on_message,
        )
        return self

    async def _on_message(self, peer_id: str, topic: str, header: bytes, payload: bytes) -> None:
        """Record a received frame as (peer, topic, header, payload)."""
        self.received.append((peer_id, topic, header, payload))

    async def subscribe(
        self, publisher: Endpoint, *topics: str, peer_id: str = "peer", key: str | None = None
    ) -> None:
        """Subscribe to ``topics`` of ``publisher``, ``TOPIC`` by default.

        ``peer_id`` names the link. ``key``, when given, replaces the publisher's key, so a test can
        pin a wrong one.
        """
        await self.node.connect(
            peer_id=peer_id,
            endpoint=publisher.address,
            public_key=key or publisher.identity.public_key,
            topics=topics or (TOPIC,),
        )

    def payloads(self, topic: str = TOPIC) -> list[bytes]:
        """The payloads received on ``topic``, in arrival order."""
        return [frame[3] for frame in self.received if frame[1] == topic]


async def link_up(publisher: Endpoint, subscriber: Endpoint, topic: str = TOPIC) -> None:
    """Publish probes until one arrives: a new subscription takes a moment to take effect."""
    for _ in range(400):
        await publisher.node.publish(topic, b"{}", b"probe")
        await asyncio.sleep(0.01)
        if b"probe" in subscriber.payloads(topic):
            await asyncio.sleep(0.05)  # let probes still in flight land
            subscriber.received.clear()
            return
    raise AssertionError("the link never came up")


class TransportContract:
    """Subclasses provide the ``transport`` fixture."""

    @pytest.fixture
    async def nodes(self, transport: Transport) -> AsyncIterator[list[Endpoint]]:
        """Collect the endpoints a test makes, and close their nodes when the test ends."""
        created: list[Endpoint] = []
        yield created
        await asyncio.gather(*(endpoint.node.close() for endpoint in created))

    def make(self, transport: Transport, nodes: list[Endpoint]) -> Endpoint:
        """Create an unstarted endpoint on ``transport``, and register it for closing."""
        endpoint = Endpoint(transport)
        nodes.append(endpoint)
        return endpoint

    async def pair(self, transport: Transport, nodes: list[Endpoint]) -> tuple[Endpoint, Endpoint]:
        """Start a publisher and a subscriber that allow each other.

        The subscriber does not subscribe yet.
        """
        publisher, subscriber = self.make(transport, nodes), self.make(transport, nodes)
        await publisher.start(subscriber)
        await subscriber.start(publisher)
        return publisher, subscriber

    async def test_authorized_subscriber_receives_frames_intact(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """An authorized subscriber receives topic, header and payload unchanged.

        The frame comes under the name the subscriber gave the peer.
        """
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher, peer_id="robot")
        await link_up(publisher, subscriber)
        await publisher.node.publish(TOPIC, b'{"seq":1}', b'{"state":25.5}')
        await eventually(lambda: len(subscriber.received) == 1)
        assert subscriber.received[0] == ("robot", TOPIC, b'{"seq":1}', b'{"state":25.5}')

    async def test_only_subscribed_topics_arrive_and_matching_is_exact(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Only the exact topics a subscriber asked for arrive.

        Another topic and a longer topic with the same prefix stay out.
        """
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher, TOPIC)
        await link_up(publisher, subscriber)
        await publisher.node.publish(OTHER_TOPIC, b"{}", b"other topic")
        await publisher.node.publish(TOPIC + "-extra", b"{}", b"same prefix")
        await publisher.node.publish(TOPIC, b"{}", b"wanted")
        await eventually(lambda: subscriber.payloads() == [b"wanted"])
        await asyncio.sleep(0.05)
        assert [frame[3] for frame in subscriber.received] == [b"wanted"]

    async def test_frames_arrive_in_publish_order(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Fifty frames published one after another arrive in the same order."""
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        sent = [str(n).encode() for n in range(50)]
        for payload in sent:
            await publisher.node.publish(TOPIC, b"{}", payload)
        await eventually(lambda: len(subscriber.received) == len(sent))
        assert subscriber.payloads() == sent

    async def test_frames_of_overlapping_calls_arrive_in_call_order(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Publish calls that overlap still deliver their frames in the order of the calls."""
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        sent = [str(n).encode() for n in range(50)]
        # No call waits for the one before it. The operator's stop bookkeeping relies on
        # this order: a command with a higher number left later.
        await asyncio.gather(*(publisher.node.publish(TOPIC, b"{}", p) for p in sent))
        await eventually(lambda: len(subscriber.received) == len(sent))
        assert subscriber.payloads() == sent

    async def test_each_link_reports_its_own_peer(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Each frame carries the name of the link it arrived on."""
        # Two publishers allow a listener, which allows both and links to each under its own name.
        first, second, listener = (self.make(transport, nodes) for _ in range(3))
        await first.start(listener)
        await second.start(listener)
        await listener.start(first, second)
        await listener.subscribe(first, peer_id="robot")
        await listener.subscribe(second, peer_id="player")
        # Prove both links, then send one frame on each.
        await link_up(first, listener)
        await link_up(second, listener)
        await first.node.publish(TOPIC, b"{}", b"from first")
        await second.node.publish(TOPIC, b"{}", b"from second")
        # Each frame is reported under the name of its own link.
        await eventually(lambda: len(listener.received) == 2)
        assert {(frame[0], frame[3]) for frame in listener.received} == {
            ("robot", b"from first"),
            ("player", b"from second"),
        }

    async def test_subscriber_missing_from_the_allowlist_receives_nothing(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A subscriber whose key is missing from the publisher's allowlist receives nothing."""
        # The publisher allows only the member, and both the member and the outsider subscribe.
        publisher, member, outsider = (self.make(transport, nodes) for _ in range(3))
        await publisher.start(member)  # the outsider is not authorized
        await member.start(publisher)
        await outsider.start(publisher)
        await member.subscribe(publisher)
        await outsider.subscribe(publisher)
        # Publish twenty frames once the member's link is up.
        await link_up(publisher, member)
        for n in range(20):
            await publisher.node.publish(TOPIC, b"{}", str(n).encode())
            await asyncio.sleep(0.01)
        # The member receives all of them, and the outsider none.
        await eventually(lambda: len(member.received) == 20)
        assert outsider.received == []

    async def test_subscriber_that_pins_the_wrong_key_receives_nothing(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A member only accepts data from the key the cloud service named for that peer."""
        # The publisher allows both subscribers. One of them pins the member's key in place of the
        # publisher's.
        publisher, member, fooled = (self.make(transport, nodes) for _ in range(3))
        await publisher.start(member, fooled)
        await member.start(publisher)
        await fooled.start(publisher)
        await member.subscribe(publisher)
        await fooled.subscribe(publisher, key=member.identity.public_key)
        # Publish twenty frames once the member's link is up.
        await link_up(publisher, member)
        for n in range(20):
            await publisher.node.publish(TOPIC, b"{}", str(n).encode())
            await asyncio.sleep(0.01)
        # The member receives all of them, and the fooled subscriber none.
        await eventually(lambda: len(member.received) == 20)
        assert fooled.received == []

    async def test_connecting_twice_to_a_peer_does_not_duplicate_frames(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Subscribing to the same peer twice still delivers each frame once."""
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        await publisher.node.publish(TOPIC, b"{}", b"once")
        await eventually(lambda: subscriber.payloads() == [b"once"])
        await asyncio.sleep(0.05)
        assert subscriber.payloads() == [b"once"]

    async def test_a_failing_handler_keeps_the_link_alive(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A handler that raises loses only that frame, and the link keeps delivering."""
        publisher, subscriber = await self.pair(transport, nodes)
        # The handler stands in for application code with a bug: it fails on the payload ``bad``.
        seen: list[bytes] = []

        async def handler(peer_id: str, topic: str, header: bytes, payload: bytes) -> None:
            """Record the payload, and raise on ``bad``."""
            seen.append(payload)
            if payload == b"bad":
                raise RuntimeError("handler bug")

        # A node that is made and never started. The test closes it after the replacement has
        # started.
        raw = transport.create_node(transport.new_identity())
        # Replace the subscriber with one that uses the failing handler.
        failing = Endpoint(transport, subscriber.identity)
        nodes.append(failing)
        failing.address = await failing.node.start(
            authorized_keys=[publisher.identity.public_key], on_message=handler
        )
        await raw.close()
        # Subscribe, and probe until a frame reaches the handler.
        await failing.subscribe(publisher)
        for _ in range(400):
            await publisher.node.publish(TOPIC, b"{}", b"probe")
            await asyncio.sleep(0.01)
            if seen:
                break
        # Send a frame that makes the handler fail, then a good one.
        await publisher.node.publish(TOPIC, b"{}", b"bad")
        await publisher.node.publish(TOPIC, b"{}", b"good")
        # The good frame still arrives after the failure.
        await eventually(lambda: seen[-1:] == [b"good"])
        assert b"bad" in seen

    async def test_oversized_frame_is_refused_at_the_sender(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A frame one byte over ``MAX_FRAME_BYTES`` raises ``MessageTooLarge`` at the sender.

        A frame at the limit arrives.
        """
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        with pytest.raises(MessageTooLarge):
            await publisher.node.publish(TOPIC, b"{}", b"x" * (MAX_FRAME_BYTES + 1))
        await publisher.node.publish(TOPIC, b"{}", b"x" * MAX_FRAME_BYTES)  # at the limit
        await eventually(lambda: [len(p) for p in subscriber.payloads()] == [MAX_FRAME_BYTES])

    async def test_publishing_with_no_subscribers_is_not_an_error(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Publishing with nobody subscribed raises nothing."""
        publisher = await self.make(transport, nodes).start()
        await publisher.node.publish(TOPIC, b"{}", b"into the void")

    async def test_lifecycle_misuse_is_rejected(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A node used out of order raises ``RuntimeError``, and a second close is harmless."""
        # A node that never started cannot publish.
        endpoint = self.make(transport, nodes)
        with pytest.raises(RuntimeError):
            await endpoint.node.publish(TOPIC, b"{}", b"x")  # not started
        # A started node cannot start again.
        await endpoint.start()
        with pytest.raises(RuntimeError):
            await endpoint.start()
        # Close twice, and the closed node can neither publish nor subscribe.
        await endpoint.node.close()
        await endpoint.node.close()  # idempotent
        with pytest.raises(RuntimeError):
            await endpoint.node.publish(TOPIC, b"{}", b"x")
        with pytest.raises(RuntimeError):
            await endpoint.subscribe(endpoint)

    async def test_closing_an_unstarted_node_is_harmless(self, transport: Transport) -> None:
        """Closing a node that never started raises nothing."""
        node = transport.create_node(transport.new_identity())
        await node.close()

    async def test_identities_are_unique(self, transport: Transport) -> None:
        """Two new identities share no key, and the repr of an identity hides its secret key."""
        first, second = transport.new_identity(), transport.new_identity()
        assert first.public_key != second.public_key
        assert first.secret_key != second.secret_key
        assert first.secret_key not in repr(first)
