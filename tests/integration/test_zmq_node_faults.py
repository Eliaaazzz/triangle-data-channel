"""The ZeroMQ node when a step goes wrong: bind, its authenticator, connect, a link's input."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, cast

import pytest
import zmq
import zmq.asyncio

from common.pubsub import zmq_node
from common.pubsub.zmq_node import ZmqOptions, ZmqPubSubNode, ZmqTransport
from tests.helpers import GENEROUS, eventually, worker_threads
from tests.transport_contract import TOPIC, Endpoint, link_up

PEER = "robot"


async def ignore(*frame: object) -> None:
    """A message handler that drops every frame."""
    return None


class Received:
    """A message handler that keeps the payloads it gets."""

    def __init__(self) -> None:
        """Start with no payloads."""
        self.payloads: list[bytes] = []

    async def __call__(self, peer_id: str, topic: str, header: bytes, payload: bytes) -> None:
        """Keep the payload of a received frame."""
        self.payloads.append(payload)


def node_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The warning messages that the ZeroMQ nodes logged, from logger ``mesh.zmq``."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "mesh.zmq" and record.levelno == logging.WARNING
    ]


@pytest.fixture
def opened_sockets(monkeypatch: pytest.MonkeyPatch) -> list[zmq.Socket]:
    """Every socket that a ZeroMQ context opens during the test, in the order they open."""
    opened: list[zmq.Socket] = []
    open_socket = zmq.Context.socket

    def recorded(context: zmq.Context, socket_type: int, **kwargs: Any) -> zmq.Socket:
        """Open the socket as pyzmq would, and record it."""
        made = open_socket(context, socket_type, **kwargs)
        opened.append(made)
        return made

    monkeypatch.setattr(zmq.Context, "socket", recorded)
    return opened


async def test_a_node_whose_bind_fails_raises_the_error_and_releases_what_it_opened(
    opened_sockets: list[zmq.Socket],
) -> None:
    """A bind to an address that no interface has raises the ZeroMQ error.

    The node releases all it opened and refuses to publish.
    """
    # 192.0.2.1 is in TEST-NET-1, a block for documentation. No interface has it.
    transport = ZmqTransport(ZmqOptions(bind_host="192.0.2.1"))
    node = transport.create_node(transport.new_identity())
    # Record the threads alive before the failing start.
    threads = worker_threads()
    with pytest.raises(zmq.ZMQError) as failure:
        await node.start(authorized_keys=[], on_message=ignore)
    assert failure.value.errno == zmq.EADDRNOTAVAIL
    # Every socket it opened is closed, and its authenticator thread is gone.
    assert opened_sockets
    assert all(socket.closed for socket in opened_sockets)
    assert worker_threads() <= threads  # the authenticator thread is gone
    # The failed node refuses to publish.
    with pytest.raises(RuntimeError, match="not running"):
        await node.publish(TOPIC, b"{}", b"x")


class StuckAuthenticationThread(zmq_node._AuthenticationThread):
    """An authenticator thread that never says it started. It ends when it is told to stop."""

    async def _run(self) -> None:
        """Block until the stop message arrives on the pipe, and never report a start."""
        self.pipe.recv()  # the TERMINATE that the authenticator's stop() sends


async def test_an_authenticator_that_never_starts_fails_the_start_and_leaves_no_socket_open(
    monkeypatch: pytest.MonkeyPatch, opened_sockets: list[zmq.Socket]
) -> None:
    """An authenticator thread that does not start in time fails the node's start.

    No socket stays open, and no thread is left.
    """
    monkeypatch.setattr(zmq_node, "_AuthenticationThread", StuckAuthenticationThread)
    monkeypatch.setattr(zmq_node, "AUTH_START_TIMEOUT", 0.05)
    transport = ZmqTransport()
    node = transport.create_node(transport.new_identity())
    threads = worker_threads()
    with pytest.raises(RuntimeError, match="Authenticator thread failed to start"):
        await node.start(authorized_keys=[], on_message=ignore)
    assert opened_sockets
    assert all(socket.closed for socket in opened_sockets)
    assert worker_threads() <= threads


async def test_a_peer_keeps_its_first_link_when_another_endpoint_is_offered_for_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A second endpoint for a peer that is already linked is ignored with a warning.

    Frames keep coming from the first endpoint only.
    """
    # Capture the warnings that the ZeroMQ nodes log.
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    transport = ZmqTransport()
    first, second, listener = Endpoint(transport), Endpoint(transport), Endpoint(transport)
    try:
        # Each publisher allows the listener, which allows both and links to the first under the
        # name ``robot``.
        await first.start(listener)
        await second.start(listener)
        await listener.start(first, second)
        await listener.subscribe(first, peer_id=PEER)
        await link_up(first, listener)
        # The second publisher is offered for the same peer: the node warns and ignores it.
        await listener.subscribe(second, peer_id=PEER)
        assert node_warnings(caplog) == [
            f"peer {PEER} is already linked to {first.address}; ignoring {second.address}"
        ]
        # Both publish, and only the first one's frames arrive.
        for _ in range(20):
            await first.node.publish(TOPIC, b"{}", b"first")
            await second.node.publish(TOPIC, b"{}", b"second")
            await asyncio.sleep(0.01)
        await eventually(lambda: listener.payloads().count(b"first") == 20)
        assert b"second" not in listener.payloads()
    finally:
        await asyncio.gather(first.node.close(), second.node.close(), listener.node.close())


async def test_a_connect_that_fails_closes_its_socket_and_leaves_the_peer_unlinked(
    opened_sockets: list[zmq.Socket],
) -> None:
    """A connect that fails part way closes its socket and leaves the peer free to link."""
    transport = ZmqTransport()
    publisher, subscriber = Endpoint(transport), Endpoint(transport)
    try:
        # Start a publisher and a subscriber that allow each other.
        await publisher.start(subscriber)
        await subscriber.start(publisher)
        # A topic with a lone surrogate cannot become UTF-8, so the connect fails after it opened
        # its socket.
        before = len(opened_sockets)
        with pytest.raises(UnicodeEncodeError):
            await subscriber.subscribe(publisher, "robot/\udc80/status")  # no UTF-8 text
        # The failed connect opened one socket and closed it itself.
        [sub] = opened_sockets[before:]
        closed_by_connect = sub.closed
        sub.close(linger=0)  # an open socket would keep the node's context from terminating
        assert closed_by_connect
        # Nothing of the failed attempt stands in the way of the next one for the same peer.
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
    finally:
        await asyncio.gather(publisher.node.close(), subscriber.node.close())


async def until_subscribed(publisher: zmq.asyncio.Socket, received: Received) -> None:
    """Publish probes until one arrives: a new subscription takes a moment to take effect."""
    for _ in range(400):
        await publisher.send_multipart([TOPIC.encode(), b"{}", b"probe"])
        await asyncio.sleep(0.01)
        if received.payloads:
            return
    raise AssertionError("the subscription never took effect")


async def test_a_message_without_exactly_three_frames_is_dropped_with_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A message of two or four frames is dropped with a warning.

    The next good message still arrives.
    """
    # Capture the node's warnings, and make a node that records its payloads.
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    transport = ZmqTransport()
    received = Received()
    node = transport.create_node(transport.new_identity())
    # A raw CURVE publisher. Its context has no ZAP handler, so it admits every client.
    context = zmq.asyncio.Context()
    public, secret = zmq.curve_keypair()
    publisher = context.socket(zmq.PUB)
    publisher.setsockopt(zmq.LINGER, 0)
    publisher.setsockopt(zmq.CURVE_SERVER, 1)
    publisher.setsockopt(zmq.CURVE_SECRETKEY, secret)
    port = publisher.bind_to_random_port("tcp://127.0.0.1")
    try:
        # Start the node, link it to the raw publisher, and wait until the subscription works.
        await node.start(authorized_keys=[], on_message=received)
        await node.connect(
            peer_id=PEER,
            endpoint=f"tcp://127.0.0.1:{port}",
            public_key=public.decode("ascii"),
            topics=[TOPIC],
        )
        await until_subscribed(publisher, received)
        # Send a message of 2 frames and one of 4 frames, then a good one.
        await publisher.send_multipart([TOPIC.encode(), b"{}"])
        await publisher.send_multipart([TOPIC.encode(), b"{}", b"payload", b"extra"])
        await publisher.send_multipart([TOPIC.encode(), b"{}", b"after"])
        # One connection keeps the order, so the two messages before this one were handled.
        await eventually(lambda: b"after" in received.payloads)
    # Close the raw publisher, its context and the node, whatever happened.
    finally:
        publisher.close()
        context.term()
        await node.close()
    # Only probes and the good message arrived, and each bad message left a warning that names the
    # peer.
    assert set(received.payloads) == {b"probe", b"after"}
    assert node_warnings(caplog) == [
        f"dropped a 2 frame message from {PEER} (expected 3)",
        f"dropped a 4 frame message from {PEER} (expected 3)",
    ]


class FailingSocket:
    """Stands in for a link's SUB socket: hands out ``messages``, then fails like a closed one.

    The node cancels a link's task before it closes the link's socket, and pyzmq cancels a
    pending receive when its socket closes. A real link therefore ends with a cancellation,
    and a test needs this stand in to reach the receive error.
    """

    def __init__(self, *messages: list[bytes]) -> None:
        """Keep ``messages`` to hand out in order."""
        self._messages = list(messages)

    async def recv_multipart(self) -> list[bytes]:
        """Return the next of ``messages``.

        When none is left, raise a ``ZMQError`` with ``ENOTSOCK``, as a closed socket does.
        """
        if self._messages:
            return self._messages.pop(0)
        raise zmq.ZMQError(zmq.ENOTSOCK)


async def started_node(received: Received) -> ZmqPubSubNode:
    """Start a ZeroMQ node with an empty allowlist that hands its frames to ``received``."""
    transport = ZmqTransport()
    node = ZmqPubSubNode(transport.new_identity(), transport.options)
    await node.start(authorized_keys=[], on_message=received)
    return node


async def receive(node: ZmqPubSubNode, socket: FailingSocket) -> None:
    """Run the node's receive loop for the peer ``robot`` on ``socket`` until it ends."""
    sub = cast(zmq.asyncio.Socket, socket)
    await asyncio.wait_for(node._receive(PEER, sub, frozenset({TOPIC})), GENEROUS)


async def test_a_link_that_fails_to_receive_ends_with_a_warning_that_names_the_peer(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing receive ends the link with a warning that names the peer.

    The message before the failure still arrives.
    """
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    received = Received()
    node = await started_node(received)
    try:
        await receive(node, FailingSocket([TOPIC.encode(), b"{}", b"before"]))
    finally:
        await node.close()
    assert received.payloads == [b"before"]
    assert node_warnings(caplog) == [
        f"link to {PEER} stopped receiving: {zmq.ZMQError(zmq.ENOTSOCK)}"
    ]


async def test_a_link_that_fails_to_receive_while_the_node_closes_ends_without_a_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The same failure on a node that is already closed ends the link without a warning."""
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    received = Received()
    node = await started_node(received)
    await node.close()
    await receive(node, FailingSocket([TOPIC.encode(), b"{}", b"before"]))
    assert received.payloads == [b"before"]
    assert node_warnings(caplog) == []
