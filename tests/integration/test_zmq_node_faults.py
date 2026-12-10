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
    return None


class Received:
    """A message handler that keeps the payloads it gets."""

    def __init__(self) -> None:
        self.payloads: list[bytes] = []

    async def __call__(self, peer_id: str, topic: str, header: bytes, payload: bytes) -> None:
        self.payloads.append(payload)


def node_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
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
        made = open_socket(context, socket_type, **kwargs)
        opened.append(made)
        return made

    monkeypatch.setattr(zmq.Context, "socket", recorded)
    return opened


async def test_a_node_whose_bind_fails_raises_the_error_and_releases_what_it_opened(
    opened_sockets: list[zmq.Socket],
) -> None:
    # 192.0.2.1 is in TEST-NET-1, a block for documentation. No interface has it.
    transport = ZmqTransport(ZmqOptions(bind_host="192.0.2.1"))
    node = transport.create_node(transport.new_identity())
    threads = worker_threads()
    with pytest.raises(zmq.ZMQError) as failure:
        await node.start(authorized_keys=[], on_message=ignore)
    assert failure.value.errno == zmq.EADDRNOTAVAIL
    assert opened_sockets
    assert all(socket.closed for socket in opened_sockets)
    assert worker_threads() <= threads  # the authenticator thread is gone
    with pytest.raises(RuntimeError, match="not running"):
        await node.publish(TOPIC, b"{}", b"x")


class StuckAuthenticationThread(zmq_node._AuthenticationThread):
    """An authenticator thread that never says it started. It ends when it is told to stop."""

    async def _run(self) -> None:
        self.pipe.recv()  # the TERMINATE that the authenticator's stop() sends


async def test_an_authenticator_that_never_starts_fails_the_start_and_leaves_no_socket_open(
    monkeypatch: pytest.MonkeyPatch, opened_sockets: list[zmq.Socket]
) -> None:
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
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    transport = ZmqTransport()
    first, second, listener = Endpoint(transport), Endpoint(transport), Endpoint(transport)
    try:
        await first.start(listener)
        await second.start(listener)
        await listener.start(first, second)
        await listener.subscribe(first, peer_id=PEER)
        await link_up(first, listener)
        await listener.subscribe(second, peer_id=PEER)
        assert node_warnings(caplog) == [
            f"peer {PEER} is already linked to {first.address}; ignoring {second.address}"
        ]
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
    transport = ZmqTransport()
    publisher, subscriber = Endpoint(transport), Endpoint(transport)
    try:
        await publisher.start(subscriber)
        await subscriber.start(publisher)
        before = len(opened_sockets)
        with pytest.raises(UnicodeEncodeError):
            await subscriber.subscribe(publisher, "robot/\udc80/status")  # no UTF-8 text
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
        await node.start(authorized_keys=[], on_message=received)
        await node.connect(
            peer_id=PEER,
            endpoint=f"tcp://127.0.0.1:{port}",
            public_key=public.decode("ascii"),
            topics=[TOPIC],
        )
        await until_subscribed(publisher, received)
        await publisher.send_multipart([TOPIC.encode(), b"{}"])
        await publisher.send_multipart([TOPIC.encode(), b"{}", b"payload", b"extra"])
        await publisher.send_multipart([TOPIC.encode(), b"{}", b"after"])
        # One connection keeps the order, so the two messages before this one were handled.
        await eventually(lambda: b"after" in received.payloads)
    finally:
        publisher.close()
        context.term()
        await node.close()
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
        self._messages = list(messages)

    async def recv_multipart(self) -> list[bytes]:
        if self._messages:
            return self._messages.pop(0)
        raise zmq.ZMQError(zmq.ENOTSOCK)


async def started_node(received: Received) -> ZmqPubSubNode:
    transport = ZmqTransport()
    node = ZmqPubSubNode(transport.new_identity(), transport.options)
    await node.start(authorized_keys=[], on_message=received)
    return node


async def receive(node: ZmqPubSubNode, socket: FailingSocket) -> None:
    sub = cast(zmq.asyncio.Socket, socket)
    await asyncio.wait_for(node._receive(PEER, sub, frozenset({TOPIC})), GENEROUS)


async def test_a_link_that_fails_to_receive_ends_with_a_warning_that_names_the_peer(
    caplog: pytest.LogCaptureFixture,
) -> None:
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
    caplog.set_level(logging.WARNING, logger="mesh.zmq")
    received = Received()
    node = await started_node(received)
    await node.close()
    await receive(node, FailingSocket([TOPIC.encode(), b"{}", b"before"]))
    assert received.payloads == [b"before"]
    assert node_warnings(caplog) == []
