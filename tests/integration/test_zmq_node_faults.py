"""The ZeroMQ node when a step goes wrong: bind, its authenticator, connect."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
import zmq

from common.pubsub import zmq_node
from common.pubsub.zmq_node import ZmqOptions, ZmqTransport
from tests.helpers import worker_threads
from tests.transport_contract import TOPIC, Endpoint, link_up


async def ignore(*frame: object) -> None:
    return None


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
