"""The ZeroMQ transport on real loopback sockets: contract, CURVE, limits and cleanup."""

from __future__ import annotations

import asyncio
import re
import socket
import sys
import threading
import warnings
from collections.abc import Iterator

import pytest
import zmq
import zmq.asyncio

from common import event_loop
from common.errors import ConfigError, ProtocolError
from common.hosts import advertised_host
from common.pubsub import zmq_node
from common.pubsub.base import PubSubNode, Transport
from common.pubsub.zmq_node import ZmqOptions, ZmqTransport
from common.topics import Role, Topic
from tests.helpers import eventually, start_trio
from tests.transport_contract import TOPIC, Endpoint, TransportContract, link_up


class TestZmqTransport(TransportContract):
    @pytest.fixture
    def transport(self) -> Transport:
        return ZmqTransport()

    async def test_endpoint_is_an_ephemeral_loopback_port(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        first = await self.make(transport, nodes).start()
        second = await self.make(transport, nodes).start()
        assert re.fullmatch(r"tcp://127\.0\.0\.1:\d+", first.address)
        assert first.address != second.address

    async def test_client_without_curve_receives_nothing(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        publisher, member = await self.pair(transport, nodes)
        await member.subscribe(publisher)
        context = zmq.asyncio.Context()
        plain = context.socket(zmq.SUB)
        plain.setsockopt(zmq.LINGER, 0)
        plain.setsockopt(zmq.SUBSCRIBE, b"")
        plain.connect(publisher.address)
        try:
            await link_up(publisher, member)
            for n in range(20):
                await publisher.node.publish(TOPIC, b"{}", str(n).encode())
                await asyncio.sleep(0.01)
            await eventually(lambda: len(member.received) == 20)
            assert await plain.poll(timeout=100) == 0
        finally:
            plain.close()
            context.term()

    async def test_client_with_an_unknown_key_receives_nothing(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A raw CURVE client that knows the server key but is not on the allowlist."""
        publisher, member = await self.pair(transport, nodes)
        await member.subscribe(publisher)
        public, secret = zmq.curve_keypair()
        context = zmq.asyncio.Context()
        intruder = context.socket(zmq.SUB)
        intruder.setsockopt(zmq.LINGER, 0)
        intruder.setsockopt(zmq.CURVE_SERVERKEY, publisher.identity.public_key.encode())
        intruder.setsockopt(zmq.CURVE_PUBLICKEY, public)
        intruder.setsockopt(zmq.CURVE_SECRETKEY, secret)
        intruder.setsockopt(zmq.SUBSCRIBE, b"")
        intruder.connect(publisher.address)
        try:
            await link_up(publisher, member)
            for n in range(20):
                await publisher.node.publish(TOPIC, b"{}", str(n).encode())
                await asyncio.sleep(0.01)
            await eventually(lambda: len(member.received) == 20)
            assert await intruder.poll(timeout=100) == 0
        finally:
            intruder.close()
            context.term()

    async def test_receiver_cuts_off_a_peer_that_exceeds_the_frame_limit(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A member that bypasses the sender side check loses that link for good.

        libzmq disconnects the peer and does not redial after a protocol violation. The
        mesh layer then reports the peer lost (peer_timeout), which is the safe outcome.
        """
        rogue_transport = ZmqTransport(ZmqOptions(max_message_bytes=1024 * 1024))
        rogue = Endpoint(rogue_transport)
        strict, lenient = self.make(transport, nodes), Endpoint(rogue_transport)
        nodes.extend([rogue, lenient])
        await rogue.start(strict, lenient)
        await strict.start(rogue)
        await lenient.start(rogue)
        await strict.subscribe(rogue)
        await lenient.subscribe(rogue)
        await link_up(rogue, strict)
        await link_up(rogue, lenient)
        await asyncio.sleep(0.1)
        strict.received.clear()  # probes of the second link_up also reached this node

        await rogue.node.publish(TOPIC, b"{}", b"x" * 100_000)
        for n in range(30):
            await rogue.node.publish(TOPIC, b"{}", str(n).encode())
            await asyncio.sleep(0.02)
        await eventually(lambda: len(lenient.received) == 31)  # the publisher is healthy
        assert strict.received == []

    async def test_connect_refuses_endpoints_that_are_not_tcp(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        node = await self.make(transport, nodes).start()
        for endpoint in ("ipc:///tmp/x", "inproc://zeromq.zap.01", "tcp://0.0.0.0:5000"):
            with pytest.raises(ProtocolError):
                await node.node.connect(
                    peer_id="peer", endpoint=endpoint, public_key="k" * 40, topics=[TOPIC]
                )

    async def test_closing_nodes_releases_their_threads(self, transport: Transport) -> None:
        async def cycle() -> None:
            endpoints = [Endpoint(transport) for _ in range(3)]
            for endpoint in endpoints:
                await endpoint.start(*endpoints)
            for endpoint in endpoints:
                for other in endpoints:
                    if other is not endpoint:
                        await endpoint.subscribe(other, peer_id=other.address)
            await asyncio.gather(*(endpoint.node.close() for endpoint in endpoints))

        def node_threads() -> list[str]:
            # asyncio's executor keeps idle worker threads by design. Everything else that
            # appears while nodes exist (the ZAP authenticator threads) must be gone.
            return sorted(
                t.name for t in threading.enumerate() if not t.name.startswith("asyncio_")
            )

        await cycle()  # warm up: the event loop's own helper thread now exists
        baseline = node_threads()
        for _ in range(3):
            await cycle()
        await eventually(lambda: node_threads() == baseline, timeout=5.0)


async def test_unencrypted_mode_exists_for_benchmark_comparison() -> None:
    transport = ZmqTransport(ZmqOptions(secure=False))
    publisher, subscriber = Endpoint(transport), Endpoint(transport)
    try:
        await publisher.start()
        await subscriber.start()
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        await publisher.node.publish(TOPIC, b"{}", b"plain")
        await eventually(lambda: subscriber.payloads() == [b"plain"])
    finally:
        await asyncio.gather(publisher.node.close(), subscriber.node.close())


def test_windows_without_tornado_is_refused_at_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    # pyzmq needs tornado to work with asyncio's default event loop on Windows. A missing
    # package must be reported when the program starts, with the command that fixes it.
    monkeypatch.setattr(zmq_node, "_tornado_installed", lambda: False)
    monkeypatch.setattr(sys, "platform", "win32")
    with pytest.raises(ConfigError, match=r"tornado.*pip install -r requirements\.txt"):
        ZmqTransport()
    monkeypatch.setattr(sys, "platform", "linux")
    assert ZmqTransport().options.bind_host == "127.0.0.1"


async def test_windows_without_tornado_accepts_the_selector_loop_it_runs_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # tornado bridges only a Proactor loop. A selector loop has add_reader of its own.
    assert isinstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
    monkeypatch.setattr(zmq_node, "_tornado_installed", lambda: False)
    with monkeypatch.context() as on_windows:
        on_windows.setattr(sys, "platform", "win32")
        transport = ZmqTransport()
    publisher, subscriber = Endpoint(transport), Endpoint(transport)
    try:
        await publisher.start(subscriber)
        await subscriber.start(publisher)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
    finally:
        await asyncio.gather(publisher.node.close(), subscriber.node.close())


@pytest.fixture
def default_loop_policy() -> Iterator[None]:
    """asyncio's default loop policy, which the programs keep: Proactor loops on Windows."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)  # the policy API, Python 3.14
        previous = asyncio.get_event_loop_policy()
        asyncio.set_event_loop_policy(None)
    yield
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        asyncio.set_event_loop_policy(previous)


def test_a_node_on_a_selector_loop_starts_no_selector_thread(default_loop_policy: None) -> None:
    # On a loop without add_reader, pyzmq polls through a tornado thread that calls select()
    # on a copy of the socket list (common/event_loop.py). The node's authenticator runs a
    # loop of its own, which must not be one that needs such a thread either.
    def selector_threads() -> set[threading.Thread]:
        return {t for t in threading.enumerate() if t.name == "Tornado selector"}

    async def handshake(before: set[threading.Thread]) -> set[threading.Thread]:
        transport = ZmqTransport()
        publisher, subscriber = Endpoint(transport), Endpoint(transport)
        try:
            await publisher.start(subscriber)
            await subscriber.start(publisher)
            await subscriber.subscribe(publisher)
            await link_up(publisher, subscriber)  # the publisher's ZAP handler admitted it
            return selector_threads() - before
        finally:
            await asyncio.gather(publisher.node.close(), subscriber.node.close())

    loop = event_loop.new_event_loop()
    try:
        assert loop.run_until_complete(handshake(selector_threads())) == set()
    finally:
        loop.close()


async def _ignore(*frame: object) -> None:
    return None


# Keys that are no Z85 text of a Curve25519 key, by the way they fail.
NOT_CURVE_KEYS = {
    "a character outside Z85": "_" * 40,
    "32 characters, which libzmq reads as raw bytes": "k" * 32,
    "a group above 32 bits": "#" * 40,
    "the text of 36 bytes": "k" * 45,
}


@pytest.mark.parametrize("key", list(NOT_CURVE_KEYS.values()), ids=list(NOT_CURVE_KEYS))
async def test_a_key_that_is_no_curve_key_is_refused_where_it_enters_a_node(key: str) -> None:
    # Unchecked, such a key on the allowlist matched no client, and connect failed with a bare
    # "Invalid argument" or dialled with 32 characters read as raw key bytes.
    transport = ZmqTransport()
    peer = transport.new_identity()
    refused = transport.create_node(transport.new_identity())
    node = transport.create_node(transport.new_identity())
    try:
        with pytest.raises(ProtocolError, match="Curve key"):
            await refused.start(authorized_keys=[peer.public_key, key], on_message=_ignore)
        await node.start(authorized_keys=[peer.public_key], on_message=_ignore)
        with pytest.raises(ProtocolError, match="Curve key"):
            await node.connect(
                peer_id="user", endpoint="tcp://127.0.0.1:5000", public_key=key, topics=["x"]
            )
    finally:
        await asyncio.gather(refused.close(), node.close())


# The spellings of "every interface" that the cloud service's --host knows, and libzmq's own.
WILDCARD_BIND_HOSTS = ["0.0.0.0", "::", "", "*"]


@pytest.mark.parametrize("bind_host", WILDCARD_BIND_HOSTS)
def test_wildcard_bind_needs_an_advertise_host(bind_host: str) -> None:
    with pytest.raises(ConfigError, match="advertise"):
        ZmqTransport(ZmqOptions(bind_host=bind_host))


@pytest.mark.parametrize("bind_host", WILDCARD_BIND_HOSTS)
async def test_a_wildcard_bind_serves_peers_on_the_advertised_host(bind_host: str) -> None:
    # libzmq binds "" to one interface only, and fails to bind "::".
    transport = ZmqTransport(ZmqOptions(bind_host=bind_host, advertise_host="127.0.0.1"))
    publisher, subscriber = Endpoint(transport), Endpoint(ZmqTransport())
    try:
        await publisher.start(subscriber)
        await subscriber.start(publisher)
        assert re.fullmatch(r"tcp://127\.0\.0\.1:\d+", publisher.address)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
    finally:
        await asyncio.gather(publisher.node.close(), subscriber.node.close())


@pytest.mark.parametrize("bind_host", ["::1", "[::1]", "fe80::1", "::ffff:127.0.0.1", "[::]"])
def test_an_ipv6_bind_address_is_refused_at_startup(bind_host: str) -> None:
    # The data plane sockets have IPv6 off, so libzmq could never bind it.
    with pytest.raises(ConfigError, match="IPv6"):
        ZmqTransport(ZmqOptions(bind_host=bind_host, advertise_host="robot.example"))


@pytest.mark.parametrize(
    "options",
    [
        *(
            ZmqOptions(bind_host="0.0.0.0", advertise_host=host)
            for host in ["0.0.0.0", "*", "::1", "localhost.", "999.1.1.1", "224.0.0.1", "a b"]
        ),
        ZmqOptions(bind_host="10.0.0.300"),  # with no advertise host, peers dial the bind host
    ],
    ids=lambda options: f"bind {options.bind_host} advertise {options.advertise_host}",
)
def test_an_advertised_host_that_peers_cannot_dial_is_refused_at_startup(
    options: ZmqOptions,
) -> None:
    # Before, the cloud service refused the endpoint at every session setup.
    with pytest.raises(ConfigError, match="peers can dial"):
        ZmqTransport(options)


@pytest.mark.parametrize("bind_host", ["not a host!", "0.1.2.3", "255.255.255.255", "10.0.0.300"])
def test_a_bind_host_no_socket_can_bind_is_refused_at_startup_with_an_advertise_host_too(
    bind_host: str,
) -> None:
    # Peers dial the advertised host, and the socket binds this one at every session.
    with pytest.raises(ConfigError, match="no address a socket can bind"):
        ZmqTransport(ZmqOptions(bind_host=bind_host, advertise_host="robot.example"))


def test_a_bind_host_may_end_in_the_dot_of_an_absolute_name_with_an_advertise_host() -> None:
    # It never goes on the wire, and libzmq binds "localhost." as it binds "localhost".
    assert advertised_host("localhost.", "127.0.0.1") == "127.0.0.1"


async def test_triangle_over_real_sockets_with_curve() -> None:
    """The brief's mesh: three pub/sub servers, six encrypted directed links."""
    trio = await start_trio(ZmqTransport())
    try:
        await trio.wait_ready(10.0)
        await trio.robot.publish(Topic.SENSOR, {"state": 25.5})
        await trio.player.publish(Topic.PROCESSED, {"state": 25.5, "status": "normal"})
        await trio.user.publish(Topic.COMMAND, {"command": "forward"})
        robot, user, player = Role.ROBOT, Role.USER, Role.PLAYER
        await eventually(lambda: trio.inbox[player].payloads(Topic.SENSOR) == [{"state": 25.5}])
        await eventually(lambda: trio.inbox[user].payloads(Topic.SENSOR) == [{"state": 25.5}])
        await eventually(
            lambda: (
                trio.inbox[user].payloads(Topic.PROCESSED) == [{"state": 25.5, "status": "normal"}]
            )
        )
        await eventually(
            lambda: trio.inbox[robot].payloads(Topic.COMMAND) == [{"command": "forward"}]
        )
        assert trio.inbox[player].payloads(Topic.COMMAND) == []
        for role, session in trio.sessions.items():
            for other in Role:
                if other is not role:
                    assert session.stats.received[(other, Topic.STATUS)] > 0
    finally:
        await trio.close()


async def test_member_of_another_session_cannot_join_the_triangle() -> None:
    """Allowlists are per session: valid keys of one session open nothing in another."""
    transport = ZmqTransport()
    first = await start_trio(transport, session_id="session-a")
    second = await start_trio(transport, session_id="session-b", connect=False)
    try:
        await first.wait_ready(10.0)
        # The user of session B dials the robot of session A.
        await second.user.connect_peer(Role.ROBOT, first.endpoints[Role.ROBOT])
        await first.robot.publish(Topic.SENSOR, {"state": 1.0})
        await eventually(lambda: len(first.inbox[Role.USER].payloads(Topic.SENSOR)) == 1)
        await asyncio.sleep(0.3)
        assert second.inbox[Role.USER].messages == []
        assert second.user.stats.dropped == 0  # nothing even arrived
    finally:
        await asyncio.gather(first.close(), second.close())


async def test_a_cancelled_close_still_releases_the_port_and_the_threads() -> None:
    transport = ZmqTransport()

    async def ignore(*frame: object) -> None:
        return None

    async def linked_pair() -> tuple[PubSubNode, PubSubNode, str]:
        first, second = transport.new_identity(), transport.new_identity()
        node, peer = transport.create_node(first), transport.create_node(second)
        endpoint = await node.start(authorized_keys=[second.public_key], on_message=ignore)
        peer_endpoint = await peer.start(authorized_keys=[first.public_key], on_message=ignore)
        await node.connect(
            peer_id="user", endpoint=peer_endpoint, public_key=second.public_key, topics=["x"]
        )
        return node, peer, endpoint

    def node_threads() -> list[str]:
        return sorted(t.name for t in threading.enumerate() if not t.name.startswith("asyncio_"))

    node, peer, _ = await linked_pair()
    await asyncio.gather(node.close(), peer.close())
    baseline = node_threads()  # the event loop's own helper thread exists from here on

    node, peer, endpoint = await linked_pair()
    try:
        closing = asyncio.create_task(node.close())
        await asyncio.sleep(0)  # close() now waits for the link's receive task
        closing.cancel()
        await asyncio.gather(closing, return_exceptions=True)
        await node.close()  # returns when the teardown the first call began is complete
        host, port = endpoint.removeprefix("tcp://").rsplit(":", 1)
        with socket.socket() as probe:
            probe.bind((host, int(port)))  # the port is free again
        with pytest.raises(RuntimeError, match="not running"):
            await node.publish("x", b"{}", b"{}")
    finally:
        await peer.close()
    await eventually(lambda: node_threads() == baseline, timeout=5.0)
