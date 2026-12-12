"""ZeroMQ implementation of ``PubSubNode``.

Socket layout per node:

- one PUB socket, bound to an ephemeral TCP port: this entity's publishing endpoint,
- one SUB socket per peer, connected to that peer's publishing endpoint.

One SUB socket per peer means the socket a frame arrives on identifies its sender, and CURVE
makes that identification unforgeable (docs/DESIGN.md section 6.2).

Security: the PUB socket is a CURVE server whose ZAP handler accepts exactly the keys given
to ``start``. Each SUB socket is a CURVE client that pins the peer's public key.

Assumption: IPv4 addresses or hostnames. IPv6 is out of scope.

Assumption: every member can reach the advertised address of the other two. That holds on
one machine, a LAN or a VPN. NAT traversal is discussed in docs/DESIGN.md section 14.
"""

from __future__ import annotations

import asyncio
import importlib.util
import logging
import struct
import sys
import warnings
from collections.abc import Collection, Iterable
from dataclasses import dataclass

import zmq
import zmq.asyncio
from zmq.auth.base import Authenticator
from zmq.auth.thread import AuthenticationThread, ThreadAuthenticator
from zmq.utils import z85

from common.errors import ConfigError, ProtocolError
from common.event_loop import new_event_loop
from common.hosts import advertised_host, bind_address
from common.protocol import _shown, validate_tcp_endpoint
from common.pubsub.base import (
    MAX_FRAME_BYTES,
    MessageHandler,
    NodeIdentity,
    PubSubNode,
    Transport,
    check_frame_sizes,
)
from common.tasks import Teardown

# asyncio's default loop on Windows (Proactor) has no add_reader. pyzmq supports it with a
# helper selector thread from tornado and warns once. The programs and the tests run a
# selector loop (common/event_loop.py). A caller may still bring a Proactor loop, and
# ``_check_asyncio_support`` makes sure tornado is present for that case. Only Windows has a
# Proactor loop, so the filter matches nothing elsewhere.
warnings.filterwarnings(
    "ignore",
    message="Proactor event loop does not implement add_reader",
    category=RuntimeWarning,
)

_ZAP_DOMAIN = "mesh"
_FRAME_COUNT = 3  # topic, header, payload
# ZMQ_MAXMSGSIZE is checked against the encrypted frame, which is 33 bytes larger than the
# plaintext with CURVE. The margin keeps a frame of exactly the limit acceptable.
_WIRE_OVERHEAD_MARGIN = 256
# Largest frame a publishing socket accepts from a subscriber. A subscription to the longest
# valid topic is below 150 bytes on the wire, and a CURVE handshake command below 400.
_INBOUND_LIMIT_ON_PUB = 1024
# A Curve25519 public key is 32 bytes, written as 40 characters of Z85.
_CURVE_KEY_CHARS = 40
_CURVE_KEY_BYTES = 32
# Seconds the ZAP authenticator thread may take to start, as in pyzmq.
AUTH_START_TIMEOUT = 10.0


def _check_curve_key(key: object) -> None:
    """Raise ``ProtocolError`` unless ``key`` is the Z85 text of a Curve25519 public key.

    The cloud service relays keys as text. Unchecked, a bad key on the allowlist matches no
    client, and ``connect`` hands it to libzmq, which reads 32 characters as raw key bytes and
    refuses other bad keys with a bare "Invalid argument". The session then fails late or
    without a reason.
    """
    try:
        valid = (
            isinstance(key, str)
            and len(key) == _CURVE_KEY_CHARS
            and len(z85.decode(key)) == _CURVE_KEY_BYTES
        )
    except (ValueError, KeyError, struct.error):  # not ASCII, not Z85, a group above 32 bits
        valid = False
    if not valid:
        raise ProtocolError(
            f"public key {_shown(key)} is no Curve key: expected {_CURVE_KEY_CHARS} Z85 "
            f"characters that decode to {_CURVE_KEY_BYTES} bytes"
        )


@dataclass(frozen=True)
class ZmqOptions:
    """Tunable socket settings. Defaults follow docs/DESIGN.md section 6.4."""

    bind_host: str = "127.0.0.1"
    advertise_host: str | None = None
    secure: bool = True
    send_hwm: int = 100
    recv_hwm: int = 100
    max_message_bytes: int = MAX_FRAME_BYTES
    heartbeat_interval_ms: int = 500
    heartbeat_timeout_ms: int = 1500
    reconnect_interval_ms: int = 100
    reconnect_interval_max_ms: int = 2000
    close_linger_ms: int = 100

    def bind_address(self) -> str:
        """Host part of the address the publishing socket binds."""
        return bind_address(self.bind_host)

    def advertised_host(self) -> str:
        """Host peers dial. Raise ``ConfigError`` for hosts that fail at every session."""
        return advertised_host(self.bind_host, self.advertise_host)


def _tornado_installed() -> bool:
    """True if Python can find the tornado package. Nothing is imported."""
    return importlib.util.find_spec("tornado") is not None


def _check_asyncio_support() -> None:
    """Raise ``ConfigError`` where pyzmq cannot work with the event loop of this process.

    Only Windows is affected: see the note at the top of this module. Without this check
    the failure would surface as a traceback from inside pyzmq at the first session.
    """
    if sys.platform != "win32" or _tornado_installed():
        return
    try:
        loop: object = asyncio.get_running_loop()
    except RuntimeError:
        loop = None  # not started yet: assume asyncio.run, which makes a Proactor loop
    proactor = getattr(asyncio, "ProactorEventLoop", ())
    if loop is not None and not isinstance(loop, proactor):
        return  # a selector loop chosen on purpose has add_reader and needs no bridge
    raise ConfigError(
        "ZeroMQ needs the tornado package for asyncio support on Windows. "
        "Install the dependencies with: python -m pip install -r requirements.txt"
    )


class ZmqTransport(Transport):
    """Creates CURVE identities and ZeroMQ nodes that share one set of options."""

    def __init__(self, options: ZmqOptions | None = None) -> None:
        """Keep ``options`` for every node.

        Raise ``ConfigError`` at once for a host or an event loop that would fail at the first
        session.
        """
        self._options = options or ZmqOptions()
        # Fail at startup, not at the first session.
        self._options.advertised_host()
        _check_asyncio_support()

    @classmethod
    def for_hosts(cls, bind_host: str, advertise_host: str | None = None) -> ZmqTransport:
        """Transport with default socket settings on the given interface."""
        return cls(ZmqOptions(bind_host=bind_host, advertise_host=advertise_host))

    @property
    def options(self) -> ZmqOptions:
        """The socket settings that every node of this transport uses."""
        return self._options

    def new_identity(self) -> NodeIdentity:
        """Generate a fresh CURVE key pair, both keys as Z85 text."""
        public, secret = zmq.curve_keypair()
        return NodeIdentity(public_key=public.decode("ascii"), secret_key=secret.decode("ascii"))

    def create_node(self, identity: NodeIdentity) -> PubSubNode:
        """Return an unstarted ``ZmqPubSubNode`` with this transport's options."""
        return ZmqPubSubNode(identity, self._options)


class _Allowlist:
    """ZAP credentials provider: accept a CURVE client only if its key is on the list."""

    def __init__(self, keys: Collection[str], logger: logging.Logger) -> None:
        """Hold ``keys`` as the bytes the ZAP callback compares, and log refusals to ``logger``."""
        self._keys = frozenset(key.encode("ascii") for key in keys)
        self._logger = logger

    def callback(self, domain: str, key: bytes) -> bool:
        """Return True if the client's Z85 public ``key`` is on the list.

        A refusal is logged with the first eight characters of the key.
        """
        # Runs on the authenticator thread. The set is immutable, so no lock is needed.
        allowed = key in self._keys
        if not allowed:
            self._logger.warning(
                "rejected a CURVE client whose key %s... is not on the session allowlist",
                key[:8].decode("ascii", "replace"),
            )
        return allowed


class _AuthenticationThread(AuthenticationThread):
    """pyzmq's authenticator thread, on a loop from ``common.event_loop``.

    pyzmq's own thread makes asyncio's default loop, which on Windows needs tornado's select
    thread. That thread can call select() on the pipe socket after this thread closed it.
    """

    def run(self) -> None:
        """Run pyzmq's authenticator on a selector loop, then close the pipe and the loop."""
        loop = new_event_loop()
        try:
            loop.run_until_complete(self._run())
        finally:
            # pyzmq's run() closes the pipe only if it is set. It always is: the thread gets it
            # when it is made, and pyzmq's loop never clears it.
            self.pipe.close()
            loop.close()


class _Authenticator(ThreadAuthenticator):
    """``ThreadAuthenticator`` with ``_AuthenticationThread`` as its thread."""

    def start(self) -> None:
        """Start the authenticator as pyzmq does, on ``_AuthenticationThread``.

        Raise RuntimeError if the thread is not up within ``AUTH_START_TIMEOUT``.
        """
        # The body of pyzmq's start() (pyzmq 26 and 27), with the thread class replaced and
        # the start timeout in AUTH_START_TIMEOUT.
        Authenticator.start(self)
        self.pipe = self.context.socket(zmq.PAIR, socket_class=zmq.Socket)
        self.pipe.linger = 1
        self.pipe.bind(self.pipe_endpoint)
        thread_pipe = self.context.socket(zmq.PAIR, socket_class=zmq.Socket)
        thread_pipe.linger = 1
        thread_pipe.connect(self.pipe_endpoint)
        self.thread = _AuthenticationThread(authenticator=self, pipe=thread_pipe)
        self.thread.start()
        if not self.thread.started.wait(timeout=AUTH_START_TIMEOUT):
            raise RuntimeError("Authenticator thread failed to start")


@dataclass
class _Link:
    """One outgoing link: the SUB socket to a peer, the task that reads it, the peer's endpoint."""

    socket: zmq.asyncio.Socket
    task: asyncio.Task[None]
    endpoint: str


class ZmqPubSubNode(PubSubNode):
    """See the module docstring."""

    def __init__(self, identity: NodeIdentity, options: ZmqOptions) -> None:
        """Prepare an unstarted node.

        ``start`` creates its context, its authenticator and its PUB socket.
        """
        self._identity = identity
        self._options = options
        self._logger = logging.getLogger("mesh.zmq")
        self._context: zmq.asyncio.Context | None = None
        self._authenticator: _Authenticator | None = None
        self._pub: zmq.asyncio.Socket | None = None
        self._links: dict[str, _Link] = {}
        self._on_message: MessageHandler | None = None
        self._endpoint: str | None = None
        self._closed = False
        self._teardown = Teardown(self._release, name="zmq-node-close")

    async def start(self, *, authorized_keys: Collection[str], on_message: MessageHandler) -> str:
        """Bind the PUB socket and return the endpoint peers should dial.

        With ``secure`` on, only ``authorized_keys`` may subscribe. A failure closes the node and
        releases everything made so far.
        """
        if self._context is not None or self._closed:
            raise RuntimeError("node was already started")
        # Refuse a malformed key before anything is created.
        for key in authorized_keys:
            _check_curve_key(key)
        self._on_message = on_message
        # One context per node: its ZAP handler and its allowlist belong to this session only.
        self._context = zmq.asyncio.Context()
        try:
            if self._options.secure:
                # The ZAP handler must exist before bind. Without one, libzmq accepts every client.
                self._authenticator = _Authenticator(self._context)
                self._authenticator.start()
                # The provider is registered under the PUB socket's ZAP domain. A provider
                # under another domain is never consulted and every client is denied.
                self._authenticator.configure_curve_callback(
                    domain=_ZAP_DOMAIN,
                    credentials_provider=_Allowlist(authorized_keys, self._logger),
                )
            # The PUB socket, with the shared options and a send queue of at most ``send_hwm``
            # messages for each subscriber.
            pub = self._context.socket(zmq.PUB)
            self._pub = pub
            self._apply_common_options(pub)
            pub.setsockopt(zmq.SNDHWM, self._options.send_hwm)
            # The only frames a PUB socket receives are handshakes, heartbeats and
            # subscriptions. Without a cap, one huge subscription prefix from an admitted
            # peer would be buffered in this process.
            pub.setsockopt(zmq.MAXMSGSIZE, _INBOUND_LIMIT_ON_PUB)
            # Make the socket a CURVE server with this node's key pair. Its ZAP domain selects the
            # allowlist above.
            if self._options.secure:
                pub.setsockopt_string(zmq.ZAP_DOMAIN, _ZAP_DOMAIN)
                pub.setsockopt(zmq.CURVE_SERVER, 1)
                pub.setsockopt(zmq.CURVE_SECRETKEY, self._identity.secret_key.encode("ascii"))
                pub.setsockopt(zmq.CURVE_PUBLICKEY, self._identity.public_key.encode("ascii"))
            # Port 0 semantics: the OS picks a free port, so sessions never collide.
            pub.bind(f"tcp://{self._options.bind_address()}:*")
            # Peers dial the advertised host at the port the OS chose.
            bound = pub.getsockopt_string(zmq.LAST_ENDPOINT)
            port = bound.rsplit(":", 1)[1]
            self._endpoint = f"tcp://{self._options.advertised_host()}:{port}"
        # Any failure, a cancellation included, closes the node for good and releases what was
        # already made.
        except BaseException:
            await self.close()
            raise
        return self._endpoint

    async def connect(
        self, *, peer_id: str, endpoint: str, public_key: str, topics: Collection[str]
    ) -> None:
        """Dial the peer at ``endpoint`` with a SUB socket of its own, subscribe to ``topics`` and
        start reading. Raise ``ProtocolError`` for a bad endpoint or key.
        """
        if self._context is None or self._closed:
            raise RuntimeError("node is not running")
        # Defense in depth: the cloud service validates endpoints too, before relaying them.
        validate_tcp_endpoint(endpoint)
        _check_curve_key(public_key)
        # One link per peer. A repeated call changes nothing, and a different endpoint for the same
        # peer is only logged.
        existing = self._links.get(peer_id)
        if existing is not None:
            if existing.endpoint != endpoint:
                self._logger.warning(
                    "peer %s is already linked to %s; ignoring %s",
                    peer_id,
                    existing.endpoint,
                    endpoint,
                )
            return
        # Each peer gets a SUB socket of its own, so the socket a message arrives on names the
        # sender.
        sub = self._context.socket(zmq.SUB)
        try:
            # Common options, then caps on the receive queue and on one incoming frame, with room
            # for the CURVE overhead.
            self._apply_common_options(sub)
            sub.setsockopt(zmq.RCVHWM, self._options.recv_hwm)
            sub.setsockopt(zmq.MAXMSGSIZE, self._options.max_message_bytes + _WIRE_OVERHEAD_MARGIN)
            # As a CURVE client the socket proves this node's key and accepts only the server that
            # holds ``public_key``.
            if self._options.secure:
                sub.setsockopt(zmq.CURVE_SERVERKEY, public_key.encode("ascii"))
                sub.setsockopt(zmq.CURVE_PUBLICKEY, self._identity.public_key.encode("ascii"))
                sub.setsockopt(zmq.CURVE_SECRETKEY, self._identity.secret_key.encode("ascii"))
            # Every filter is set before connect, so libzmq sends them in one batch
            # (docs/DESIGN.md section 4.4).
            wanted = frozenset(topics)
            for topic in sorted(wanted):
                sub.setsockopt(zmq.SUBSCRIBE, topic.encode("utf-8"))
            sub.connect(endpoint)
        # A socket that fails to set up is closed at once.
        except BaseException:
            sub.close(linger=0)
            raise
        # One task per link reads the socket and reports each message under ``peer_id``.
        task = asyncio.create_task(self._receive(peer_id, sub, wanted), name=f"zmq-recv-{peer_id}")
        self._links[peer_id] = _Link(socket=sub, task=task, endpoint=endpoint)

    async def publish(self, topic: str, header: bytes, payload: bytes) -> None:
        """Send the topic, header and payload as one message of three frames.

        Raise ``MessageTooLarge``, and send nothing, if a frame is above the limit.
        """
        if self._pub is None or self._closed:
            raise RuntimeError("node is not running")
        # A receiver disconnects a peer that exceeds ZMQ_MAXMSGSIZE, and libzmq does not
        # redial after a protocol violation. Refusing here keeps honest members connected.
        check_frame_sizes(self._options.max_message_bytes, topic, header, payload)
        # PUB never blocks: frames for a slow or absent subscriber are dropped at the HWM.
        await self._pub.send_multipart([topic.encode("utf-8"), header, payload])

    async def close(self) -> None:
        """End the node for good and release its sockets, its authenticator thread and its context.

        From the first call on, ``publish`` and ``connect`` raise RuntimeError.
        """
        # Publishing and dialing end at once. The sockets, the authenticator thread and the
        # context are released once and completely, whoever calls and whoever is cancelled.
        self._closed = True
        await self._teardown()

    async def _release(self) -> None:
        """Cancel the receive tasks, then release the sockets, the authenticator and the context."""
        # Take the links over, cancel their receive tasks and wait for them to end.
        links, self._links = self._links, {}
        for link in links.values():
            link.task.cancel()
        try:
            if links:
                tasks = [link.task for link in links.values()]
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            # Nothing in here waits. The sockets and the authenticator thread are released
            # even when this very task is cancelled, which asyncio.run does to every task
            # when the interpreter is interrupted.
            terminated = self._release_sockets(links.values())
        # Wait for the context to end on its executor thread.
        if terminated is not None:
            await terminated

    def _release_sockets(self, links: Iterable[_Link]) -> asyncio.Future[None] | None:
        """Close every socket now. Return the future of the context's termination."""
        # The SUB sockets close at once, with no linger.
        for link in links:
            link.socket.close(linger=0)
        if self._pub is not None:
            # A short linger lets the final status message reach the wire.
            self._pub.close(linger=self._options.close_linger_ms)
            self._pub = None
        # Stop the ZAP handler's thread.
        if self._authenticator is not None:
            self._authenticator.stop()
            self._authenticator = None
        context, self._context = self._context, None
        if context is None:
            return None
        # term() waits for the PUB linger, so it runs off the event loop.
        return asyncio.get_running_loop().run_in_executor(None, context.term)

    def _apply_common_options(self, socket: zmq.asyncio.Socket) -> None:
        """Set what every node socket shares: no linger, the redial pace and ZMTP heartbeats."""
        options = self._options
        socket.setsockopt(zmq.LINGER, 0)
        socket.setsockopt(zmq.RECONNECT_IVL, options.reconnect_interval_ms)
        socket.setsockopt(zmq.RECONNECT_IVL_MAX, options.reconnect_interval_max_ms)
        # ZMTP heartbeats detect half open TCP connections, so a silent link is redialed.
        socket.setsockopt(zmq.HEARTBEAT_IVL, options.heartbeat_interval_ms)
        socket.setsockopt(zmq.HEARTBEAT_TIMEOUT, options.heartbeat_timeout_ms)
        socket.setsockopt(zmq.HEARTBEAT_TTL, options.heartbeat_timeout_ms)

    async def _receive(self, peer_id: str, sub: zmq.asyncio.Socket, topics: frozenset[str]) -> None:
        """Read the link to ``peer_id`` and pass each well formed message to the handler.

        A socket error ends the link.
        """
        assert self._on_message is not None
        while True:
            # A socket error ends this link. It is logged unless the node is closing.
            try:
                frames = await sub.recv_multipart()
            except zmq.ZMQError as exc:
                if not self._closed:
                    self._logger.warning("link to %s stopped receiving: %s", peer_id, exc)
                return
            # A message has exactly three frames: topic, header and payload.
            if len(frames) != _FRAME_COUNT:
                self._logger.warning(
                    "dropped a %d frame message from %s (expected %d)",
                    len(frames),
                    peer_id,
                    _FRAME_COUNT,
                )
                continue
            # The topic frame must exactly match a topic this link asked for.
            topic = frames[0].decode("utf-8", "replace")
            if topic not in topics:
                continue  # ZeroMQ filters by prefix; this enforces the exact topic
            # The handler learns the sender from the link, which CURVE makes unforgeable.
            try:
                await self._on_message(peer_id, topic, frames[1], frames[2])
            except Exception:
                # A handler bug must not end the link. The message is lost, the link lives.
                self._logger.exception("message handler failed for %s from %s", topic, peer_id)
