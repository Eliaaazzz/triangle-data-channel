"""The control channel: typed messages over a WebSocket, or over memory for tests.

``ControlChannel`` is what the cloud service, the Robot, the User and the Player program
against. ``ControlClient`` adds request and response correlation for the User.

Reference: docs/DESIGN.md sections 2 and 5.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import ssl
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any, Literal

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

from common.config import is_loopback, parse_cloud_url
from common.errors import (
    ChannelClosed,
    CloudError,
    ConfigError,
    ControlConnectError,
    ProtocolError,
)
from common.protocol import MAX_MESSAGE_BYTES, Error, Message, decode
from common.tasks import abandon, wait_for

DEFAULT_OPEN_TIMEOUT = 5.0
DEFAULT_PING_INTERVAL = 5.0
DEFAULT_PING_TIMEOUT = 5.0
# How long closing waits for the peer's half of the closing handshake. A peer that stopped
# reading would otherwise hold a shutting down robot for the library's default of 10 s.
DEFAULT_CLOSE_TIMEOUT = 1.0


class ControlChannel(ABC):
    """A bidirectional stream of protocol messages."""

    @abstractmethod
    async def send(self, message: Message) -> None:
        """Send one message. Raise ``ChannelClosed`` if the channel is gone."""

    @abstractmethod
    async def receive(self) -> Message:
        """Wait for the next message.

        Raise ``ChannelClosed`` when the channel is gone, and ``ProtocolError`` for a message
        that cannot be decoded. The channel stays usable after a ``ProtocolError``.
        """

    @abstractmethod
    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the channel. Idempotent."""

    @property
    def remote(self) -> str:
        """Human readable address of the other side, for logs."""
        return "unknown"

    @property
    def remote_is_local(self) -> bool:
        """True if the other side runs on this machine, as far as the channel can tell."""
        return True


class WebSocketChannel(ControlChannel):
    """Adapter over a ``websockets`` connection, client or server side."""

    def __init__(self, connection: Any) -> None:
        """Wrap ``connection``, which is already open."""
        self._connection = connection

    def _remote_address(self) -> tuple[Any, ...] | None:
        """The other side's address as a ``(host, port, ...)`` tuple, or None if the connection
        gives no such tuple.
        """
        address = getattr(self._connection, "remote_address", None)
        return address if isinstance(address, tuple) and len(address) >= 2 else None

    @property
    def remote(self) -> str:
        """The other side as ``host:port``, or ``unknown``."""
        address = self._remote_address()
        return f"{address[0]}:{address[1]}" if address else "unknown"

    @property
    def remote_is_local(self) -> bool:
        """True if the other side's address is a loopback address."""
        # An unknown address counts as remote: the stricter answer.
        address = self._remote_address()
        return address is not None and is_loopback(str(address[0]))

    async def send(self, message: Message) -> None:
        """Send ``message`` as one JSON text frame.

        Raise ``ChannelClosed`` if the connection has closed.
        """
        try:
            await self._connection.send(message.encode())
        except ConnectionClosed as exc:
            raise ChannelClosed(str(exc)) from exc

    async def receive(self) -> Message:
        """Wait for the next frame and decode it.

        Raise ``ChannelClosed`` once the connection has closed, and ``ProtocolError`` for a frame
        that does not decode to a valid message.
        """
        try:
            raw = await self._connection.recv()
        except ConnectionClosed as exc:
            raise ChannelClosed(str(exc)) from exc
        return decode(raw)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Run the closing handshake with ``code`` and ``reason``.

        The wait for the peer is bounded by the connection's close timeout.
        """
        await self._connection.close(code, reason)


def client_tls_context(url: str, tls_ca: str | None = None) -> ssl.SSLContext | None:
    """TLS settings for ``url``: none for ``ws://``, verified TLS for ``wss://``.

    Raise ``ConfigError`` for a URL or a CA bundle that can never work, and for a CA bundle
    with a ``ws://`` URL: that connection verifies nothing, whatever the bundle says.
    """
    scheme, _ = parse_cloud_url(url)
    if scheme != "wss":
        if tls_ca:
            raise ConfigError(f"--tls-ca needs a wss:// cloud URL, got {url}")
        return None
    try:
        return ssl.create_default_context(cafile=tls_ca)
    except (OSError, ssl.SSLError) as exc:
        raise ConfigError(f"cannot load the CA bundle {tls_ca!r}: {exc}") from exc


def _proxy_setting(url: str) -> Literal[True] | None:
    """The ``proxy`` argument of ``websockets.connect`` for ``url``.

    From version 15 on, websockets dials through the proxy that the environment names
    (``HTTP_PROXY``, ``HTTPS_PROXY`` and the like), or on Windows the system settings. A proxy
    on another host cannot reach this machine's loopback address, so a loopback URL goes
    direct (``None``). Other hosts keep the library's default (``True``), which also honours
    ``NO_PROXY``.
    """
    _, host = parse_cloud_url(url)
    return None if is_loopback(host) else True


async def connect_websocket(
    url: str,
    *,
    tls_ca: str | None = None,
    ssl_context: ssl.SSLContext | None = None,
    open_timeout: float = DEFAULT_OPEN_TIMEOUT,
    ping_interval: float = DEFAULT_PING_INTERVAL,
    ping_timeout: float = DEFAULT_PING_TIMEOUT,
    close_timeout: float = DEFAULT_CLOSE_TIMEOUT,
) -> WebSocketChannel:
    """Open the control channel to the cloud service. Raise ``ControlConnectError`` on failure.

    WebSocket ping and pong run under the hood, so a dead peer closes the channel within
    ``ping_interval + ping_timeout`` even when no application message is in flight.
    """
    # Build the TLS settings from the URL, unless the caller made them already.
    if ssl_context is None:
        ssl_context = client_tls_context(url, tls_ca)
    # Dial the cloud service. The library closes the connection on any incoming message above
    # ``MAX_MESSAGE_BYTES``.
    try:
        connection = await websockets.connect(
            url,
            ssl=ssl_context,
            proxy=_proxy_setting(url),
            open_timeout=open_timeout,
            ping_interval=ping_interval,
            ping_timeout=ping_timeout,
            close_timeout=close_timeout,
            max_size=MAX_MESSAGE_BYTES,
        )
    # Refused connections, timeouts and failed handshakes all become a ``ControlConnectError`` that
    # names the URL.
    except (OSError, asyncio.TimeoutError, WebSocketException) as exc:
        raise ControlConnectError(f"cannot reach {url}: {type(exc).__name__}: {exc}") from exc
    return WebSocketChannel(connection)


# Opens a new control channel. Entities take one as a constructor argument, so tests can
# hand them in memory channels and the real programs hand them WebSockets.
Connector = Callable[[], Awaitable[ControlChannel]]


def websocket_connector(url: str, *, tls_ca: str | None = None) -> Connector:
    """A ``Connector`` that dials the cloud service at ``url``.

    The URL and the CA bundle are checked here, once, so a setting that can never work
    stops the program at startup with a ``ConfigError``.
    """
    ssl_context = client_tls_context(url, tls_ca)

    async def connect() -> ControlChannel:
        """Dial ``url`` with the TLS settings that ``websocket_connector`` built once.

        Raise ``ControlConnectError`` if the dial fails.
        """
        return await connect_websocket(url, ssl_context=ssl_context)

    return connect


# ------------------------------------------------------------------------------- in memory


class MemoryChannel(ControlChannel):
    """One end of an in process channel pair. Messages pass through the real codec."""

    _CLOSED = object()

    def __init__(self, name: str) -> None:
        """Create an unpaired end named ``name``, with an empty inbox.

        ``pair`` links two of them.
        """
        self._name = name
        self._inbox: asyncio.Queue[Any] = asyncio.Queue()
        self._peer: MemoryChannel | None = None
        self._closed = False
        self._closed_here = False

    @classmethod
    def pair(
        cls, left: str = "client", right: str = "server"
    ) -> tuple[MemoryChannel, MemoryChannel]:
        """Return two linked ends named ``left`` and ``right``.

        What one sends the other receives, and each shows the other's name as its ``remote``.
        """
        a, b = cls(left), cls(right)
        a._peer, b._peer = b, a
        return a, b

    @property
    def remote(self) -> str:
        """``memory:`` followed by the peer's name, or ``memory:?`` before pairing. For logs."""
        return f"memory:{self._peer._name if self._peer else '?'}"

    @property
    def closed(self) -> bool:
        """True once this end or its peer has closed."""
        return self._closed

    async def send(self, message: Message) -> None:
        """Encode ``message`` and put it in the peer's inbox.

        Raise ``ChannelClosed`` if either end has closed or this end has no peer.
        """
        peer = self._peer
        if self._closed or peer is None or peer._closed:
            raise ChannelClosed("memory channel is closed")
        peer._inbox.put_nowait(message.encode())

    async def send_raw(self, raw: str) -> None:
        """Deliver an arbitrary frame. Tests use it to send malformed input."""
        peer = self._peer
        if self._closed or peer is None or peer._closed:
            raise ChannelClosed("memory channel is closed")
        peer._inbox.put_nowait(raw)

    async def receive(self) -> Message:
        """Wait for the next frame from the peer and decode it.

        Raise ``ChannelClosed`` at once after a local close, and after a remote close once the
        earlier frames are read.
        """
        # Like a WebSocket: after a remote close, what the peer sent before closing is still
        # delivered, in order, and only then is the closure reported.
        if self._closed_here:
            raise ChannelClosed("memory channel is closed")
        item = await self._inbox.get()
        if item is self._CLOSED:
            self._inbox.put_nowait(self._CLOSED)  # keep later receivers from blocking
            raise ChannelClosed("memory channel was closed")
        return decode(item)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close both ends: each inbox gets an end marker behind the frames it already holds.

        ``code`` and ``reason`` are ignored.
        """
        if self._closed_here:
            return
        already_closed = self._closed
        self._closed = self._closed_here = True
        if already_closed:
            return  # the peer closed first and both inboxes already hold the marker
        self._inbox.put_nowait(self._CLOSED)
        peer = self._peer
        if peer is not None and not peer._closed:
            peer._closed = True
            peer._inbox.put_nowait(self._CLOSED)


# ------------------------------------------------------------------------ request/response

PushHandler = Callable[[Message], Awaitable[None]]
RequestFactory = Callable[[str], Message]


class ControlClient:
    """Request and response correlation plus push dispatch over one ``ControlChannel``.

    A single reader task owns ``receive``. Every incoming message goes to ``on_push`` first.
    A message that carries the ``req_id`` of a pending request also resolves that request.
    """

    def __init__(
        self,
        channel: ControlChannel,
        *,
        on_push: PushHandler | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        """Wrap ``channel``. ``on_push`` sees every incoming message. ``start`` begins reading."""
        self._channel = channel
        self._on_push = on_push
        self._logger = logger or logging.getLogger("mesh.control")
        self._pending: dict[str, asyncio.Future[Message]] = {}
        self._ids = itertools.count(1)
        self._reader: asyncio.Task[None] | None = None
        self._closed = asyncio.Event()

    def start(self) -> None:
        """Start the task that reads the channel. Does nothing if this client already has one."""
        if self._reader is None:
            self._reader = asyncio.create_task(self._read(), name="control-reader")

    @property
    def is_closed(self) -> bool:
        """True once the reader has ended or ``close`` has released the client."""
        return self._closed.is_set()

    async def wait_closed(self) -> None:
        """Wait until the reader has ended or ``close`` has released the client."""
        await self._closed.wait()

    async def send(self, message: Message) -> None:
        """Send ``message`` with no reply expected.

        Raise ``ChannelClosed`` if the channel is gone.
        """
        await self._channel.send(message)

    async def request(self, factory: RequestFactory, *, timeout: float) -> Message:
        """Send ``factory(req_id)`` and wait for the reply that carries the same ``req_id``.

        ``timeout`` bounds the send and the wait for the reply together. Raise ``CloudError``
        if the reply is an ``error``, ``ChannelClosed`` if the channel closes first,
        ``asyncio.TimeoutError`` if nothing arrives in time.

        A send that is still unfinished at the deadline can deliver the request later, and
        then nobody knows whether the cloud service acts on it. So the client closes the
        channel before it raises, which adds the time the channel takes to close. The cloud
        service ends the session of a closed connection, whatever the request did, and the
        owner of the client handles a lost connection.
        """
        # A closed client has no reader, so no reply could arrive.
        if self.is_closed:
            raise ChannelClosed("control channel is closed")
        # One deadline covers the send and the wait. The future is registered before the send, so
        # even a fast reply finds it.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        req_id = str(next(self._ids))
        future: asyncio.Future[Message] = loop.create_future()
        self._pending[req_id] = future
        try:
            # Send the request. If the send times out, the channel is closed before the error is
            # raised, because the request may still reach the cloud service later.
            try:
                await wait_for(self._channel.send(factory(req_id)), timeout)
            except asyncio.TimeoutError:
                await self.close()
                raise
            # Wait for the reply with the time the send left.
            reply = await wait_for(future, deadline - loop.time())
        finally:
            self._pending.pop(req_id, None)
            # A close or a lost channel fails every pending future, also the future of a
            # request whose send has not finished, and nothing awaits that one.
            abandon(future)
        # An ``error`` reply becomes a ``CloudError`` with its code and text.
        if isinstance(reply, Error):
            raise CloudError(reply.code, reply.message)
        return reply

    async def close(self) -> None:
        """Close the channel, end the reader and fail the pending requests.

        An error of the channel's own close is logged and does not leave this method. The
        reader, the requests and the closed flag are released whatever the channel does, and a
        cancellation reaches the caller after that release.
        """
        try:
            await self._channel.close()
        except Exception as exc:
            self._logger.debug("error while closing the control channel: %r", exc)
        finally:
            await self._release()

    async def _release(self) -> None:
        """Cancel the reader and wait for it, unless ``close`` runs inside it.

        Then fail the pending requests and mark the client closed, even if that wait is cancelled.
        """
        reader, self._reader = self._reader, None
        try:
            if reader is not None and reader is not asyncio.current_task():
                reader.cancel()
                await asyncio.gather(reader, return_exceptions=True)
        finally:
            self._fail_pending(ChannelClosed("control channel closed"))
            self._closed.set()

    async def _read(self) -> None:
        """Read messages until the channel closes.

        Each goes to ``on_push`` and then to the request whose ``req_id`` it carries.
        """
        try:
            while True:
                # Wait for the next message. A malformed one is logged and skipped, and the channel
                # stays usable.
                try:
                    message = await self._channel.receive()
                except ProtocolError as exc:
                    self._logger.warning("ignored a malformed control message: %s", exc)
                    continue
                # Every message goes to the push handler first. Its errors are logged so one bad
                # message cannot stop the reader, and a closed channel still ends the loop.
                if self._on_push is not None:
                    try:
                        await self._on_push(message)
                    except ChannelClosed:
                        raise
                    except Exception:
                        self._logger.exception("push handler failed for %s", message.TYPE)
                # A message that carries the ``req_id`` of a waiting request also answers it.
                req_id = getattr(message, "req_id", None)
                future = self._pending.get(req_id) if isinstance(req_id, str) else None
                if future is not None and not future.done():
                    future.set_result(message)
        # The channel is gone: fail every request still waiting.
        except ChannelClosed as exc:
            self._fail_pending(exc)
        # ``is_closed`` turns true however the reader ends, a cancellation included.
        finally:
            self._closed.set()

    def _fail_pending(self, exc: Exception) -> None:
        """Fail every request still waiting for its reply with ``exc``."""
        for future in self._pending.values():
            if not future.done():
                future.set_exception(exc)
