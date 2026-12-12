"""The WebSocket control channel against a real local server, with and without TLS."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import socket
import ssl
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
import trustme
import websockets

from common.control import WebSocketChannel, connect_websocket
from common.errors import ChannelClosed, ControlConnectError, ProtocolError
from common.protocol import MAX_MESSAGE_BYTES, Heartbeat, HeartbeatAck, SessionFailed

Handler = Callable[[WebSocketChannel], Awaitable[None]]


@asynccontextmanager
async def serve(handler: Handler, ssl_context: ssl.SSLContext | None = None) -> AsyncIterator[str]:
    """Run ``handler`` for every connection. Yield the server URL."""

    async def on_connection(connection: websockets.ServerConnection) -> None:
        """Wrap the server side connection in a ``WebSocketChannel`` and hand it to ``handler``."""
        await handler(WebSocketChannel(connection))

    # Listen on a free loopback port, with the cloud service's limit on message size.
    server = await websockets.serve(
        on_connection, "127.0.0.1", 0, ssl=ssl_context, max_size=MAX_MESSAGE_BYTES
    )
    # The URL names the port the system picked, and ``wss`` when TLS is on.
    port = server.sockets[0].getsockname()[1]
    scheme = "wss" if ssl_context else "ws"
    # Hand the URL to the test, and close the server when the test is done.
    try:
        yield f"{scheme}://127.0.0.1:{port}"
    finally:
        server.close()
        await server.wait_closed()


async def acknowledge(channel: WebSocketChannel) -> None:
    """Answer every heartbeat until the client goes away."""
    try:
        while True:
            message = await channel.receive()
            if isinstance(message, Heartbeat):
                await channel.send(HeartbeatAck(seq=message.seq))
    except ChannelClosed:
        pass


async def test_round_trip_over_a_real_websocket() -> None:
    """A heartbeat over a real WebSocket gets its ack.

    The channel's ``remote`` is the server's address.
    """
    async with serve(acknowledge) as url:
        channel = await connect_websocket(url)
        try:
            await channel.send(Heartbeat(seq=5))
            assert await channel.receive() == HeartbeatAck(seq=5)
            assert channel.remote.startswith("127.0.0.1:")
        finally:
            await channel.close()


async def test_server_side_close_surfaces_as_channel_closed() -> None:
    """When the server hangs up, the client's receive and send raise ``ChannelClosed``."""

    async def hang_up(channel: WebSocketChannel) -> None:
        """Read one message, then close with code 1008, a policy violation."""
        await channel.receive()
        await channel.close(1008, "policy")

    async with serve(hang_up) as url:
        channel = await connect_websocket(url)
        await channel.send(Heartbeat(seq=1))
        with pytest.raises(ChannelClosed):
            await channel.receive()
        with pytest.raises(ChannelClosed):
            await channel.send(Heartbeat(seq=2))
        await channel.close()


async def test_malformed_frame_raises_protocol_error_and_the_channel_survives() -> None:
    """A frame that is no valid message raises ``ProtocolError``, and the next one arrives."""

    async def send_garbage(channel: WebSocketChannel) -> None:
        """Send a frame of broken JSON and then a valid ack, and answer heartbeats from then on."""
        await channel._connection.send("{broken")
        await channel.send(HeartbeatAck(seq=1))
        await acknowledge(channel)

    async with serve(send_garbage) as url:
        channel = await connect_websocket(url)
        try:
            with pytest.raises(ProtocolError):
                await channel.receive()
            assert await channel.receive() == HeartbeatAck(seq=1)
        finally:
            await channel.close()


async def test_oversized_frame_closes_the_connection() -> None:
    """A message over the size limit closes the connection before the server's handler sees it.

    The client then sees ``ChannelClosed``.
    """
    # The server's handler records every message, and then the close.
    received: list[object] = []

    async def record(channel: WebSocketChannel) -> None:
        """Record each message until the connection closes, then record ``closed``."""
        try:
            while True:
                received.append(await channel.receive())
        except ChannelClosed:
            received.append("closed")

    async with serve(record) as url:
        channel = await connect_websocket(url)
        try:
            # Send a message whose reason field alone exceeds the limit. The server closes the
            # connection.
            await channel.send(SessionFailed(session_id="s", reason="x" * (MAX_MESSAGE_BYTES + 1)))
            with pytest.raises(ChannelClosed):
                await channel.receive()
        finally:
            await channel.close()
        # Give the server's handler up to a second to see the close.
        for _ in range(100):
            if received:
                break
            await asyncio.sleep(0.01)
    # The handler saw the close and never the message.
    assert received == ["closed"]


async def test_unreachable_server_raises_control_connect_error() -> None:
    """Dialing a port where nothing listens raises ``ControlConnectError``.

    The message says the server cannot be reached.
    """
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    with pytest.raises(ControlConnectError, match="cannot reach"):
        await connect_websocket(f"ws://127.0.0.1:{port}", open_timeout=2.0)


async def test_a_proxy_from_the_environment_serves_other_hosts_and_never_loopback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With ``HTTP_PROXY`` set, a loopback URL is dialed directly.

    Another host goes through the proxy.
    """
    # The request line of every client that reaches the proxy lands here.
    requests: list[bytes] = []

    async def refusing_proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Notes the request line of every client and refuses the request."""
        try:
            requests.append(await reader.readline())
            writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
        except ConnectionError:
            pass
        finally:
            writer.close()

    # Start the proxy on a free loopback port.
    proxy = await asyncio.start_server(refusing_proxy, "127.0.0.1", 0)
    # Only HTTP_PROXY is set, and NO_PROXY is not: the setup that broke every session.
    for scheme in ("http", "https", "ws", "wss", "socks", "all", "no"):
        for name in (f"{scheme}_proxy", f"{scheme.upper()}_PROXY"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTP_PROXY", f"http://127.0.0.1:{proxy.sockets[0].getsockname()[1]}")
    try:
        # A proxy on another host cannot reach this machine's loopback address. The demo and
        # every Player dial a loopback URL, so routing them through the proxy breaks them.
        async with serve(acknowledge) as url:
            channel = await connect_websocket(url)
            try:
                await channel.send(Heartbeat(seq=1))
                assert await channel.receive() == HeartbeatAck(seq=1)
            finally:
                await channel.close()
        assert requests == []
        # Another host keeps the library's default, which honours the environment.
        with pytest.raises(ControlConnectError):
            await connect_websocket("ws://cloud.example:8765", open_timeout=2.0)
        assert [line.split(b" ")[:2] for line in requests] == [[b"CONNECT", b"cloud.example:8765"]]
    finally:
        proxy.close()
        await proxy.wait_closed()


async def test_a_server_that_is_not_a_websocket_raises_control_connect_error() -> None:
    """A server that is no WebSocket server makes the connect raise ``ControlConnectError``.

    It answers the opening request with a plain HTTP 400.
    """

    async def not_websocket(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Read the request, answer 400 Bad Request and hang up."""
        await reader.read(100)
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()

    # Start a plain TCP server that answers like a web server without WebSocket support.
    server = await asyncio.start_server(not_websocket, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    # The connect fails with ``ControlConnectError``. The server stops in any case.
    try:
        with pytest.raises(ControlConnectError):
            await connect_websocket(f"ws://127.0.0.1:{port}", open_timeout=2.0)
    finally:
        server.close()
        await server.wait_closed()


# What closing one control connection may take at most. The library's default is 10 s.
CLOSE_BUDGET = 3.0
_WEBSOCKET_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


async def test_closing_a_websocket_whose_peer_stopped_reading_takes_a_bounded_time() -> None:
    """Closing a channel whose peer never answers the close returns within ``CLOSE_BUDGET``."""
    # The peer stays silent until the test releases it.
    release = asyncio.Event()

    async def frozen_peer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Answers the opening handshake, then never reads and never answers again."""
        # Read the opening request and find its ``Sec-WebSocket-Key``.
        request = await reader.readuntil(b"\r\n\r\n")
        key = next(
            line.split(b":", 1)[1].strip()
            for line in request.split(b"\r\n")
            if line.lower().startswith(b"sec-websocket-key")
        )
        # Accept the upgrade with the value that RFC 6455 derives from the key.
        accept = base64.b64encode(hashlib.sha1(key + _WEBSOCKET_GUID).digest())
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
            b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n"
        )
        await writer.drain()
        # Then neither read nor answer until the test releases the peer.
        await release.wait()
        writer.close()

    # Start the silent peer on a free loopback port.
    server = await asyncio.start_server(frozen_peer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        # Open a channel to it and time the close.
        channel = await connect_websocket(f"ws://127.0.0.1:{port}")
        started = time.monotonic()
        await channel.close()
        # A shutting down robot spends this before its motors are confirmed stopped, and a
        # service manager gives the whole process about 10 s.
        assert time.monotonic() - started < CLOSE_BUDGET
    # Release the peer and stop its server, whatever happened.
    finally:
        release.set()
        server.close()
        await server.wait_closed()


@pytest.fixture(scope="module")
def authority() -> trustme.CA:
    """A test certificate authority, shared by the tests of this module."""
    return trustme.CA()


@pytest.fixture
def server_tls(authority: trustme.CA) -> ssl.SSLContext:
    """A server TLS context with a certificate for 127.0.0.1 that ``authority`` issued."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    authority.issue_cert("127.0.0.1").configure_cert(context)
    return context


@pytest.fixture
def ca_file(authority: trustme.CA, tmp_path: Path) -> str:
    """The path of a file that holds the certificate of ``authority``, for a client to trust."""
    path = tmp_path / "ca.pem"
    authority.cert_pem.write_to_path(str(path))
    return str(path)


async def test_tls_round_trip_with_a_trusted_ca(server_tls: ssl.SSLContext, ca_file: str) -> None:
    """Over TLS, with the server's CA given, a heartbeat goes through and its ack comes back."""
    async with serve(acknowledge, server_tls) as url:
        assert url.startswith("wss://")
        channel = await connect_websocket(url, tls_ca=ca_file)
        try:
            await channel.send(Heartbeat(seq=1))
            assert await channel.receive() == HeartbeatAck(seq=1)
        finally:
            await channel.close()


async def test_tls_server_with_an_unknown_ca_is_refused(server_tls: ssl.SSLContext) -> None:
    """Without the server's CA, certificate verification fails with ``ControlConnectError``."""
    async with serve(acknowledge, server_tls) as url:
        with pytest.raises(ControlConnectError, match="CERTIFICATE_VERIFY_FAILED"):
            await connect_websocket(url)
