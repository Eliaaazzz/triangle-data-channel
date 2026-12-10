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
        await handler(WebSocketChannel(connection))

    server = await websockets.serve(
        on_connection, "127.0.0.1", 0, ssl=ssl_context, max_size=MAX_MESSAGE_BYTES
    )
    port = server.sockets[0].getsockname()[1]
    scheme = "wss" if ssl_context else "ws"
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
    async with serve(acknowledge) as url:
        channel = await connect_websocket(url)
        try:
            await channel.send(Heartbeat(seq=5))
            assert await channel.receive() == HeartbeatAck(seq=5)
            assert channel.remote.startswith("127.0.0.1:")
        finally:
            await channel.close()


async def test_server_side_close_surfaces_as_channel_closed() -> None:
    async def hang_up(channel: WebSocketChannel) -> None:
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
    async def send_garbage(channel: WebSocketChannel) -> None:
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
    received: list[object] = []

    async def record(channel: WebSocketChannel) -> None:
        try:
            while True:
                received.append(await channel.receive())
        except ChannelClosed:
            received.append("closed")

    async with serve(record) as url:
        channel = await connect_websocket(url)
        try:
            await channel.send(SessionFailed(session_id="s", reason="x" * (MAX_MESSAGE_BYTES + 1)))
            with pytest.raises(ChannelClosed):
                await channel.receive()
        finally:
            await channel.close()
        for _ in range(100):
            if received:
                break
            await asyncio.sleep(0.01)
    assert received == ["closed"]


async def test_unreachable_server_raises_control_connect_error() -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    with pytest.raises(ControlConnectError, match="cannot reach"):
        await connect_websocket(f"ws://127.0.0.1:{port}", open_timeout=2.0)


async def test_a_proxy_from_the_environment_serves_other_hosts_and_never_loopback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
    async def not_websocket(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(100)
        writer.write(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(not_websocket, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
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
    release = asyncio.Event()

    async def frozen_peer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Answers the opening handshake, then never reads and never answers again."""
        request = await reader.readuntil(b"\r\n\r\n")
        key = next(
            line.split(b":", 1)[1].strip()
            for line in request.split(b"\r\n")
            if line.lower().startswith(b"sec-websocket-key")
        )
        accept = base64.b64encode(hashlib.sha1(key + _WEBSOCKET_GUID).digest())
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
            b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n"
        )
        await writer.drain()
        await release.wait()
        writer.close()

    server = await asyncio.start_server(frozen_peer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        channel = await connect_websocket(f"ws://127.0.0.1:{port}")
        started = time.monotonic()
        await channel.close()
        # A shutting down robot spends this before its motors are confirmed stopped, and a
        # service manager gives the whole process about 10 s.
        assert time.monotonic() - started < CLOSE_BUDGET
    finally:
        release.set()
        server.close()
        await server.wait_closed()


@pytest.fixture(scope="module")
def authority() -> trustme.CA:
    return trustme.CA()


@pytest.fixture
def server_tls(authority: trustme.CA) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    authority.issue_cert("127.0.0.1").configure_cert(context)
    return context


@pytest.fixture
def ca_file(authority: trustme.CA, tmp_path: Path) -> str:
    path = tmp_path / "ca.pem"
    authority.cert_pem.write_to_path(str(path))
    return str(path)


async def test_tls_round_trip_with_a_trusted_ca(server_tls: ssl.SSLContext, ca_file: str) -> None:
    async with serve(acknowledge, server_tls) as url:
        assert url.startswith("wss://")
        channel = await connect_websocket(url, tls_ca=ca_file)
        try:
            await channel.send(Heartbeat(seq=1))
            assert await channel.receive() == HeartbeatAck(seq=1)
        finally:
            await channel.close()


async def test_tls_server_with_an_unknown_ca_is_refused(server_tls: ssl.SSLContext) -> None:
    async with serve(acknowledge, server_tls) as url:
        with pytest.raises(ControlConnectError, match="CERTIFICATE_VERIFY_FAILED"):
            await connect_websocket(url)
