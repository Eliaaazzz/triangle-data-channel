"""Control channel (in memory) and request and response correlation."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import logging
import time

import pytest

from common.control import (
    ControlChannel,
    ControlClient,
    MemoryChannel,
    connect_websocket,
    websocket_connector,
)
from common.errors import ChannelClosed, CloudError, ConfigError, ProtocolError
from common.protocol import (
    ConnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    ListRobots,
    Message,
    RobotList,
    SessionActive,
    SessionClosed,
)
from tests.helpers import eventually

# The bound of a wait that the test expects to finish. A slow CI machine needs the margin.
WAIT = 5.0


async def test_messages_cross_the_pair_through_the_codec() -> None:
    client, server = MemoryChannel.pair()
    await client.send(Heartbeat(seq=7))
    assert await server.receive() == Heartbeat(seq=7)
    await server.send(HeartbeatAck(seq=7))
    assert await client.receive() == HeartbeatAck(seq=7)
    assert client.remote == "memory:server"


async def test_closing_one_end_closes_both() -> None:
    client, server = MemoryChannel.pair()
    await client.send(Heartbeat(seq=1))
    await client.close()
    await client.close()  # idempotent
    assert client.closed
    assert server.closed
    with pytest.raises(ChannelClosed):
        await client.send(Heartbeat(seq=2))
    with pytest.raises(ChannelClosed):
        await server.send(Heartbeat(seq=2))
    with pytest.raises(ChannelClosed):
        await client.receive()


async def test_a_blocked_receiver_wakes_when_the_peer_closes() -> None:
    client, server = MemoryChannel.pair()
    waiting = asyncio.create_task(server.receive())
    await asyncio.sleep(0.01)
    await client.close()
    with pytest.raises(ChannelClosed):
        await waiting
    with pytest.raises(ChannelClosed):
        await server.receive()


async def test_messages_sent_before_the_close_are_still_delivered() -> None:
    client, server = MemoryChannel.pair()
    await client.send(Heartbeat(seq=1))
    server_task = asyncio.create_task(server.receive())
    assert await server_task == Heartbeat(seq=1)


async def test_malformed_frame_raises_and_the_channel_stays_usable() -> None:
    client, server = MemoryChannel.pair()
    await client.send_raw("{not json")
    await client.send(Heartbeat(seq=2))
    with pytest.raises(ProtocolError):
        await server.receive()
    assert await server.receive() == Heartbeat(seq=2)


class FakeCloud:
    """The server end of a channel, scripted by each test."""

    def __init__(self) -> None:
        self.client_channel, self.channel = MemoryChannel.pair()
        self.pushes: list[Message] = []
        self.client = ControlClient(self.client_channel, on_push=self._on_push)
        self.client.start()

    async def _on_push(self, message: Message) -> None:
        self.pushes.append(message)


async def test_reply_is_matched_to_its_request() -> None:
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent = await cloud.channel.receive()
    assert isinstance(sent, ListRobots)
    await cloud.channel.send(RobotList(req_id=sent.req_id, robots=[]))
    assert await request == RobotList(req_id=sent.req_id, robots=[])
    await cloud.client.close()


async def test_replies_may_arrive_out_of_order() -> None:
    cloud = FakeCloud()
    first = asyncio.create_task(
        cloud.client.request(lambda rid: ConnectRobot(req_id=rid, robot_id="a"), timeout=1.0)
    )
    second = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent_first = await cloud.channel.receive()
    sent_second = await cloud.channel.receive()
    assert sent_first.req_id != sent_second.req_id
    await cloud.channel.send(RobotList(req_id=sent_second.req_id))
    await cloud.channel.send(SessionActive(session_id="s", req_id=sent_first.req_id))
    assert isinstance(await second, RobotList)
    assert await first == SessionActive(session_id="s", req_id=sent_first.req_id)
    await cloud.client.close()


async def test_error_reply_raises_cloud_error_with_its_code() -> None:
    cloud = FakeCloud()
    request = asyncio.create_task(
        cloud.client.request(lambda rid: ConnectRobot(req_id=rid, robot_id="ghost"), timeout=1.0)
    )
    sent = await cloud.channel.receive()
    await cloud.channel.send(
        Error(code="ROBOT_NOT_FOUND", message="no robot named ghost", req_id=sent.req_id)
    )
    with pytest.raises(CloudError) as info:
        await request
    assert info.value.code == "ROBOT_NOT_FOUND"
    assert "ghost" in info.value.message
    await cloud.client.close()


async def test_every_message_reaches_the_push_handler_before_the_request_returns() -> None:
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent = await cloud.channel.receive()
    await cloud.channel.send(SessionClosed(session_id="s", reason="server_shutdown"))
    await cloud.channel.send(RobotList(req_id=sent.req_id))
    reply = await request
    assert cloud.pushes == [SessionClosed(session_id="s", reason="server_shutdown"), reply]
    await cloud.client.close()


async def test_request_times_out_and_a_late_reply_is_harmless() -> None:
    cloud = FakeCloud()
    with pytest.raises(asyncio.TimeoutError):
        await cloud.client.request(ListRobots, timeout=0.05)
    sent = await cloud.channel.receive()
    await cloud.channel.send(RobotList(req_id=sent.req_id))
    await eventually(lambda: len(cloud.pushes) == 1)
    assert cloud.client._pending == {}
    await cloud.client.close()


async def test_pending_requests_fail_when_the_channel_closes() -> None:
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=5.0))
    await cloud.channel.receive()
    await cloud.channel.close()
    with pytest.raises(ChannelClosed):
        await request
    await asyncio.wait_for(cloud.client.wait_closed(), 1.0)
    assert cloud.client.is_closed
    with pytest.raises(ChannelClosed):
        await cloud.client.request(ListRobots, timeout=1.0)
    await cloud.client.close()


async def test_closing_the_client_fails_pending_requests() -> None:
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=5.0))
    await cloud.channel.receive()
    await cloud.client.close()
    with pytest.raises(ChannelClosed):
        await request
    assert cloud.client.is_closed


async def test_a_failing_push_handler_does_not_stop_the_reader() -> None:
    client_channel, server = MemoryChannel.pair()
    seen: list[Message] = []

    async def on_push(message: Message) -> None:
        seen.append(message)
        if len(seen) == 1:
            raise RuntimeError("handler bug")

    client = ControlClient(client_channel, on_push=on_push)
    client.start()
    await server.send(HeartbeatAck(seq=1))
    await server.send(HeartbeatAck(seq=2))
    await eventually(lambda: len(seen) == 2)
    await client.close()


async def test_malformed_messages_from_the_server_are_skipped() -> None:
    cloud = FakeCloud()
    await cloud.channel.send_raw('{"type":"no_such_type"}')
    await cloud.channel.send(HeartbeatAck(seq=3))
    await eventually(lambda: cloud.pushes == [HeartbeatAck(seq=3)])
    await cloud.client.close()


async def test_send_passes_straight_through() -> None:
    cloud = FakeCloud()
    await cloud.client.send(Heartbeat(seq=9))
    assert await cloud.channel.receive() == Heartbeat(seq=9)
    await cloud.client.close()


async def test_memory_channel_delivers_what_was_sent_before_a_remote_close() -> None:
    client, server = MemoryChannel.pair()
    await server.send(Error(code="UNAUTHORIZED", message="no"))
    await server.close()
    assert client.closed
    assert isinstance(await client.receive(), Error)
    with pytest.raises(ChannelClosed):
        await client.receive()
    with pytest.raises(ChannelClosed):
        await client.receive()  # and it keeps reporting the closure
    with pytest.raises(ChannelClosed):
        await client.send(Heartbeat(seq=1))
    await client.close()  # closing after the peer did is harmless
    with pytest.raises(ChannelClosed):
        await server.receive()  # the side that closed reads nothing more


class BrokenCloseChannel(ControlChannel):
    """A channel whose ``close`` raises ``error``, or never returns if ``error`` is None.

    The channel it wraps stays open, so the reader of a client keeps waiting on it.
    """

    def __init__(self, inner: ControlChannel, error: Exception | None) -> None:
        self._inner = inner
        self._error = error
        self.closing = asyncio.Event()  # set once ``close`` was called

    async def send(self, message: Message) -> None:
        await self._inner.send(message)

    async def receive(self) -> Message:
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closing.set()
        if self._error is not None:
            raise self._error
        await asyncio.Event().wait()


class BrokenCloseCloud:
    """A started client with one request in flight, over a channel that cannot close."""

    def __init__(self, error: Exception | None) -> None:
        inner, self.server = MemoryChannel.pair()
        self.channel = BrokenCloseChannel(inner, error)
        self.client = ControlClient(self.channel)
        self.client.start()
        self.request = asyncio.create_task(self.client.request(ListRobots, timeout=2 * WAIT))

    async def on_the_wire(self) -> None:
        """Return once the request was sent, so the client holds it as pending."""
        await asyncio.wait_for(self.server.receive(), WAIT)

    async def left_undone_by_close(self) -> list[str]:
        """What a finished ``close`` still leaves behind. Empty when it released everything."""
        await asyncio.wait({self.request}, timeout=WAIT)
        left = []
        if [t for t in asyncio.all_tasks() if t.get_name() == "control-reader"]:
            left.append("the control-reader task is alive")
        if not self.client.is_closed:
            left.append("the closed flag is not set")
        if not self.request.done():
            left.append("a pending request is not failed")
            self.request.cancel()
        elif not isinstance(self.request.exception(), ChannelClosed):
            left.append(f"a pending request ended with {self.request.exception()!r}")
        return left


async def test_an_error_of_the_channel_close_is_logged_and_does_not_leave_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cloud = BrokenCloseCloud(OSError("socket close failed"))
    await cloud.on_the_wire()
    with caplog.at_level(logging.DEBUG, logger="mesh.control"):
        await asyncio.wait_for(cloud.client.close(), WAIT)
    assert "socket close failed" in caplog.text


@pytest.mark.parametrize(
    ("error", "outcome"),
    [(OSError("socket close failed"), None), (None, asyncio.CancelledError)],
    ids=["the channel close raises", "the close is cancelled"],
)
async def test_close_releases_the_reader_and_the_requests_on_every_path(
    error: Exception | None, outcome: type[BaseException] | None
) -> None:
    cloud = BrokenCloseCloud(error)
    await cloud.on_the_wire()
    closing = asyncio.create_task(cloud.client.close())
    if error is None:
        await asyncio.wait_for(cloud.channel.closing.wait(), WAIT)
        closing.cancel()  # the caller gives up while the channel is still closing
    (result,) = await asyncio.wait_for(asyncio.gather(closing, return_exceptions=True), WAIT)
    assert await cloud.left_undone_by_close() == []
    if outcome is None:
        assert result is None
    else:
        assert isinstance(result, outcome)  # the cancellation reaches the caller after the release


def test_a_ca_bundle_for_a_ws_url_is_a_configuration_error() -> None:
    # Nothing on a ws:// connection is verified, so the bundle would give a false assurance.
    with pytest.raises(ConfigError, match="wss://"):
        websocket_connector("ws://127.0.0.1:8765", tls_ca="ca.pem")
    assert callable(websocket_connector("ws://127.0.0.1:8765"))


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
