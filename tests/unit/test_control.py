"""Control channel (in memory) and request and response correlation."""

from __future__ import annotations

import asyncio

import pytest

from common.control import ControlClient, MemoryChannel
from common.errors import ChannelClosed, CloudError, ProtocolError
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
