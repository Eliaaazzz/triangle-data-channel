"""Replies that would pass the 64 KiB limit of a control message.

A client closes its connection when a frame passes the limit (WebSocket close code 1009), so
the cloud service never sends one. The tests read the raw end of the user's channel, where a
frame over the limit raises ``ProtocolError``.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator

import pytest

from cloud_service.server import SizeLimitedChannel
from common.control import MemoryChannel
from common.errors import ErrorCode
from common.protocol import (
    MAX_MESSAGE_BYTES,
    Error,
    Hello,
    ListRobots,
    RobotInfo,
    RobotList,
    Welcome,
)
from tests.system import USER_KEY, InProcessCloud, fast_cloud_config

# The clock stands still: no robot expires, and every row has the same length whenever it is
# measured.
STILL = 1000.0
ROBOTS = 600


def long_id(number: int) -> str:
    """A robot id of 64 characters, the longest that is valid."""
    return f"robot-{number:03d}-".ljust(64, "x")


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    config = fast_cloud_config(heartbeat_timeout=30.0, offline_retention=30.0)
    async with InProcessCloud(config, clock=lambda: STILL) as cloud:
        yield cloud


async def user_channel(cloud: InProcessCloud) -> MemoryChannel:
    """The raw end of a user's control connection, after the introduction."""
    channel = await cloud.connect()
    assert isinstance(channel, MemoryChannel)
    await channel.send(Hello(user_id="alice", public_key=USER_KEY))
    assert isinstance(await channel.receive(), Welcome)
    return channel


async def test_a_robot_list_too_long_for_one_message_shows_online_robots_first(
    cloud: InProcessCloud,
) -> None:
    registry = cloud.server.registry
    for number in range(ROBOTS):
        handle = object()
        registry.register(long_id(number), "instance", "key", handle)
        if number % 2:  # every second robot went offline a moment ago
            registry.disconnect(long_id(number), handle)
    channel = await user_channel(cloud)
    await channel.send(ListRobots(req_id="list"))
    reply = await channel.receive()
    assert isinstance(reply, RobotList)
    assert len(reply.encode()) <= MAX_MESSAGE_BYTES
    everything = registry.list()  # online first, then by id
    shown = len(reply.robots)
    assert reply.robots == everything[:shown]
    assert sum(row.status == "online" for row in reply.robots) == ROBOTS // 2
    assert reply.omitted == ROBOTS - shown > 0
    one_more = RobotList(req_id="list", robots=everything[: shown + 1], omitted=reply.omitted - 1)
    assert len(one_more.encode()) > MAX_MESSAGE_BYTES  # every row that fits is in the reply
    await channel.close()


async def test_a_robot_list_can_fill_the_limit_to_the_last_byte(cloud: InProcessCloud) -> None:
    registry = cloud.server.registry
    for number in range(400):
        registry.register(long_id(number), "instance", "key", object())
    # With this req_id, 391 rows and "omitted":9 take exactly the limit. Sized for the 400 rows
    # that could be left out, the reply would have room for 390 rows only.
    exact = RobotList(req_id="", robots=registry.list()[:391], omitted=9)
    req_id = "r" * (MAX_MESSAGE_BYTES - len(exact.encode()))
    channel = await user_channel(cloud)
    await channel.send(ListRobots(req_id=req_id))
    reply = await channel.receive()
    assert isinstance(reply, RobotList)
    assert (len(reply.robots), reply.omitted) == (391, 9)
    assert len(reply.encode()) == MAX_MESSAGE_BYTES
    await channel.close()


async def test_a_message_too_large_to_send_goes_out_as_an_error_that_keeps_its_req_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    peer, cloud_end = MemoryChannel.pair("user", "cloud")
    rows = [RobotInfo(long_id(number), "online", False, None, 0.0) for number in range(ROBOTS)]
    await SizeLimitedChannel(cloud_end).send(RobotList(req_id="list", robots=rows))
    error = await peer.receive()
    assert isinstance(error, Error)
    assert (error.code, error.req_id) == (ErrorCode.INTERNAL_ERROR.value, "list")
    [record] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert "robot_list" in record.getMessage()


async def test_a_reply_that_cannot_fit_goes_out_as_a_short_error_and_the_connection_lives(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    channel = await user_channel(cloud)
    # Sent as UTF-8, a character of this id takes 3 bytes. Echoed by the JSON encoder, 6.
    req_id = "中" * 20_000
    await channel.send_raw('{"type":"list_robots","req_id":"' + req_id + '"}')
    error = await channel.receive()
    assert isinstance(error, Error)
    assert (error.code, error.req_id) == (ErrorCode.INTERNAL_ERROR.value, None)
    assert "robot_list" in error.message
    assert f"robot_list of {len(RobotList(req_id=req_id).encode())} bytes" in caplog.text
    await channel.send(ListRobots(req_id="again"))
    assert isinstance(await channel.receive(), RobotList)
    await channel.close()
