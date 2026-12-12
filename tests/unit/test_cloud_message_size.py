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
    MAX_REQ_ID_CHARS,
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
    """A cloud service in the test process with a clock that stands still, so no robot expires and
    every row of a robot list keeps its length.
    """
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
    """A robot list too long for one message is cut.

    It shows the online robots first, holds every row that fits and says how many robots it left
    out.
    """
    registry = cloud.server.registry
    # Register 600 robots with the longest valid ids. Every second one disconnects, so half of them
    # are offline.
    for number in range(ROBOTS):
        handle = object()
        registry.register(long_id(number), "instance", "key", handle)
        if number % 2:  # every second robot went offline a moment ago
            registry.disconnect(long_id(number), handle)
    # Ask for the list as a user.
    channel = await user_channel(cloud)
    await channel.send(ListRobots(req_id="list"))
    reply = await channel.receive()
    assert isinstance(reply, RobotList)
    # The reply fits the limit, shows the first rows of the full list and counts the rows it left
    # out.
    assert len(reply.encode()) <= MAX_MESSAGE_BYTES
    everything = registry.list()  # online first, then by id
    shown = len(reply.robots)
    assert reply.robots == everything[:shown]
    assert sum(row.status == "online" for row in reply.robots) == ROBOTS // 2
    assert reply.omitted == ROBOTS - shown > 0
    # Build the reply with one more row and show that it would pass the limit.
    one_more = RobotList(req_id="list", robots=everything[: shown + 1], omitted=reply.omitted - 1)
    assert len(one_more.encode()) > MAX_MESSAGE_BYTES  # every row that fits is in the reply
    await channel.close()


async def test_a_robot_list_can_fill_the_limit_to_the_last_byte(cloud: InProcessCloud) -> None:
    """A robot list is packed to the exact limit.

    Of 455 robots, 446 rows fit next to the count 9 of omitted rows, because the room kept for that
    count is sized for the real number of omitted rows.
    """
    registry = cloud.server.registry
    # With the first 86 ids one character short, 446 rows and "omitted":9 take exactly the
    # limit. Sized for the 455 rows that could be left out, the reply would have room for 445.
    for number in range(455):
        robot_id = long_id(number)[: 63 if number < 86 else 64]
        registry.register(robot_id, "instance", "key", object())
    channel = await user_channel(cloud)
    await channel.send(ListRobots(req_id="list"))
    reply = await channel.receive()
    assert isinstance(reply, RobotList)
    assert (len(reply.robots), reply.omitted) == (446, 9)
    assert len(reply.encode()) == MAX_MESSAGE_BYTES
    await channel.close()


async def test_a_message_too_large_to_send_goes_out_as_an_error_that_keeps_its_req_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A message that is too large to send goes out as an internal error that keeps the request id,
    and the failure is logged.
    """
    peer, cloud_end = MemoryChannel.pair("user", "cloud")
    rows = [RobotInfo(long_id(number), "online", False, None, 0.0) for number in range(ROBOTS)]
    await SizeLimitedChannel(cloud_end).send(RobotList(req_id="list", robots=rows))
    error = await peer.receive()
    assert isinstance(error, Error)
    assert (error.code, error.req_id) == (ErrorCode.INTERNAL_ERROR.value, "list")
    [record] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert "robot_list" in record.getMessage()


async def test_a_request_whose_reply_could_not_echo_its_req_id_is_refused_before_it_acts(
    cloud: InProcessCloud,
) -> None:
    """A request with a ``req_id`` too long to echo is refused before it acts, so no session starts
    for a reply that could never be sent.
    """
    channel = await user_channel(cloud)
    # Taken as a request, this one would set a session up before its reply turned out too long.
    req_id = "中" * (MAX_REQ_ID_CHARS + 1)
    # Send a connect request whose request id is one character over the limit.
    await channel.send_raw(
        '{"type":"connect_robot","req_id":"' + req_id + '","robot_id":"no-such-robot"}'
    )
    # The cloud service refuses it with a bad request error. The message mentions ``req_id``, and
    # the error carries no request id of its own.
    error = await channel.receive()
    assert isinstance(error, Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, None)
    assert "req_id" in error.message
    # A request id of exactly the limit length works on the same connection.
    await channel.send(ListRobots(req_id="中" * MAX_REQ_ID_CHARS))
    assert isinstance(await channel.receive(), RobotList)
    await channel.close()
