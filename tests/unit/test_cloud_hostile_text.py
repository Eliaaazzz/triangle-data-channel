"""Text that a peer chooses must not reach the log or the reply of the server as it came."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import pytest

from common.errors import ErrorCode
from common.protocol import Error
from tests.system import InProcessCloud, fast_cloud_config, scripted_user

# An object key with a forged log line, a terminal escape and a great length.
HOSTILE_KEY = "evil\n00:00:00 INFO [cloud] robot x registered\x1b[2J" + "k" * 5000
HOSTILE_MESSAGE = json.dumps(
    {"type": "session_peers", "session_id": "s", "peers": {HOSTILE_KEY: {"public_key": 1}}}
)
MAX_LINE_CHARS = 250  # the key is cut to a few dozen characters, the rest is the server's text


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=30.0)) as cloud:
        yield cloud


def assert_one_short_line(text: str) -> None:
    assert text.isprintable()  # no line break, no escape character
    assert len(text) <= MAX_LINE_CHARS
    assert "evil" in text  # the reader still sees what went wrong


async def test_an_object_key_in_an_introduction_is_escaped_in_the_log_and_the_reply(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    peer = await cloud.scripted()
    await peer.channel.send_raw(HOSTILE_MESSAGE)
    error = await peer.expect(Error)
    assert error.code == ErrorCode.BAD_REQUEST.value
    assert_one_short_line(error.message)
    [line] = [r.getMessage() for r in caplog.records if "rejected" in r.getMessage()]
    assert_one_short_line(line)


async def test_an_object_key_in_a_message_is_escaped_in_the_reply(cloud: InProcessCloud) -> None:
    user = await scripted_user(cloud)
    await user.channel.send_raw(HOSTILE_MESSAGE)
    error = await user.expect(Error)
    assert error.code == ErrorCode.BAD_REQUEST.value
    assert_one_short_line(error.message)
