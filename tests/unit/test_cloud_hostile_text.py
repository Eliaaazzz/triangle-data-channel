"""Text that a peer chooses must not reach the log or the reply of the server as it came."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import pytest

from common.errors import CloseReason, ErrorCode
from common.protocol import (
    ConnectRobot,
    DisconnectRobot,
    Error,
    Register,
    SessionFailed,
    SessionOffer,
    SessionReady,
)
from common.text import MAX_REMOTE_TEXT
from tests.helpers import ROBOT_ID
from tests.system import (
    PLAYER_ENDPOINT,
    InProcessCloud,
    ScriptedPeer,
    closed_with,
    failed_with,
    fast_cloud_config,
    scripted_player,
    scripted_robot,
    scripted_user,
)

# An object key with a forged log line, a terminal escape and a great length.
HOSTILE_KEY = "evil\n00:00:00 INFO [cloud] robot x registered\x1b[2J" + "k" * 5000
HOSTILE_MESSAGE = json.dumps(
    {"type": "session_peers", "session_id": "s", "peers": {HOSTILE_KEY: {"public_key": 1}}}
)
MAX_LINE_CHARS = 250  # the key is cut to a few dozen characters, the rest is the server's text
# A character that is not printable. Every log and every reply writes it as the ten characters
# \U000e0001, the longest escape there is.
LONGEST_ESCAPE = "\U000e0001"


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    """A cloud service running in this process, with a heartbeat timeout longer than any test."""
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=30.0)) as cloud:
        yield cloud


def assert_one_short_line(text: str) -> None:
    """Check that text in a log line or a reply is one printable line of at most ``MAX_LINE_CHARS``
    characters that still contains the start of the hostile key.
    """
    assert text.isprintable()  # no line break, no escape character
    assert len(text) <= MAX_LINE_CHARS
    assert "evil" in text  # the reader still sees what went wrong


async def test_an_object_key_in_an_introduction_is_escaped_in_the_log_and_the_reply(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A hostile object key in the first message of a peer is escaped and cut short in the log line
    and in the error reply.
    """
    peer = await cloud.scripted()
    await peer.channel.send_raw(HOSTILE_MESSAGE)
    error = await peer.expect(Error)
    assert error.code == ErrorCode.BAD_REQUEST.value
    assert_one_short_line(error.message)
    [line] = [r.getMessage() for r in caplog.records if "rejected" in r.getMessage()]
    assert_one_short_line(line)


async def test_an_object_key_in_a_message_is_escaped_in_the_reply(cloud: InProcessCloud) -> None:
    """A hostile object key in a message sent after the introduction is escaped and cut short in the
    error reply.
    """
    user = await scripted_user(cloud)
    await user.channel.send_raw(HOSTILE_MESSAGE)
    error = await user.expect(Error)
    assert error.code == ErrorCode.BAD_REQUEST.value
    assert_one_short_line(error.message)


async def test_an_invalid_robot_id_is_cut_short_in_the_log_and_the_reply(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """An invalid robot id is cut short in the log line and in the error reply."""
    peer = await cloud.scripted()
    await peer.send(Register(robot_id=HOSTILE_KEY, instance_id="i-1", public_key="k"))
    error = await peer.expect(Error)
    assert error.code == ErrorCode.BAD_REQUEST.value
    assert_one_short_line(error.message)
    [line] = [r.getMessage() for r in caplog.records if "rejected" in r.getMessage()]
    assert_one_short_line(line)


async def test_a_version_of_thousands_of_digits_is_cut_short_in_the_log_and_the_reply(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A protocol version of thousands of digits is cut short in the log line and in the reply,
    which says the version is unsupported.
    """
    peer = await cloud.scripted()
    digits = "9" * 4000  # within the parser's limit of 4300 digits for an integer
    await peer.channel.send_raw(
        '{"type":"hello","user_id":"alice","public_key":"k","v":' + digits + "}"
    )
    error = await peer.expect(Error)
    assert error.code == ErrorCode.UNSUPPORTED_VERSION.value
    [line] = [r.getMessage() for r in caplog.records if "rejected" in r.getMessage()]
    for text in (error.message, line):
        assert text.isprintable()
        assert len(text) <= MAX_LINE_CHARS


async def test_the_session_id_of_a_refused_disconnect_is_cut_short(cloud: InProcessCloud) -> None:
    """The session id of a refused disconnect request is cut short in the error reply."""
    user = await scripted_user(cloud)
    await user.send(DisconnectRobot(req_id="bye", session_id=HOSTILE_KEY))
    error = await user.expect(Error)
    assert error.code == ErrorCode.SESSION_NOT_FOUND.value
    assert_one_short_line(error.message)


async def robot_turn(
    cloud: InProcessCloud, *, remote: bool = False
) -> tuple[ScriptedPeer, ScriptedPeer, str]:
    """A session in setup that waits for the robot's endpoint. Return robot, user, session id."""
    cloud.launcher.silent = True  # the test plays the Player
    robot, user = await scripted_robot(cloud, remote=remote), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await user.expect(SessionOffer)
    return robot, user, spec.session_id


async def relayed_failure(user: ScriptedPeer) -> list[str]:
    """What the user is told about the failed setup: the closure's detail and the error."""
    notice = await closed_with(user, CloseReason.SETUP_FAILED)
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    return [notice.detail, error.message]


@pytest.mark.parametrize(
    ("endpoint", "remote"),
    [
        (LONGEST_ESCAPE * 300, False),  # the longest endpoint the cloud service reads
        ("tcp://" + "a" * 243 + ".localhost:5000", True),  # a loopback name of 253 characters
    ],
    ids=["invalid", "loopback from another machine"],
)
async def test_a_relayed_endpoint_failure_has_at_most_300_characters_after_escaping(
    cloud: InProcessCloud, endpoint: str, remote: bool
) -> None:
    """When a robot reports an unusable endpoint (an invalid one, or a loopback name from a robot on
    another machine), the failure that the user receives is printable and has at most
    ``MAX_REMOTE_TEXT`` characters after escaping.
    """
    robot, user, session_id = await robot_turn(cloud, remote=remote)
    await robot.send(SessionReady(session_id=session_id, endpoint=endpoint))
    for text in await relayed_failure(user):
        assert text.isprintable()
        assert len(text) <= MAX_REMOTE_TEXT


async def test_a_relayed_failure_reason_has_at_most_300_characters_after_escaping(
    cloud: InProcessCloud,
) -> None:
    """The reason a robot gives for a failed setup reaches the user after a fixed prefix, printable
    and cut to ``MAX_REMOTE_TEXT`` characters after escaping.
    """
    robot, user, session_id = await robot_turn(cloud)
    await robot.send(SessionFailed(session_id=session_id, reason=LONGEST_ESCAPE * 1000))
    prefix = "the robot could not join the mesh: "
    for text in await relayed_failure(user):
        assert text.startswith(prefix)
        assert text.isprintable()
        assert len(text.removeprefix(prefix)) <= MAX_REMOTE_TEXT
