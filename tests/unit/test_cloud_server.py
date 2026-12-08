"""Cloud service front door: introductions, authentication, registry requests, bad input."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from cloud_service.server import MAX_CONSECUTIVE_BAD_MESSAGES
from common.auth import derive_token
from common.errors import ErrorCode
from common.protocol import (
    PROTOCOL_VERSION,
    ConnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    Hello,
    ListRobots,
    PlayerHello,
    Register,
    Registered,
    RobotList,
    Welcome,
)
from common.topics import Role
from tests.helpers import ROBOT_ID, eventually
from tests.system import (
    ROBOT_KEY,
    USER_KEY,
    InProcessCloud,
    ScriptedPeer,
    fast_cloud_config,
    scripted_robot,
    scripted_user,
)

SECRET = "unit-test-secret-0123456789abcdef"
# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        yield cloud


@pytest.fixture
async def secured() -> AsyncIterator[InProcessCloud]:
    config = fast_cloud_config(dev=False, auth_secret=SECRET, **PATIENT)
    async with InProcessCloud(config) as cloud:
        yield cloud


async def refused(peer: ScriptedPeer, code: ErrorCode) -> Error:
    """The peer gets one error with ``code`` and is then disconnected."""
    error = await peer.expect(Error)
    assert error.code == code.value, error
    await asyncio.wait_for(peer.closed.wait(), 2.0)
    return error


async def listed(user: ScriptedPeer) -> list[tuple[str, str, bool]]:
    await user.send(ListRobots(req_id="list"))
    reply = await user.expect(RobotList)
    return [(robot.robot_id, robot.status, robot.busy) for robot in reply.robots]


# ----------------------------------------------------------------------------- registration


async def test_registration_is_acknowledged_with_the_heartbeat_contract(
    cloud: InProcessCloud,
) -> None:
    peer = await cloud.scripted()
    await peer.send(Register(robot_id=ROBOT_ID, instance_id="i-1", public_key=ROBOT_KEY))
    reply = await peer.expect(Registered)
    assert reply.robot_id == ROBOT_ID
    assert reply.heartbeat_interval == cloud.config.heartbeat_interval
    assert reply.heartbeat_timeout == cloud.config.heartbeat_timeout


async def test_heartbeats_are_acknowledged_by_sequence_number(cloud: InProcessCloud) -> None:
    robot = await scripted_robot(cloud)
    for seq in (1, 2, 7):
        await robot.send(Heartbeat(seq=seq))
        assert (await robot.expect(HeartbeatAck)).seq == seq


async def test_a_second_robot_with_a_live_id_is_refused(cloud: InProcessCloud) -> None:
    first = await scripted_robot(cloud, instance="process-a")
    intruder = await cloud.scripted()
    await intruder.send(Register(robot_id=ROBOT_ID, instance_id="process-b", public_key="other"))
    error = await refused(intruder, ErrorCode.DUPLICATE_ROBOT_ID)
    assert ROBOT_ID in error.message
    # The first robot keeps working.
    await first.send(Heartbeat(seq=1))
    await first.expect(HeartbeatAck)
    record = cloud.server.registry.get(ROBOT_ID)
    assert record is not None
    assert record.public_key == ROBOT_KEY


async def test_a_reconnecting_robot_replaces_its_stale_connection(cloud: InProcessCloud) -> None:
    stale = await scripted_robot(cloud, instance="process-a")
    fresh = await scripted_robot(cloud, instance="process-a")
    await asyncio.wait_for(stale.closed.wait(), 2.0)
    await fresh.send(Heartbeat(seq=1))
    await fresh.expect(HeartbeatAck)
    user = await scripted_user(cloud)
    assert await listed(user) == [(ROBOT_ID, "online", False)]


async def test_a_closed_robot_connection_is_listed_offline_then_forgotten() -> None:
    async with InProcessCloud(fast_cloud_config(offline_retention=0.2, **PATIENT)) as cloud:
        robot = await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await robot.close()
        await eventually(lambda: not cloud.server.registry.get(ROBOT_ID).online, what="offline")
        assert await listed(user) == [(ROBOT_ID, "offline", False)]
        await eventually(lambda: len(cloud.server.registry) == 0, what="forgotten")
        assert await listed(user) == []


async def test_a_robot_without_heartbeats_expires_and_is_disconnected() -> None:
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=0.15)) as cloud:
        robot = await scripted_robot(cloud)
        user = await scripted_user(cloud)
        assert await listed(user) == [(ROBOT_ID, "online", False)]
        await asyncio.wait_for(robot.closed.wait(), 2.0)  # the half open link is closed
        assert await listed(user) == [(ROBOT_ID, "offline", False)]


async def test_a_heartbeat_after_expiry_closes_the_connection_so_the_robot_registers_again(
    cloud: InProcessCloud,
) -> None:
    robot = await scripted_robot(cloud)
    record = cloud.server.registry.get(ROBOT_ID)
    assert record is not None
    cloud.server.registry.disconnect(ROBOT_ID, record.connection)  # as the sweep would
    await robot.send(Heartbeat(seq=1))
    await asyncio.wait_for(robot.closed.wait(), 2.0)


# ---------------------------------------------------------------------------- introductions


async def test_users_are_welcomed_and_can_list_robots(cloud: InProcessCloud) -> None:
    await scripted_robot(cloud, "robot-b")
    await scripted_robot(cloud, "robot-a")
    user = await scripted_user(cloud)
    assert await listed(user) == [("robot-a", "online", False), ("robot-b", "online", False)]


async def test_a_request_before_the_introduction_is_refused(cloud: InProcessCloud) -> None:
    peer = await cloud.scripted()
    await peer.send(ListRobots(req_id="early"))
    await refused(peer, ErrorCode.UNAUTHORIZED)


async def test_a_silent_connection_is_closed_after_the_auth_timeout(cloud: InProcessCloud) -> None:
    peer = await cloud.scripted()
    await refused(peer, ErrorCode.UNAUTHORIZED)
    assert cloud.server.connection_count == 0


async def test_a_malformed_introduction_is_refused(cloud: InProcessCloud) -> None:
    peer = await cloud.scripted()
    await peer.channel.send_raw("{this is not json")
    await refused(peer, ErrorCode.BAD_REQUEST)


@pytest.mark.parametrize(
    "introduction",
    [
        Register(robot_id=ROBOT_ID, instance_id="i", public_key=ROBOT_KEY, v=PROTOCOL_VERSION + 1),
        Hello(user_id="alice", public_key=USER_KEY, v=PROTOCOL_VERSION + 1),
        PlayerHello(session_id="s", token="t", public_key="k", v=PROTOCOL_VERSION + 1),
    ],
)
async def test_other_protocol_versions_are_refused(
    cloud: InProcessCloud, introduction: Register | Hello | PlayerHello
) -> None:
    peer = await cloud.scripted()
    await peer.send(introduction)
    error = await refused(peer, ErrorCode.UNSUPPORTED_VERSION)
    assert str(PROTOCOL_VERSION) in error.message


@pytest.mark.parametrize(
    "introduction",
    [
        Register(robot_id="../etc/passwd", instance_id="i", public_key=ROBOT_KEY),
        Register(robot_id=ROBOT_ID, instance_id="bad id", public_key=ROBOT_KEY),
        Register(robot_id=ROBOT_ID, instance_id="i", public_key=""),
        Register(robot_id=ROBOT_ID, instance_id="i", public_key="key with spaces"),
        Register(robot_id=ROBOT_ID, instance_id="i", public_key="k" * 500),
        Hello(user_id="a/b", public_key=USER_KEY),
        Hello(user_id="alice", public_key="tab\tkey"),
    ],
)
async def test_unsafe_ids_and_keys_are_refused(
    cloud: InProcessCloud, introduction: Register | Hello
) -> None:
    peer = await cloud.scripted()
    await peer.send(introduction)
    await refused(peer, ErrorCode.BAD_REQUEST)
    assert len(cloud.server.registry) == 0


async def test_a_player_without_a_session_is_refused(cloud: InProcessCloud) -> None:
    peer = await cloud.scripted()
    await peer.send(PlayerHello(session_id="unknown", token="guess", public_key="key"))
    await refused(peer, ErrorCode.UNAUTHORIZED)


# ----------------------------------------------------------------------------------- tokens


async def test_valid_tokens_are_admitted(secured: InProcessCloud) -> None:
    await scripted_robot(secured, token=derive_token(SECRET, Role.ROBOT, ROBOT_ID))
    await scripted_user(secured, token=derive_token(SECRET, Role.USER, "alice"))


@pytest.mark.parametrize(
    "token",
    [
        None,
        "",
        "wrong",
        derive_token(SECRET, Role.USER, ROBOT_ID),  # right identity, wrong role
        derive_token(SECRET, Role.ROBOT, "jetbot-02"),  # right role, other identity
        derive_token("another-secret", Role.ROBOT, ROBOT_ID),
    ],
)
async def test_robots_with_a_missing_or_foreign_token_are_refused(
    secured: InProcessCloud, token: str | None
) -> None:
    peer = await secured.scripted()
    await peer.send(Register(robot_id=ROBOT_ID, instance_id="i", public_key=ROBOT_KEY, token=token))
    await refused(peer, ErrorCode.UNAUTHORIZED)
    assert len(secured.server.registry) == 0


async def test_users_with_a_robot_token_are_refused(secured: InProcessCloud) -> None:
    peer = await secured.scripted()
    token = derive_token(SECRET, Role.ROBOT, "alice")
    await peer.send(Hello(user_id="alice", public_key=USER_KEY, token=token))
    await refused(peer, ErrorCode.UNAUTHORIZED)


# -------------------------------------------------------------------------------- bad input


async def test_requests_of_the_wrong_role_are_answered_with_an_error(
    cloud: InProcessCloud,
) -> None:
    robot = await scripted_robot(cloud)
    await robot.send(ListRobots(req_id="r-1"))
    error = await robot.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "r-1")

    user = await scripted_user(cloud)
    await user.send(Heartbeat(seq=1))
    assert (await user.expect(Error)).code == ErrorCode.BAD_REQUEST.value
    await user.send(Hello(user_id="alice", public_key=USER_KEY))  # a second introduction
    assert (await user.expect(Error)).code == ErrorCode.BAD_REQUEST.value
    # Both connections survive a wrong request.
    assert await listed(user) == [(ROBOT_ID, "online", False)]
    await robot.send(Heartbeat(seq=1))
    await robot.expect(HeartbeatAck)


async def test_an_invalid_robot_id_in_a_request_is_a_bad_request(cloud: InProcessCloud) -> None:
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="c-1", robot_id="no spaces allowed"))
    error = await user.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "c-1")
    assert cloud.launcher.specs == []


async def test_malformed_messages_get_an_error_and_the_connection_survives(
    cloud: InProcessCloud,
) -> None:
    user = await scripted_user(cloud)
    for raw in ("{not json", '{"type": "no_such_type"}', '{"type": "list_robots"}', "[1, 2]"):
        await user.channel.send_raw(raw)
        assert (await user.expect(Error)).code == ErrorCode.BAD_REQUEST.value
    assert await listed(user) == []


async def test_a_peer_that_only_sends_garbage_is_disconnected(cloud: InProcessCloud) -> None:
    user = await scripted_user(cloud)
    for _ in range(MAX_CONSECUTIVE_BAD_MESSAGES):
        await user.channel.send_raw("garbage")
    for _ in range(MAX_CONSECUTIVE_BAD_MESSAGES):
        await user.expect(Error)
    await asyncio.wait_for(user.closed.wait(), 2.0)


# --------------------------------------------------------------------------------- capacity


async def test_connections_beyond_the_limit_are_turned_away() -> None:
    async with InProcessCloud(fast_cloud_config(max_connections=2, **PATIENT)) as cloud:
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        extra = await cloud.scripted()
        await refused(extra, ErrorCode.CAPACITY_EXCEEDED)
        assert await listed(user) == [(ROBOT_ID, "online", False)]
        await user.close()
        await eventually(lambda: cloud.server.connection_count == 1, what="slot freed")
        await scripted_user(cloud, "bob")  # the freed slot is usable


async def test_a_stopping_server_turns_new_connections_away(cloud: InProcessCloud) -> None:
    await cloud.server.close()
    peer = await cloud.scripted()
    await refused(peer, ErrorCode.SERVER_SHUTDOWN)


async def test_close_disconnects_everyone_and_is_idempotent(cloud: InProcessCloud) -> None:
    robot = await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await cloud.server.close()
    await cloud.server.close()
    await asyncio.wait_for(robot.closed.wait(), 2.0)
    await asyncio.wait_for(user.closed.wait(), 2.0)
    assert cloud.server.connection_count == 0


async def test_welcome_and_registered_are_the_only_replies_to_an_introduction(
    cloud: InProcessCloud,
) -> None:
    user = await cloud.scripted()
    await user.send(Hello(user_id="alice", public_key=USER_KEY))
    assert (await user.expect(Welcome)).user_id == "alice"
    await asyncio.sleep(0.05)
    assert user.pending() == []


async def test_the_heartbeat_sweep_survives_a_failed_pass(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async with InProcessCloud(fast_cloud_config()) as cloud:
        registry = cloud.server.registry
        original, calls = registry.expire, 0

        def flaky() -> list:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("a bug in one pass")
            return original()

        monkeypatch.setattr(registry, "expire", flaky)
        await scripted_robot(cloud)  # sends no heartbeats, so it has to be noticed

        def offline() -> bool:
            record = registry.get(ROBOT_ID)
            return record is not None and not record.online

        await eventually(offline, timeout=3.0, what="silent robot marked offline")
        assert "heartbeat sweep failed, continuing" in caplog.text
