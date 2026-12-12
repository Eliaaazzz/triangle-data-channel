"""Cloud service front door: introductions, authentication, registry requests, bad input.

It also covers how the service treats members that fail or misbehave: a link that drops
during a registration or a setup, and reports that arrive in the wrong order.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

import pytest

from cloud_service.connection import Connection
from cloud_service.server import MAX_CONSECUTIVE_BAD_MESSAGES
from cloud_service.sessions import SessionState
from common.auth import derive_token
from common.control import MemoryChannel
from common.errors import CloseReason, ErrorCode
from common.protocol import (
    PROTOCOL_VERSION,
    ConnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    Hello,
    ListRobots,
    MeshReady,
    PeerDescriptor,
    PlayerHello,
    Register,
    Registered,
    RobotList,
    SessionActive,
    SessionClosed,
    SessionOffer,
    SessionPeers,
    SessionReady,
    Welcome,
)
from common.topics import Role
from tests.helpers import ROBOT_ID, eventually
from tests.system import (
    PLAYER_ENDPOINT,
    ROBOT_ENDPOINT,
    ROBOT_KEY,
    USER_ENDPOINT,
    USER_KEY,
    InProcessCloud,
    ScriptedPeer,
    StallingChannel,
    closed_with,
    failed_with,
    fast_cloud_config,
    nothing_left_behind,
    scripted_player,
    scripted_robot,
    scripted_session,
    scripted_user,
    stalling_robot,
    stalling_user,
)

SECRET = "unit-test-secret-0123456789abcdef"
# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}
QUIET = 0.05  # long enough for a wrongly finished call to show
# A timeout that a test waits to expire.
EXPIRES = 0.3


class GatedCloseChannel(MemoryChannel):
    """A channel whose ``close`` starts at once and ends when the test opens the gate."""

    def __init__(self, name: str) -> None:
        """Create the channel with an event for the start of the close, a gate event, and a record
        of the close calls.
        """
        super().__init__(name)
        self.close_started = asyncio.Event()
        self.close_gate = asyncio.Event()
        self.close_calls: list[tuple[int, str]] = []

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Record the call, announce that the close began, and finish only when the gate opens."""
        self.close_calls.append((code, reason))
        self.close_started.set()
        await self.close_gate.wait()
        await super().close(code, reason)


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    """A running in process cloud service with short intervals and generous timeouts, closed after
    the test.
    """
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        yield cloud


@pytest.fixture
async def secured() -> AsyncIterator[InProcessCloud]:
    """A running cloud service with authentication on, so every robot and user introduction needs a
    token derived from ``SECRET``.
    """
    config = fast_cloud_config(dev=False, auth_secret=SECRET, **PATIENT)
    async with InProcessCloud(config) as cloud:
        yield cloud


@pytest.fixture
async def session_cloud() -> AsyncIterator[InProcessCloud]:
    """Scripted members play the Player too. Held sends outlast every wait of a test."""
    async with InProcessCloud(fast_cloud_config(member_send_timeout=5.0, **PATIENT)) as cloud:
        cloud.launcher.silent = True
        yield cloud


async def refused(peer: ScriptedPeer, code: ErrorCode) -> Error:
    """The peer gets one error with ``code`` and is then disconnected."""
    error = await peer.expect(Error)
    assert error.code == code.value, error
    await asyncio.wait_for(peer.closed.wait(), 2.0)
    return error


async def listed(user: ScriptedPeer) -> list[tuple[str, str, bool]]:
    """Ask for the list of robots and return each one as a tuple of id, status and busy flag."""
    await user.send(ListRobots(req_id="list"))
    reply = await user.expect(RobotList)
    return [(robot.robot_id, robot.status, robot.busy) for robot in reply.robots]


# ----------------------------------------------------------------------------- registration


async def test_registration_is_acknowledged_with_the_heartbeat_contract(
    cloud: InProcessCloud,
) -> None:
    """A registration is answered with the heartbeat interval and the heartbeat timeout that the
    robot must keep.
    """
    peer = await cloud.scripted()
    await peer.send(Register(robot_id=ROBOT_ID, instance_id="i-1", public_key=ROBOT_KEY))
    reply = await peer.expect(Registered)
    assert reply.robot_id == ROBOT_ID
    assert reply.heartbeat_interval == cloud.config.heartbeat_interval
    assert reply.heartbeat_timeout == cloud.config.heartbeat_timeout


async def test_heartbeats_are_acknowledged_by_sequence_number(cloud: InProcessCloud) -> None:
    """Each heartbeat is answered with an acknowledgement that carries the same sequence number."""
    robot = await scripted_robot(cloud)
    for seq in (1, 2, 7):
        await robot.send(Heartbeat(seq=seq))
        assert (await robot.expect(HeartbeatAck)).seq == seq


async def test_a_second_robot_with_a_live_id_is_refused(cloud: InProcessCloud) -> None:
    """A second robot that claims the id of a live robot is refused, and the first robot keeps its
    registration and its key.
    """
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
    """A robot of the same process that registers again replaces its stale connection, which is
    closed, and is listed once as online.
    """
    stale = await scripted_robot(cloud, instance="process-a")
    fresh = await scripted_robot(cloud, instance="process-a")
    await asyncio.wait_for(stale.closed.wait(), 2.0)
    await fresh.send(Heartbeat(seq=1))
    await fresh.expect(HeartbeatAck)
    user = await scripted_user(cloud)
    assert await listed(user) == [(ROBOT_ID, "online", False)]


async def test_a_closed_robot_connection_is_listed_offline_then_forgotten() -> None:
    """A robot whose connection closes is listed as offline, and it is forgotten after the retention
    period.
    """
    async with InProcessCloud(fast_cloud_config(offline_retention=0.2, **PATIENT)) as cloud:
        robot = await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await robot.close()
        await eventually(lambda: not cloud.server.registry.get(ROBOT_ID).online, what="offline")
        assert await listed(user) == [(ROBOT_ID, "offline", False)]
        await eventually(lambda: len(cloud.server.registry) == 0, what="forgotten")
        assert await listed(user) == []


async def test_a_robot_without_heartbeats_expires_and_is_disconnected() -> None:
    """A robot that sends no heartbeats expires: it is listed as offline and its half open
    connection is closed.
    """
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=0.15)) as cloud:
        robot = await scripted_robot(cloud)
        user = await scripted_user(cloud)
        assert await listed(user) == [(ROBOT_ID, "online", False)]
        await asyncio.wait_for(robot.closed.wait(), 2.0)  # the half open link is closed
        assert await listed(user) == [(ROBOT_ID, "offline", False)]


async def test_a_heartbeat_after_expiry_closes_the_connection_so_the_robot_registers_again(
    cloud: InProcessCloud,
) -> None:
    """A heartbeat from a robot that was already marked offline closes its connection, so the robot
    has to register again.
    """
    robot = await scripted_robot(cloud)
    record = cloud.server.registry.get(ROBOT_ID)
    assert record is not None
    cloud.server.registry.disconnect(ROBOT_ID, record.connection)  # as the sweep would
    await robot.send(Heartbeat(seq=1))
    await asyncio.wait_for(robot.closed.wait(), 2.0)


# ---------------------------------------------------------------------------- introductions


async def test_users_are_welcomed_and_can_list_robots(cloud: InProcessCloud) -> None:
    """A user is welcomed and can list the registered robots, ordered by id."""
    await scripted_robot(cloud, "robot-b")
    await scripted_robot(cloud, "robot-a")
    user = await scripted_user(cloud)
    assert await listed(user) == [("robot-a", "online", False), ("robot-b", "online", False)]


async def test_a_request_before_the_introduction_is_refused(cloud: InProcessCloud) -> None:
    """A request that arrives before the introduction is refused as unauthorized."""
    peer = await cloud.scripted()
    await peer.send(ListRobots(req_id="early"))
    await refused(peer, ErrorCode.UNAUTHORIZED)


async def test_a_silent_connection_is_closed_after_the_auth_timeout() -> None:
    """A connection that sends no introduction within ``auth_timeout`` is refused and closed."""
    async with InProcessCloud(fast_cloud_config(auth_timeout=EXPIRES, **PATIENT)) as cloud:
        peer = await cloud.scripted()
        await refused(peer, ErrorCode.UNAUTHORIZED)
        await eventually(lambda: cloud.server.connection_count == 0, what="connection forgotten")


async def test_a_malformed_introduction_is_refused(cloud: InProcessCloud) -> None:
    """An introduction that is not valid JSON is refused as a bad request."""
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
    """A ``register``, ``hello`` or ``player_hello`` that names another protocol version is refused,
    and the error names the version the server speaks.
    """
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
    """Ids and keys that are unsafe or malformed are refused as bad requests, and no robot is
    registered.
    """
    peer = await cloud.scripted()
    await peer.send(introduction)
    await refused(peer, ErrorCode.BAD_REQUEST)
    assert len(cloud.server.registry) == 0


async def test_a_player_without_a_session_is_refused(cloud: InProcessCloud) -> None:
    """A Player that names an unknown session is refused as unauthorized."""
    peer = await cloud.scripted()
    await peer.send(PlayerHello(session_id="unknown", token="guess", public_key="key"))
    await refused(peer, ErrorCode.UNAUTHORIZED)


# ----------------------------------------------------------------------------------- tokens


async def test_valid_tokens_are_admitted(secured: InProcessCloud) -> None:
    """A robot and a user with a correct token are admitted."""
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
    """A robot with no token, a made up token, or a token derived for another role, identity or
    secret is refused and stays unregistered.
    """
    peer = await secured.scripted()
    await peer.send(Register(robot_id=ROBOT_ID, instance_id="i", public_key=ROBOT_KEY, token=token))
    await refused(peer, ErrorCode.UNAUTHORIZED)
    assert len(secured.server.registry) == 0


async def test_users_with_a_robot_token_are_refused(secured: InProcessCloud) -> None:
    """A user that presents a token made for a robot is refused."""
    peer = await secured.scripted()
    token = derive_token(SECRET, Role.ROBOT, "alice")
    await peer.send(Hello(user_id="alice", public_key=USER_KEY, token=token))
    await refused(peer, ErrorCode.UNAUTHORIZED)


# -------------------------------------------------------------------------------- bad input


async def test_requests_of_the_wrong_role_are_answered_with_an_error(
    cloud: InProcessCloud,
) -> None:
    """A request that the role of the sender may not make gets a bad request error, and the
    connection stays open.
    """
    robot = await scripted_robot(cloud)
    # A robot may not ask for the list of robots.
    await robot.send(ListRobots(req_id="r-1"))
    error = await robot.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "r-1")

    # Introduce a user. It may not send heartbeats, and may not introduce itself a second time.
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
    """A robot id with unsafe characters in a connect request is a bad request, and no Player is
    launched.
    """
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="c-1", robot_id="no spaces allowed"))
    error = await user.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "c-1")
    assert cloud.launcher.specs == []


async def test_malformed_messages_get_an_error_and_the_connection_survives(
    cloud: InProcessCloud,
) -> None:
    """Each malformed message gets an error, and the connection stays open."""
    user = await scripted_user(cloud)
    for raw in ("{not json", '{"type": "no_such_type"}', '{"type": "list_robots"}', "[1, 2]"):
        await user.channel.send_raw(raw)
        assert (await user.expect(Error)).code == ErrorCode.BAD_REQUEST.value
    assert await listed(user) == []


async def test_a_peer_that_only_sends_garbage_is_disconnected(cloud: InProcessCloud) -> None:
    """A peer that sends only malformed messages is disconnected after
    ``MAX_CONSECUTIVE_BAD_MESSAGES`` of them.
    """
    user = await scripted_user(cloud)
    for _ in range(MAX_CONSECUTIVE_BAD_MESSAGES):
        await user.channel.send_raw("garbage")
    for _ in range(MAX_CONSECUTIVE_BAD_MESSAGES):
        await user.expect(Error)
    await asyncio.wait_for(user.closed.wait(), 2.0)


async def test_a_request_with_a_malformed_field_counts_as_a_malformed_message(
    cloud: InProcessCloud,
) -> None:
    """A request of a known type with a malformed field counts as a malformed message, so it does
    not reset the run of bad messages.
    """
    # Valid JSON of a known type does not reset the count when one of its fields is malformed.
    user = await scripted_user(cloud)
    for number in range(MAX_CONSECUTIVE_BAD_MESSAGES):
        if number % 2:
            await user.send(ConnectRobot(req_id=f"c-{number}", robot_id="no spaces allowed"))
        else:
            await user.channel.send_raw("garbage")
        assert (await user.expect(Error)).code == ErrorCode.BAD_REQUEST.value
    await asyncio.wait_for(user.closed.wait(), 2.0)


async def test_a_well_formed_request_ends_a_run_of_malformed_messages(
    cloud: InProcessCloud,
) -> None:
    """A well formed request ends a run of malformed messages, even when the cloud service refuses
    it, so the connection stays open.
    """
    user = await scripted_user(cloud)
    for _ in range(2):
        for _ in range(MAX_CONSECUTIVE_BAD_MESSAGES - 1):
            await user.channel.send_raw("garbage")
            await user.expect(Error)
        # Refused, and well formed all the same: no robot of this id is registered.
        await user.send(ConnectRobot(req_id="c-1", robot_id="absent"))
        assert (await user.expect(Error)).code == ErrorCode.ROBOT_NOT_FOUND.value
    assert await listed(user) == []


# --------------------------------------------------------------------------------- shutdown
# The limits on connections are tested in test_cloud_capacity.py.


async def test_a_stopping_server_turns_new_connections_away(cloud: InProcessCloud) -> None:
    """After ``close``, a new connection is refused with
    ``SERVER_SHUTDOWN`` and then disconnected.
    """
    await cloud.server.close()
    peer = await cloud.scripted()
    await refused(peer, ErrorCode.SERVER_SHUTDOWN)


async def test_close_disconnects_everyone_and_is_idempotent(cloud: InProcessCloud) -> None:
    """``close`` disconnects every robot and user, and a second call does no harm."""
    robot = await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await cloud.server.close()
    await cloud.server.close()
    await asyncio.wait_for(robot.closed.wait(), 2.0)
    await asyncio.wait_for(user.closed.wait(), 2.0)
    assert cloud.server.connection_count == 0


async def test_a_shutdown_whose_first_step_fails_still_closes_every_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A shutdown whose first step raises still closes every connection and stops the heartbeat
    sweep. Every later caller of ``close`` gets the same error.
    """
    # Start a cloud service with one user connected.
    cloud = InProcessCloud(fast_cloud_config())
    await cloud.start()
    user = await scripted_user(cloud)

    async def broken() -> None:
        """Raise the error of a session that would not end."""
        raise RuntimeError("a session would not end")

    # Make the first step of the shutdown, which ends the sessions, raise an error.
    monkeypatch.setattr(cloud.server.sessions, "shutdown", broken)
    # The close raises that error, and the later steps still run: the user is disconnected and the
    # heartbeat sweep is gone.
    with pytest.raises(RuntimeError, match="would not end"):
        await cloud.server.close()
    await asyncio.wait_for(user.closed.wait(), 2.0)
    assert not any(task.get_name() == "heartbeat-sweep" for task in asyncio.all_tasks())
    with pytest.raises(RuntimeError, match="would not end"):
        await cloud.close()  # every later caller learns of the same failure
    # The failed close skipped the cleanup of the test helper, so the tasks it owns are closed here.
    await cloud._tasks.close()


async def test_a_close_that_is_cancelled_carries_on_and_a_second_close_waits_for_it(
    cloud: InProcessCloud,
) -> None:
    """A close whose caller is cancelled carries on, and a second close waits until the connection
    has really closed.
    """
    # Connect a user whose server end closes only when the test opens its gate.
    client, server_end = GatedCloseChannel.pair("client", "cloud")
    client.close_gate.set()
    user = await cloud.scripted_on(client, server_end)
    await user.send(Hello(user_id="alice", public_key=USER_KEY))
    await user.expect(Welcome)

    # Start the shutdown, wait until it is closing the connection of the user, and cancel its
    # caller.
    first = asyncio.create_task(cloud.server.close())
    await asyncio.wait_for(server_end.close_started.wait(), 2.0)
    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    assert first.cancelled()

    # A second close has to wait until the connection has really closed.
    second = asyncio.create_task(cloud.server.close())
    await asyncio.sleep(QUIET)
    assert not second.done()  # the connection is still closing, so the close is not over
    # Open the gate. The connection closes, the second close returns, and the sweep task and the
    # connection are gone.
    server_end.close_gate.set()
    await asyncio.wait_for(second, 2.0)
    assert server_end.closed
    assert not any(task.get_name() == "heartbeat-sweep" for task in asyncio.all_tasks())
    await eventually(lambda: cloud.server.connection_count == 0, what="connection forgotten")


async def test_welcome_and_registered_are_the_only_replies_to_an_introduction(
    cloud: InProcessCloud,
) -> None:
    """The introduction of a user is answered with ``welcome``, and no other message follows it."""
    user = await cloud.scripted()
    await user.send(Hello(user_id="alice", public_key=USER_KEY))
    assert (await user.expect(Welcome)).user_id == "alice"
    await asyncio.sleep(0.05)
    assert user.pending() == []


async def test_the_heartbeat_sweep_survives_a_failed_pass(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A pass of the heartbeat sweep that raises is logged and the sweep goes on, so a silent robot
    is still marked offline.
    """
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=EXPIRES)) as cloud:
        # Replace the expiry check of the registry with one that fails on its first call and works
        # after that.
        registry = cloud.server.registry
        original, calls = registry.expire, 0

        def flaky() -> list:
            """Raise on the first call, then behave like the real ``expire``."""
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("a bug in one pass")
            return original()

        monkeypatch.setattr(registry, "expire", flaky)
        await scripted_robot(cloud)  # sends no heartbeats, so it has to be noticed

        def offline() -> bool:
            """True once the registry has marked the robot offline."""
            record = registry.get(ROBOT_ID)
            return record is not None and not record.online

        # A later pass marks the silent robot offline, and the failed pass was logged.
        await eventually(offline, what="silent robot marked offline")
        assert "heartbeat sweep failed, continuing" in caplog.text


# ------------------------------------------------------------------------------ connection


async def test_a_second_close_of_a_connection_waits_for_the_first() -> None:
    """A second close of a connection waits for the first one.

    The channel is closed once, with the code and the reason of the first caller.
    """
    channel = GatedCloseChannel("cloud")
    connection = Connection(channel)
    first = asyncio.create_task(connection.close(1001, "first"))
    await asyncio.wait_for(channel.close_started.wait(), 2.0)
    assert connection.closed  # true from the moment the close begins
    second = asyncio.create_task(connection.close(1008, "second"))
    await asyncio.sleep(QUIET)
    assert not second.done()
    channel.close_gate.set()
    await asyncio.wait_for(asyncio.gather(first, second), 2.0)
    assert channel.closed
    assert channel.close_calls == [(1001, "first")]


async def test_a_cancelled_close_of_a_connection_still_closes_the_channel() -> None:
    """The close of a connection carries on when its caller is cancelled.

    A later close waits for it, and the channel is closed once.
    """
    channel = GatedCloseChannel("cloud")
    connection = Connection(channel)
    first = asyncio.create_task(connection.close())
    await asyncio.wait_for(channel.close_started.wait(), 2.0)
    first.cancel()
    await asyncio.gather(first, return_exceptions=True)
    assert not channel.closed
    channel.close_gate.set()
    await asyncio.wait_for(connection.close(), 2.0)
    assert channel.closed
    assert len(channel.close_calls) == 1


async def test_a_channel_that_fails_to_close_does_not_make_the_connection_raise() -> None:
    """A channel that fails to close does not make ``Connection.close`` raise, on the first call or
    on a repeat.
    """

    class BrokenChannel(MemoryChannel):
        """A channel whose ``close`` always fails."""

        async def close(self, code: int = 1000, reason: str = "") -> None:
            """Fail like a socket that is already gone."""
            raise RuntimeError("the socket is gone")

    connection = Connection(BrokenChannel("cloud"))
    await connection.close()
    await connection.close()
    assert connection.closed


async def test_a_send_to_a_stalled_peer_gives_up_after_the_send_timeout(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Teardown notifies every member through ``try_send``, so one stall must not hold it."""

    class StalledChannel(MemoryChannel):
        """A channel whose ``send`` never ends, like a send to a peer that has stopped reading."""

        async def send(self, message: object) -> None:
            """Never finish, like a send to a peer whose receive window stays full."""
            await asyncio.Event().wait()  # the peer's receive window stays full

    connection = Connection(StalledChannel("cloud"))
    sent = await asyncio.wait_for(connection.try_send(HeartbeatAck(seq=1), EXPIRES), 2.0)
    assert sent is False
    assert "send of heartbeat_ack timed out" in caplog.text


# ----------------------------------------------------------------- members in a session


# ------------------------------------------------------------------------ a robot registers again


async def test_no_session_message_reaches_a_robot_before_its_registered_answer(
    session_cloud: InProcessCloud,
) -> None:
    """No session message reaches a robot before the answer to its registration, even when a user
    takes the robot while its old session is still ending.
    """
    cloud = session_cloud
    # Bring up a session between a robot and a user whose link can hold back a message.
    robot = await scripted_robot(cloud)
    user, user_link = await stalling_user(cloud)
    await scripted_session(cloud, robot, user)
    # Introduce a second user, bob. He asks for the robot while it registers again.
    bob = await scripted_user(cloud, "bob")

    # The robot registers again. Ending its old session waits for the stalled user link,
    # while the robot is idle in the registry and bob can take it.
    user_link.hold_on = SessionClosed
    again = await cloud.scripted()
    await again.send(Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY))
    await asyncio.wait_for(user_link.holding.wait(), 2.0)
    # Bob asks for the robot while the old session is still ending, and the Player of his session
    # reports ready.
    await bob.send(ConnectRobot(req_id="connect-2", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))

    # The offer of the new session reaches the new connection of the robot, and the answer to its
    # registration came first.
    await eventually(
        lambda: any(isinstance(m, SessionOffer) for m in again.pending()), what="offer to robot"
    )
    assert isinstance(again.pending()[0], Registered)
    # Let the old session end. The user is told, and the replaced connection is closed.
    user_link.release.set()
    await closed_with(user, CloseReason.ROBOT_DISCONNECTED)
    await asyncio.wait_for(robot.closed.wait(), 2.0)  # the stale connection is closed


async def test_the_old_session_still_ends_when_the_registered_answer_cannot_be_sent(
    session_cloud: InProcessCloud,
) -> None:
    """The old session of a robot that registers again still ends when the answer to the new
    registration cannot be sent.
    """
    cloud = session_cloud
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    client, server_end = StallingChannel.pair("client", "cloud")
    server_end.fail_on = Registered
    again = await cloud.scripted_on(client, server_end)
    await again.send(Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY))
    await closed_with(user, CloseReason.ROBOT_DISCONNECTED)
    await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
    await asyncio.wait_for(robot.closed.wait(), 2.0)  # the stale connection is closed
    await nothing_left_behind(cloud)


# ------------------------------------------------------- a failing setup leaves no step running


async def test_a_failed_offer_waits_for_the_other_offer_before_the_setup_fails(
    session_cloud: InProcessCloud,
) -> None:
    """When one offer fails, the setup waits for the other offer, which is still on its way, before
    it reports the failure.
    """
    cloud = session_cloud
    # Register a robot and a user, each on a link that can fail or hold back a send.
    _, robot_link = await stalling_robot(cloud)
    user, user_link = await stalling_user(cloud)
    # The offer to the robot fails, and the offer to the user is held back.
    robot_link.fail_on = SessionOffer
    user_link.hold_on = SessionOffer
    # The user asks for the robot, and the Player reports that it is ready. The cloud service then
    # sends the offers.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))

    # The offer to the robot failed. The offer to the user is still on its way.
    await asyncio.wait_for(user_link.holding.wait(), 2.0)
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    # Let the held offer go. It arrives before the notice that ends the session.
    user_link.release.set()
    await user.expect(SessionOffer)  # it arrives before the notice that ends the session
    await closed_with(user, CloseReason.SETUP_FAILED)
    await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    await nothing_left_behind(cloud)


async def test_a_failed_peer_notice_waits_for_the_other_notices_before_the_setup_fails(
    session_cloud: InProcessCloud,
) -> None:
    """When the ``session_peers`` message fails to reach one member, the setup waits for the same
    message to the others before it reports the failure.
    """
    cloud = session_cloud
    # Register a robot and a user, each on a link that can fail or hold back a send.
    robot, robot_link = await stalling_robot(cloud)
    user, user_link = await stalling_user(cloud)
    # The ``session_peers`` message to the robot fails, and the one to the user is held back.
    robot_link.fail_on = SessionPeers
    user_link.hold_on = SessionPeers
    # The user asks for the robot. Every member takes its offer and reports its endpoint, which
    # makes the cloud service send ``session_peers`` to every member.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    for member, endpoint in ((robot, ROBOT_ENDPOINT), (user, USER_ENDPOINT)):
        await member.expect(SessionOffer)
        await member.send(SessionReady(session_id=spec.session_id, endpoint=endpoint))

    # The ``session_peers`` message to the user is held back. Nothing else reaches the user while it
    # waits.
    await asyncio.wait_for(user_link.holding.wait(), 2.0)
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    # Let the held message go. It arrives before the notice that ends the session.
    user_link.release.set()
    await user.expect(SessionPeers)  # it arrives before the notice that ends the session
    await closed_with(user, CloseReason.SETUP_FAILED)
    await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    await nothing_left_behind(cloud)


async def test_a_cancelled_setup_cancels_the_offers_that_are_on_their_way(
    session_cloud: InProcessCloud,
) -> None:
    """Cancelling a setup also cancels the offers that are still on their way."""
    cloud = session_cloud
    # Register a robot and a user, each on a link that holds back every offer.
    _, robot_link = await stalling_robot(cloud)
    user, user_link = await stalling_user(cloud)
    robot_link.hold_on = user_link.hold_on = SessionOffer
    # The user asks for the robot and the Player reports ready, so both offers are held back.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await asyncio.wait_for(asyncio.gather(robot_link.holding.wait(), user_link.holding.wait()), 2.0)

    # Find the setup task of the session and cancel it.
    session = cloud.server.sessions.get(spec.session_id)
    assert session is not None
    assert session.setup is not None
    session.setup.cancel()
    await asyncio.gather(session.setup, return_exceptions=True)
    # Both held offers were cancelled, and nothing is left behind.
    assert (robot_link.abandoned, user_link.abandoned) == (1, 1)
    await nothing_left_behind(cloud)


# ------------------------------------------------------------ reports sent in the wrong order


def out_of_order(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The warning lines about reports that a member sent in the wrong order."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "cloud.sessions"
        and record.levelno == logging.WARNING
        and "ignoring" in record.getMessage()
    ]


async def offered_members(
    cloud: InProcessCloud, robot: ScriptedPeer, user: ScriptedPeer
) -> tuple[ScriptedPeer, str]:
    """Start a session and bring it to the point where robot and user hold their offers."""
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await user.expect(SessionOffer)
    return player, spec.session_id


async def test_a_ready_report_before_the_offer_is_ignored(
    session_cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``session_ready`` report from a member that was not offered the session yet is ignored with
    a warning, and the setup goes on without it.
    """
    cloud = session_cloud
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    # The user asks for the robot. Only the Player has its offer so far.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    session_id = spec.session_id
    await player.expect(SessionOffer)
    # The robot has not been offered the session, and still reports a pub/sub endpoint.
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    # The early report is ignored and logged as a warning.
    await eventually(lambda: len(out_of_order(caplog)) == 1, what="one warning")
    assert "session_ready" in out_of_order(caplog)[0]
    assert "robot" in out_of_order(caplog)[0]

    # The Player reports ready. The offer to the user lists the robot with its key and no endpoint,
    # so the early report did not count.
    await player.send(SessionReady(session_id=session_id, endpoint=PLAYER_ENDPOINT))
    offer = await user.expect(SessionOffer)
    assert offer.peers["robot"] == PeerDescriptor(ROBOT_KEY, None)  # the report did not count
    # The robot and the user report their endpoints after their offers, the three members verify the
    # mesh, and the session becomes active.
    await robot.expect(SessionOffer)
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))
    for member in (player, robot, user):
        await member.expect(SessionPeers)
        await member.send(MeshReady(session_id=session_id))
    for member in (player, robot, user):
        await member.expect(SessionActive)
    assert len(out_of_order(caplog)) == 1


async def test_a_mesh_report_before_the_endpoint_report_is_ignored(
    session_cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``mesh_ready`` report that comes before the member reported its endpoint is ignored with a
    warning.
    """
    cloud = session_cloud
    # Register a robot and a user, and bring them to the point where both hold their offers.
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, session_id = await offered_members(cloud, robot, user)
    # Both report a verified mesh before they reported an endpoint. Each report is ignored with a
    # warning.
    await robot.send(MeshReady(session_id=session_id))
    await user.send(MeshReady(session_id=session_id))
    await eventually(lambda: len(out_of_order(caplog)) == 2, what="two warnings")
    assert all("mesh_ready" in line for line in out_of_order(caplog))

    # Now they report their endpoints, and every member is told its peers.
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))
    for member in (player, robot, user):
        await member.expect(SessionPeers)
    # Only the Player has verified its links, so the session stays in setup.
    await player.send(MeshReady(session_id=session_id))
    await asyncio.sleep(QUIET)
    assert user.pending() == []  # robot and user have not verified anything yet
    # The robot and the user verify their links, and the session becomes active.
    await robot.send(MeshReady(session_id=session_id))
    await user.send(MeshReady(session_id=session_id))
    for member in (player, robot, user):
        await member.expect(SessionActive)


async def test_a_mesh_report_before_the_peers_were_told_is_ignored(
    session_cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``mesh_ready`` report from a member that was not told all its peers yet is ignored with a
    warning.
    """
    cloud = session_cloud
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, session_id = await offered_members(cloud, robot, user)
    # The robot knows the endpoint of the player. The one of the user is still to come.
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    # The robot reports a verified mesh before it was told the endpoint of the user. The report is
    # ignored with a warning.
    await robot.send(MeshReady(session_id=session_id))
    await eventually(lambda: len(out_of_order(caplog)) == 1, what="one warning")
    assert "mesh_ready" in out_of_order(caplog)[0]

    # The user reports its endpoint, so every member is told its peers.
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))
    for member in (player, robot, user):
        await member.expect(SessionPeers)
    # The Player and the user verify their links. The session waits for the robot, whose early
    # report did not count.
    await player.send(MeshReady(session_id=session_id))
    await user.send(MeshReady(session_id=session_id))
    await asyncio.sleep(QUIET)
    assert user.pending() == []  # the early report of the robot did not count
    # The robot reports again, and the session becomes active.
    await robot.send(MeshReady(session_id=session_id))
    for member in (player, robot, user):
        await member.expect(SessionActive)


async def test_a_mesh_report_after_the_setup_is_ignored(
    session_cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``mesh_ready`` report after the setup is over is ignored with a warning, and the session
    stays active.
    """
    cloud = session_cloud
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    _, session_id = await scripted_session(cloud, robot, user)
    await robot.send(MeshReady(session_id=session_id))
    await eventually(lambda: len(out_of_order(caplog)) == 1, what="one warning")
    assert "mesh_ready" in out_of_order(caplog)[0]
    session = cloud.server.sessions.get(session_id)
    assert session is not None
    assert session.state is SessionState.ACTIVE
