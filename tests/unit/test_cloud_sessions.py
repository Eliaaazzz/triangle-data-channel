"""Session setup and teardown, driven by three scripted members.

The cloud service never touches the data plane, so the whole session state machine can be
tested by speaking the control protocol by hand: no mesh, no sockets, no processes.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from cloud_service.sessions import Session
from common.errors import CloseReason, ErrorCode
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    ListRobots,
    MeshReady,
    PeerDescriptor,
    PlayerHello,
    Register,
    Registered,
    RobotList,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
    SessionPeers,
    SessionReady,
)
from tests.helpers import GENEROUS, ROBOT_ID, eventually
from tests.system import (
    PLAYER_ENDPOINT,
    PLAYER_KEY,
    ROBOT_ENDPOINT,
    ROBOT_KEY,
    USER_ENDPOINT,
    USER_KEY,
    InProcessCloud,
    ScriptedPeer,
    closed_with,
    failed_with,
    fast_cloud_config,
    nothing_left_behind,
    scripted_mesh,
    scripted_player,
    scripted_robot,
    scripted_session,
    scripted_user,
    stalling_robot,
    stalling_user,
)

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}
QUIET = 0.05  # long enough for a wrongly sent message to arrive
# How long the cloud service waits for a send that a test holds back, before it gives up.
EXPIRES = 0.3


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        cloud.launcher.silent = True  # the tests play the Player themselves
        yield cloud


async def robot_state(cloud: InProcessCloud, user: ScriptedPeer) -> tuple[str, bool, str | None]:
    await user.send(ListRobots(req_id="list"))
    [robot] = (await user.expect(RobotList)).robots
    return robot.status, robot.busy, robot.operator


# ------------------------------------------------------------------------------ happy path


async def _verify_player_offer(
    player: ScriptedPeer, robot: ScriptedPeer, user: ScriptedPeer, session_id: str
) -> SessionOffer:
    """Step 1: the Player receives the first offer while robot and user stay quiet."""
    offer = await player.expect(SessionOffer)
    assert (offer.session_id, offer.robot_id, offer.role) == (session_id, ROBOT_ID, "player")
    assert offer.peers == {
        "robot": PeerDescriptor(ROBOT_KEY, None),
        "user": PeerDescriptor(USER_KEY, None),
    }
    await asyncio.sleep(QUIET)
    assert robot.pending() == []
    assert user.pending() == []
    await player.send(SessionReady(session_id=session_id, endpoint=PLAYER_ENDPOINT))
    return offer


async def _verify_member_offers(
    cloud: InProcessCloud,
    player: ScriptedPeer,
    robot: ScriptedPeer,
    user: ScriptedPeer,
    player_offer: SessionOffer,
    session_id: str,
) -> None:
    """Step 2: robot and user receive offers with the Player's endpoint and shared timings."""
    robot_offer, user_offer = await robot.expect(SessionOffer), await user.expect(SessionOffer)
    assert robot_offer.role == "robot"
    assert robot_offer.peers == {
        "player": PeerDescriptor(PLAYER_KEY, PLAYER_ENDPOINT),
        "user": PeerDescriptor(USER_KEY, None),
    }
    assert user_offer.role == "user"
    assert user_offer.peers == {
        "player": PeerDescriptor(PLAYER_KEY, PLAYER_ENDPOINT),
        "robot": PeerDescriptor(ROBOT_KEY, None),
    }
    config = cloud.config
    for sent in (player_offer, robot_offer, user_offer):
        assert (sent.status_interval, sent.handshake_interval, sent.peer_timeout) == (
            config.status_interval,
            config.handshake_interval,
            config.peer_timeout,
        )
        assert sent.command_ttl == config.command_ttl
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    await asyncio.sleep(QUIET)
    assert player.pending() == []  # endpoints go out once both are known
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))


async def _verify_peer_exchange(
    player: ScriptedPeer, robot: ScriptedPeer, user: ScriptedPeer
) -> None:
    """Step 3: every member receives the remaining endpoints."""
    assert (await player.expect(SessionPeers)).peers == {
        "robot": PeerDescriptor(ROBOT_KEY, ROBOT_ENDPOINT),
        "user": PeerDescriptor(USER_KEY, USER_ENDPOINT),
    }
    assert (await robot.expect(SessionPeers)).peers == {
        "user": PeerDescriptor(USER_KEY, USER_ENDPOINT)
    }
    assert (await user.expect(SessionPeers)).peers == {
        "robot": PeerDescriptor(ROBOT_KEY, ROBOT_ENDPOINT)
    }


async def _verify_activation(
    cloud: InProcessCloud,
    player: ScriptedPeer,
    robot: ScriptedPeer,
    user: ScriptedPeer,
    session_id: str,
) -> None:
    """Step 4: the session activates once all three members verify the mesh."""
    await player.send(MeshReady(session_id=session_id))
    await robot.send(MeshReady(session_id=session_id))
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    await user.send(MeshReady(session_id=session_id))
    active = await user.expect(SessionActive)
    assert (active.session_id, active.req_id) == (session_id, "connect-1")
    assert (await robot.expect(SessionActive)).req_id is None
    assert (await player.expect(SessionActive)).req_id is None
    assert await robot_state(cloud, user) == ("online", True, "alice")


async def test_the_handshake_runs_in_the_order_the_brief_asks_for(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    session_id = spec.session_id
    assert spec.robot_id == ROBOT_ID

    player_offer = await _verify_player_offer(player, robot, user, session_id)
    await _verify_member_offers(cloud, player, robot, user, player_offer, session_id)
    await _verify_peer_exchange(player, robot, user)
    await _verify_activation(cloud, player, robot, user, session_id)


async def test_disconnect_notifies_every_member_and_stops_the_player(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, session_id = await scripted_session(cloud, robot, user)
    await user.send(DisconnectRobot(req_id="bye", session_id=session_id))
    for member in (robot, player, user):
        await closed_with(member, CloseReason.USER_REQUESTED)
    reply = await user.expect(Disconnected)  # after the notice, so the user is never surprised
    assert (reply.req_id, reply.session_id) == ("bye", session_id)
    await nothing_left_behind(cloud)
    assert cloud.launcher.handles[0].stop_calls == 1
    await asyncio.wait_for(player.closed.wait(), 2.0)
    assert await robot_state(cloud, user) == ("online", False, None)

    # The same members can start over.
    cloud.claimed_players = len(cloud.launcher.specs)
    await scripted_session(cloud, robot, user, req_id="connect-2")
    assert await robot_state(cloud, user) == ("online", True, "alice")


# -------------------------------------------------------------------------------- refusals


async def test_connecting_to_an_unknown_robot_is_refused(cloud: InProcessCloud) -> None:
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id="ghost"))
    error = await failed_with(user, ErrorCode.ROBOT_NOT_FOUND)
    assert "ghost" in error.message
    assert cloud.launcher.specs == []


async def test_connecting_to_an_offline_robot_is_refused(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await robot.close()
    await eventually(lambda: not cloud.server.registry.get(ROBOT_ID).online, what="offline")
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await failed_with(user, ErrorCode.ROBOT_OFFLINE)
    assert cloud.launcher.specs == []


async def test_a_busy_robot_and_a_busy_user_are_refused(cloud: InProcessCloud) -> None:
    robot, alice = await scripted_robot(cloud), await scripted_user(cloud, "alice")
    await scripted_robot(cloud, "jetbot-02", instance="instance-2")
    await scripted_session(cloud, robot, alice)

    bob = await scripted_user(cloud, "bob")
    await bob.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    error = await failed_with(bob, ErrorCode.ROBOT_BUSY)
    assert "alice" in error.message

    await alice.send(ConnectRobot(req_id="connect-9", robot_id="jetbot-02"))
    await failed_with(alice, ErrorCode.USER_BUSY, "connect-9")
    assert len(cloud.launcher.specs) == 1  # neither refusal started a Player


async def test_two_users_racing_for_one_robot_get_exactly_one_session(
    cloud: InProcessCloud,
) -> None:
    await scripted_robot(cloud)
    alice, bob = await scripted_user(cloud, "alice"), await scripted_user(cloud, "bob")
    await asyncio.gather(
        alice.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID)),
        bob.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID)),
    )
    await scripted_player(cloud)
    await asyncio.sleep(QUIET)
    replies = [peer.pending() for peer in (alice, bob)]
    errors = [m for pending in replies for m in pending if isinstance(m, Error)]
    assert [error.code for error in errors] == [ErrorCode.ROBOT_BUSY.value]
    assert len(cloud.launcher.specs) == 1


async def test_sessions_beyond_the_limit_are_refused() -> None:
    async with InProcessCloud(fast_cloud_config(max_sessions=1, **PATIENT)) as cloud:
        first = await scripted_robot(cloud, "jetbot-01", instance="instance-1")
        await scripted_robot(cloud, "jetbot-02", instance="instance-2")
        alice, bob = await scripted_user(cloud, "alice"), await scripted_user(cloud, "bob")
        _, session_id = await scripted_session(cloud, first, alice)
        await bob.send(ConnectRobot(req_id="connect-1", robot_id="jetbot-02"))
        await failed_with(bob, ErrorCode.CAPACITY_EXCEEDED)
        # A finished session frees the slot once its Player is really gone.
        await alice.send(DisconnectRobot(req_id="bye", session_id=session_id))
        await closed_with(alice, CloseReason.USER_REQUESTED)
        await eventually(lambda: cloud.server.sessions.capacity_in_use == 0, what="slot freed")
        await bob.send(ConnectRobot(req_id="connect-2", robot_id="jetbot-02"))
        await eventually(lambda: len(cloud.launcher.specs) == 2, what="second launch")


async def test_only_the_owner_can_disconnect_and_only_an_active_session(
    cloud: InProcessCloud,
) -> None:
    robot, alice = await scripted_robot(cloud), await scripted_user(cloud, "alice")
    mallory = await scripted_user(cloud, "mallory")
    await alice.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)

    await alice.send(DisconnectRobot(req_id="early", session_id=spec.session_id))
    await player.expect(SessionOffer)
    error = await alice.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "early")

    for session_id in (spec.session_id, "no-such-session"):
        await mallory.send(DisconnectRobot(req_id="steal", session_id=session_id))
        error = await mallory.expect(Error)
        assert (error.code, error.req_id) == (ErrorCode.SESSION_NOT_FOUND.value, "steal")
    assert len(cloud.server.sessions) == 1
    assert robot.pending() == []


# --------------------------------------------------------------------------- setup failures


async def test_player_spawn_failure_is_reported_and_leaves_nothing_behind(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    cloud.launcher.fail_to_start = True
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
    assert "simulated spawn failure" in error.message
    await nothing_left_behind(cloud)
    await asyncio.sleep(QUIET)
    assert robot.pending() == []  # the robot was never bothered
    assert await robot_state(cloud, user) == ("online", False, None)


async def test_a_player_that_exits_at_once_fails_the_setup(cloud: InProcessCloud) -> None:
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    cloud.launcher.exit_code = 1
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
    assert "exited with code 1" in error.message
    await nothing_left_behind(cloud)


async def test_a_player_that_never_connects_is_stopped_after_the_start_timeout() -> None:
    config = fast_cloud_config(player_start_timeout=0.15, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
        assert "did not connect" in error.message
        await nothing_left_behind(cloud)
        assert cloud.launcher.handles[0].stop_calls == 1


async def test_a_player_that_connects_and_then_stalls_fails_the_setup() -> None:
    config = fast_cloud_config(player_start_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, _ = await scripted_player(cloud)
        await player.expect(SessionOffer)  # and it never reports its pub/sub server
        error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
        assert "pub/sub server" in error.message
        await closed_with(player, CloseReason.SETUP_FAILED)
        await nothing_left_behind(cloud)


async def test_the_player_token_is_checked_and_works_once() -> None:
    config = fast_cloud_config(player_start_timeout=0.3, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        await eventually(lambda: len(cloud.launcher.specs) == 1, what="launch")
        spec = cloud.launcher.specs[0]

        impostor = await cloud.scripted()
        await impostor.send(
            PlayerHello(session_id=spec.session_id, token="guessed", public_key="evil-key")
        )
        assert (await impostor.expect(Error)).code == ErrorCode.UNAUTHORIZED.value
        await asyncio.wait_for(impostor.closed.wait(), 2.0)

        player, _ = await scripted_player(cloud)
        offer = await player.expect(SessionOffer)  # the real one is admitted
        assert offer.session_id == spec.session_id

        replay = await cloud.scripted()
        await replay.send(
            PlayerHello(session_id=spec.session_id, token=spec.token, public_key="evil-key")
        )
        assert (await replay.expect(Error)).code == ErrorCode.UNAUTHORIZED.value


async def test_a_member_that_never_answers_times_the_setup_out() -> None:
    config = fast_cloud_config(session_setup_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, spec = await scripted_player(cloud)
        await player.expect(SessionOffer)
        await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
        await user.expect(SessionOffer)
        await user.send(SessionReady(session_id=spec.session_id, endpoint=USER_ENDPOINT))
        await robot.expect(SessionOffer)  # the robot stays silent

        notice = await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.SESSION_SETUP_TIMEOUT)
        assert "robot did not start a node" in error.message
        assert notice.detail == error.message
        await closed_with(robot, CloseReason.SETUP_FAILED)
        await closed_with(player, CloseReason.SETUP_FAILED)
        await nothing_left_behind(cloud)


async def test_a_mesh_that_never_verifies_times_the_setup_out() -> None:
    config = fast_cloud_config(session_setup_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, spec = await scripted_player(cloud)
        session_id = spec.session_id
        await player.expect(SessionOffer)
        await player.send(SessionReady(session_id=session_id, endpoint=PLAYER_ENDPOINT))
        for member, endpoint in ((robot, ROBOT_ENDPOINT), (user, USER_ENDPOINT)):
            await member.expect(SessionOffer)
            await member.send(SessionReady(session_id=session_id, endpoint=endpoint))
        for member in (player, robot, user):
            await member.expect(SessionPeers)
        await player.send(MeshReady(session_id=session_id))  # robot and user never verify
        await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.SESSION_SETUP_TIMEOUT)
        assert "robot and user did not verify the mesh" in error.message
        await nothing_left_behind(cloud)


async def test_a_member_reporting_failure_aborts_the_setup(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await robot.send(SessionFailed(session_id=spec.session_id, reason="port range exhausted"))
    await user.expect(SessionOffer)
    await closed_with(user, CloseReason.SETUP_FAILED)
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "robot" in error.message
    assert "port range exhausted" in error.message
    await nothing_left_behind(cloud)


async def test_a_player_reporting_failure_is_a_spawn_failure(cloud: InProcessCloud) -> None:
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionFailed(session_id=spec.session_id, reason="cannot bind"))
    error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
    assert "cannot bind" in error.message
    await nothing_left_behind(cloud)


@pytest.mark.parametrize(
    "endpoint",
    ["udp://10.0.0.1:5001", "tcp://0.0.0.0:5001", "tcp://10.0.0.1:0", "tcp://[::1]:5001", "x"],
)
async def test_an_unusable_endpoint_aborts_the_setup(cloud: InProcessCloud, endpoint: str) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await robot.send(SessionReady(session_id=spec.session_id, endpoint=endpoint))
    await user.expect(SessionOffer)
    await closed_with(user, CloseReason.SETUP_FAILED)
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "invalid endpoint" in error.message
    await nothing_left_behind(cloud)


async def test_a_robot_dropping_out_during_setup_is_reported_as_offline(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, _ = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await robot.close()
    await failed_with(user, ErrorCode.ROBOT_OFFLINE)
    await closed_with(player, CloseReason.SETUP_FAILED)
    await nothing_left_behind(cloud)
    assert await robot_state(cloud, user) == ("offline", False, None)


async def test_a_user_dropping_out_during_setup_releases_the_robot(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await user.close()
    await closed_with(robot, CloseReason.SETUP_FAILED)
    await closed_with(player, CloseReason.SETUP_FAILED)
    await nothing_left_behind(cloud)


# ------------------------------------------------------------------- failures while active


async def test_a_user_dropping_out_closes_the_session_for_the_others(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await user.close()
    await closed_with(robot, CloseReason.USER_DISCONNECTED)
    await closed_with(player, CloseReason.USER_DISCONNECTED)
    await nothing_left_behind(cloud)


async def test_a_robot_dropping_out_closes_the_session_for_the_others(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await robot.close()
    await closed_with(user, CloseReason.ROBOT_DISCONNECTED)
    await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
    await nothing_left_behind(cloud)
    assert await robot_state(cloud, user) == ("offline", False, None)


async def test_missed_heartbeats_close_the_session_and_the_dead_connection() -> None:
    async with InProcessCloud(fast_cloud_config(heartbeat_timeout=0.4)) as cloud:
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        player, _ = await scripted_session(cloud, robot, user)
        # The scripted robot sends no heartbeat at all, like a robot behind a dead link.
        notice = await closed_with(user, CloseReason.ROBOT_HEARTBEAT_TIMEOUT)
        assert "heartbeat" in notice.detail
        await closed_with(player, CloseReason.ROBOT_HEARTBEAT_TIMEOUT)
        await closed_with(robot, CloseReason.ROBOT_HEARTBEAT_TIMEOUT)
        await asyncio.wait_for(robot.closed.wait(), 2.0)
        await nothing_left_behind(cloud)


async def test_a_dying_player_closes_the_session(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await scripted_session(cloud, robot, user)
    cloud.launcher.handles[0].kill()
    notice = await closed_with(user, CloseReason.PLAYER_EXITED)
    assert "exited with code" in notice.detail
    await closed_with(robot, CloseReason.PLAYER_EXITED)
    await nothing_left_behind(cloud)
    assert await robot_state(cloud, user) == ("online", False, None)


async def test_a_player_losing_its_control_link_closes_the_session(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await player.close()
    await closed_with(user, CloseReason.PLAYER_EXITED)
    await closed_with(robot, CloseReason.PLAYER_EXITED)
    await nothing_left_behind(cloud)


async def test_a_robot_that_registers_again_orphans_its_old_session(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    # The robot process lost its link and reconnected before the cloud noticed.
    again = await cloud.scripted()
    await again.send(Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY))
    await closed_with(user, CloseReason.ROBOT_DISCONNECTED)
    await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
    await again.expect(Registered)
    await asyncio.wait_for(robot.closed.wait(), 2.0)
    assert await robot_state(cloud, user) == ("online", False, None)


async def test_a_late_failure_report_does_not_close_an_active_session(
    cloud: InProcessCloud,
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    _, session_id = await scripted_session(cloud, robot, user)
    await robot.send(SessionFailed(session_id=session_id, reason="lost user before activation"))
    await robot.send(MeshReady(session_id="some-other-session"))  # stale, ignored
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    assert await robot_state(cloud, user) == ("online", True, "alice")


async def test_shutdown_tells_every_member_and_stops_every_player(cloud: InProcessCloud) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await cloud.server.close()
    for member in (robot, user, player):
        await closed_with(member, CloseReason.SERVER_SHUTDOWN)
        await asyncio.wait_for(member.closed.wait(), 2.0)
    assert cloud.launcher.running == 0
    assert len(cloud.server.sessions) == 0


async def test_shutdown_during_setup_answers_the_pending_request(cloud: InProcessCloud) -> None:
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, _ = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await cloud.server.close()
    await closed_with(player, CloseReason.SETUP_FAILED)
    await failed_with(user, ErrorCode.SERVER_SHUTDOWN)
    assert cloud.launcher.running == 0


# ------------------------------------------------------------------ notices that do not go out


async def test_a_robot_that_misses_session_active_fails_the_connect_and_a_retry_works() -> None:
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        robot, robot_link = await stalling_robot(cloud)
        user = await scripted_user(cloud)
        robot_link.hold_on = SessionActive
        player, _ = await scripted_mesh(cloud, robot, user)

        # The reply to the user waits for the robot's copy, which never goes out.
        await player.expect(SessionActive)
        notice = await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
        assert error.message == notice.detail == "the robot is unreachable"
        await closed_with(robot, CloseReason.SETUP_FAILED)
        await closed_with(player, CloseReason.SETUP_FAILED)
        assert robot_link.abandoned == 1
        await nothing_left_behind(cloud)

        # The robot heard the end, so it keeps its connection and takes the next session.
        robot_link.hold_on = None
        await scripted_session(cloud, robot, user, req_id="connect-2")


async def test_a_user_that_misses_session_active_ends_the_session_and_a_retry_works() -> None:
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        robot = await scripted_robot(cloud)
        user, user_link = await stalling_user(cloud)
        user_link.hold_on = SessionActive
        player, _ = await scripted_mesh(cloud, robot, user)

        # Robot and Player are told first. Without the reply the operator knows nothing of
        # the session, so it ends at once and the robot is free.
        for member in (robot, player):
            await member.expect(SessionActive)
            notice = await closed_with(member, CloseReason.SETUP_FAILED)
            assert notice.detail == "the user is unreachable"
        await closed_with(user, CloseReason.SETUP_FAILED)
        await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
        assert user_link.abandoned == 1
        await nothing_left_behind(cloud)

        user_link.hold_on = None
        await scripted_session(cloud, robot, user, req_id="connect-2")


async def test_members_that_miss_session_closed_lose_that_connection_and_no_other() -> None:
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        robot, robot_link = await stalling_robot(cloud)
        user, user_link = await stalling_user(cloud)
        player, _ = await scripted_session(cloud, robot, user)
        robot_link.hold_on = user_link.hold_on = SessionClosed

        # The robot process registers again, which ends its old session and retires its old
        # connection in any case. The notices to that connection and to the user hang until
        # the cloud service gives up on them, and then the user loses its connection too.
        again = await scripted_robot(cloud)
        await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
        await asyncio.wait_for(user.closed.wait(), GENEROUS)
        await asyncio.wait_for(robot.closed.wait(), GENEROUS)
        assert (robot_link.abandoned, user_link.abandoned) == (1, 1)
        await nothing_left_behind(cloud)

        # The old robot connection was closed after the robot registered again. The robot
        # keeps its new one.
        await again.send(Heartbeat(seq=1))
        await again.expect(HeartbeatAck)
        bob = await scripted_user(cloud, "bob")
        await scripted_session(cloud, again, bob, req_id="connect-2")


async def test_a_failed_notice_closes_the_connection_unless_a_newer_session_holds_it() -> None:
    # The first notice must still be held when bob takes the robot, hence the longer timeout.
    async with InProcessCloud(fast_cloud_config(member_send_timeout=1.0, **PATIENT)) as cloud:
        robot, robot_link = await stalling_robot(cloud)
        alice, bob = await scripted_user(cloud, "alice"), await scripted_user(cloud, "bob")
        _, first = await scripted_session(cloud, robot, alice)
        robot_link.hold_on = SessionClosed
        await alice.send(DisconnectRobot(req_id="bye", session_id=first))
        await closed_with(alice, CloseReason.USER_REQUESTED)
        await robot_link.holding.wait()

        # Bob takes the robot on the same connection before the first notice fails. That
        # failure leaves the connection and bob's session alone.
        _, second = await scripted_session(cloud, robot, bob, req_id="connect-2")
        await alice.expect(Disconnected)  # sent once the cloud service gave up on the notice
        assert robot_link.abandoned == 1
        await robot.send(Heartbeat(seq=1))
        await robot.expect(HeartbeatAck)
        assert bob.pending() == []

        # The notice of bob's session is lost as well, and no newer session holds the
        # connection now, so the cloud service closes it.
        robot_link.hold_on, robot_link.fail_on = None, SessionClosed
        await bob.send(DisconnectRobot(req_id="bye", session_id=second))
        await closed_with(bob, CloseReason.USER_REQUESTED)
        await asyncio.wait_for(robot.closed.wait(), GENEROUS)
        await nothing_left_behind(cloud)


# ---------------------------------------------------- shutdown and interrupted setups


async def test_a_cancelled_setup_still_closes_its_session(cloud: InProcessCloud) -> None:
    # asyncio.run cancels every task when the interpreter is interrupted, on Python 3.10
    # at the first Ctrl+C. The shutdown that follows waits for the session to close.
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    session = cloud.server.sessions.get(spec.session_id)
    assert session is not None
    assert session.setup is not None

    session.setup.cancel()
    await asyncio.wait_for(
        cloud.server.sessions.end(spec.session_id, CloseReason.SERVER_SHUTDOWN), 2.0
    )
    assert session.closed.is_set()
    await closed_with(player, CloseReason.SERVER_SHUTDOWN)
    assert robot.pending() == []  # the robot never got an offer, so it is told nothing
    await nothing_left_behind(cloud)


async def test_a_setup_cancelled_before_its_first_step_is_closed_by_whoever_ends_it(
    cloud: InProcessCloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    manager = cloud.server.sessions
    started = []
    original = manager.start

    def start_then_cancel(*args: object) -> object:
        session = original(*args)  # type: ignore[arg-type]
        session.setup.cancel()  # the interrupt arrives before the task ran at all
        started.append(session)
        return session

    monkeypatch.setattr(manager, "start", start_then_cancel)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await eventually(lambda: bool(started), what="session started")
    [session] = started
    await asyncio.wait_for(manager.end(session.session_id, CloseReason.SERVER_SHUTDOWN), 2.0)
    assert session.closed.is_set()
    assert cloud.launcher.specs == []  # the setup never got as far as the Player
    await nothing_left_behind(cloud)


async def test_no_session_starts_while_the_server_is_stopping(cloud: InProcessCloud) -> None:
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await cloud.server.sessions.shutdown()
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await failed_with(user, ErrorCode.SERVER_SHUTDOWN)
    assert cloud.launcher.specs == []  # a Player launched now would have nobody to stop it


async def test_a_failing_session_does_not_wait_for_a_slow_player_launch() -> None:
    # Ten times the timeout of ``expect``: only an interrupted launch passes this test.
    config = fast_cloud_config(player_start_timeout=30.0, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.start_gate = asyncio.Event()  # never set: the process is still starting
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        await eventually(lambda: len(cloud.launcher.specs) == 1, what="player launch")

        await robot.close()
        await failed_with(user, ErrorCode.ROBOT_OFFLINE)
        assert cloud.launcher.abandoned_launches == 1  # the launcher was told to give up
        assert len(cloud.server.sessions) == 0


async def test_a_player_that_started_while_the_session_failed_is_still_stopped() -> None:
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        cloud.launcher.silent = True
        gate = cloud.launcher.start_gate = asyncio.Event()
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        await eventually(lambda: len(cloud.launcher.specs) == 1, what="player launch")

        # Both happen before the setup task runs again: the launch succeeds, the robot leaves.
        gate.set()
        await robot.close()
        await failed_with(user, ErrorCode.ROBOT_OFFLINE)
        await eventually(lambda: len(cloud.launcher.handles) == 1, what="player handle")
        await nothing_left_behind(cloud)
        assert cloud.launcher.handles[0].stop_calls == 1


async def test_a_player_that_started_in_the_turn_the_setup_is_cancelled_is_still_stopped(
    cloud: InProcessCloud,
) -> None:
    gate = cloud.launcher.start_gate = asyncio.Event()
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await eventually(lambda: len(cloud.launcher.specs) == 1, what="player launch")
    session = cloud.server.sessions.get(cloud.launcher.specs[0].session_id)
    assert session is not None
    assert session.setup is not None

    # The launch finishes and the cancellation arrives in the same turn of the loop.
    gate.set()
    session.setup.cancel()
    await asyncio.gather(session.setup, return_exceptions=True)
    await asyncio.wait_for(session.closed.wait(), 2.0)
    assert session.player is cloud.launcher.handles[0]
    await nothing_left_behind(cloud)
    assert cloud.launcher.handles[0].stop_calls == 1


# ------------------------------------------------------------ what members may tell peers


async def test_a_remote_member_cannot_point_its_peers_at_their_own_loopback(
    cloud: InProcessCloud,
) -> None:
    robot = await scripted_robot(cloud, remote=True)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    # With a robot on another machine, the Player needs a routable address as well. A
    # loopback one would be refused (test_cloud_endpoints.py).
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    await robot.send(SessionReady(session_id=spec.session_id, endpoint="tcp://127.0.0.1:22"))
    await user.expect(SessionOffer)
    await closed_with(user, CloseReason.SETUP_FAILED)
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "the robot advertised 'tcp://127.0.0.1:22'" in error.message
    assert "reachable only on the robot's own host" in error.message
    await nothing_left_behind(cloud)


async def test_a_failure_reason_from_a_member_is_bounded_and_stays_on_one_line(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    forged = "boom\n00:00:00 INFO [cloud] robot evil registered \x1b[2J" + "x" * 5000
    await robot.send(SessionFailed(session_id=spec.session_id, reason=forged))
    await user.expect(SessionOffer)
    notice = await closed_with(user, CloseReason.SETUP_FAILED)
    assert "\n" not in notice.detail
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "\n" not in error.message
    assert "\x1b" not in error.message
    assert len(error.message) < 400
    assert "boom" in error.message


async def test_the_token_of_a_player_never_shows_up_in_a_repr() -> None:
    failure = asyncio.get_running_loop().create_future()
    session = Session("0123456789abcdef", ROBOT_ID, "alice", "one-time-token", 0.0, failure)
    assert "one-time-token" not in repr(session)
    assert "0123456789abcdef" in repr(session)
