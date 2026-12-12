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
    """A running in memory cloud service with a long heartbeat timeout.

    Its launcher starts no real Player, so each test plays the Player by hand.
    """
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        cloud.launcher.silent = True  # the tests play the Player themselves
        yield cloud


async def robot_state(cloud: InProcessCloud, user: ScriptedPeer) -> tuple[str, bool, str | None]:
    """The status, busy flag and operator of the one robot, as the cloud service lists them to
    ``user``.
    """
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
    # Robot and user are each offered the session. An offer names the two other members, with their
    # keys and the endpoints known so far.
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
    # All three offers carry the same timings from the cloud service settings.
    config = cloud.config
    for sent in (player_offer, robot_offer, user_offer):
        assert (sent.status_interval, sent.handshake_interval, sent.peer_timeout) == (
            config.status_interval,
            config.handshake_interval,
            config.peer_timeout,
        )
        assert sent.command_ttl == config.command_ttl
    # The robot reports its endpoint first. The Player hears nothing until the user has reported
    # too, and then both endpoints go out together.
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
    # Player and robot report a verified mesh. The user has not, so the user is not yet told that
    # the session is active.
    await player.send(MeshReady(session_id=session_id))
    await robot.send(MeshReady(session_id=session_id))
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    # The user reports last, which activates the session. Only the user's copy of the notice carries
    # the id of the connect request.
    await user.send(MeshReady(session_id=session_id))
    active = await user.expect(SessionActive)
    assert (active.session_id, active.req_id) == (session_id, "connect-1")
    # The robot and the Player get their copies without a request id.
    assert (await robot.expect(SessionActive)).req_id is None
    assert (await player.expect(SessionActive)).req_id is None
    assert await robot_state(cloud, user) == ("online", True, "alice")


async def test_the_handshake_runs_in_the_order_the_brief_asks_for(cloud: InProcessCloud) -> None:
    """The session handshake runs in four ordered steps: the Player offer, the offers to robot and
    user, the exchange of endpoints, and the activation.
    """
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
    """A disconnect closes the session for robot, Player and user, stops the Player once and frees
    the robot, so the same members can start a new session.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, session_id = await scripted_session(cloud, robot, user)
    # The user asks to disconnect. Every member is told that the session closed at the user's
    # request.
    await user.send(DisconnectRobot(req_id="bye", session_id=session_id))
    for member in (robot, player, user):
        await closed_with(member, CloseReason.USER_REQUESTED)
    reply = await user.expect(Disconnected)  # after the notice, so the user is never surprised
    assert (reply.req_id, reply.session_id) == ("bye", session_id)
    # The Player is stopped once, its control link is closed, and the robot is free again.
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
    """A connect request for a robot id that nobody registered is refused with ``ROBOT_NOT_FOUND``
    and starts no Player.
    """
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id="ghost"))
    error = await failed_with(user, ErrorCode.ROBOT_NOT_FOUND)
    assert "ghost" in error.message
    assert cloud.launcher.specs == []


async def test_connecting_to_an_offline_robot_is_refused(cloud: InProcessCloud) -> None:
    """A connect request for a robot whose connection dropped is refused with ``ROBOT_OFFLINE`` and
    starts no Player.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await robot.close()
    await eventually(lambda: not cloud.server.registry.get(ROBOT_ID).online, what="offline")
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await failed_with(user, ErrorCode.ROBOT_OFFLINE)
    assert cloud.launcher.specs == []


async def test_a_busy_robot_and_a_busy_user_are_refused(cloud: InProcessCloud) -> None:
    """A second user is refused a robot that already has an operator, and a user who already has a
    session is refused another robot. Neither refusal starts a Player.
    """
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
    """When two users ask for the same robot at the same moment, one gets the session and the other
    gets ``ROBOT_BUSY``.
    """
    await scripted_robot(cloud)
    alice, bob = await scripted_user(cloud, "alice"), await scripted_user(cloud, "bob")
    # Both users ask for the robot at the same moment.
    await asyncio.gather(
        alice.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID)),
        bob.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID)),
    )
    # Play the one Player that gets launched, then give any late reply time to arrive.
    await scripted_player(cloud)
    await asyncio.sleep(QUIET)
    # Exactly one of the two users got a ``ROBOT_BUSY`` error, and only one Player was launched.
    replies = [peer.pending() for peer in (alice, bob)]
    errors = [m for pending in replies for m in pending if isinstance(m, Error)]
    assert [error.code for error in errors] == [ErrorCode.ROBOT_BUSY.value]
    assert len(cloud.launcher.specs) == 1


async def test_sessions_beyond_the_limit_are_refused() -> None:
    """Once ``max_sessions`` sessions exist, another connect is refused with ``CAPACITY_EXCEEDED``.

    The slot comes back when the first session has ended and its Player is gone.
    """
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
    """Only the user who owns a session can disconnect it, and only after its setup is done.

    A session of somebody else and an unknown session id get the same ``SESSION_NOT_FOUND`` answer.
    """
    robot, alice = await scripted_robot(cloud), await scripted_user(cloud, "alice")
    mallory = await scripted_user(cloud, "mallory")
    # Alice asks for the robot and the Player joins, so the session is still in setup.
    await alice.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)

    # Alice tries to disconnect while the session is still being set up. The cloud service answers
    # ``BAD_REQUEST``.
    await alice.send(DisconnectRobot(req_id="early", session_id=spec.session_id))
    await player.expect(SessionOffer)
    error = await alice.expect(Error)
    assert (error.code, error.req_id) == (ErrorCode.BAD_REQUEST.value, "early")

    # Mallory tries to disconnect alice's session and a session that does not exist. Both get the
    # same ``SESSION_NOT_FOUND`` answer, and alice's session survives.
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
    """A Player that cannot be launched fails the connect with ``PLAYER_SPAWN_FAILED``.

    No session is left and the robot is never contacted.
    """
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
    """A Player process that exits at once fails the setup, and the error names its exit code."""
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    cloud.launcher.exit_code = 1
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
    assert "exited with code 1" in error.message
    await nothing_left_behind(cloud)


async def test_a_player_that_never_connects_is_stopped_after_the_start_timeout() -> None:
    """A Player that never contacts the cloud service within ``player_start_timeout`` fails the
    setup and is stopped.
    """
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
    """A Player that connects but never reports its pub/sub server fails the setup with
    ``PLAYER_SPAWN_FAILED``, and the Player is told that the session closed with ``SETUP_FAILED``.
    """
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
    """A Player joins only with the one time token of its session.

    A guessed token is refused, and so is a token that was already used.
    """
    config = fast_cloud_config(player_start_timeout=0.3, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        # Alice asks for the robot, and the cloud service launches a Player with a one time token.
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        await eventually(lambda: len(cloud.launcher.specs) == 1, what="launch")
        spec = cloud.launcher.specs[0]

        # An impostor says hello with a guessed token. It gets ``UNAUTHORIZED`` and its connection
        # is closed.
        impostor = await cloud.scripted()
        await impostor.send(
            PlayerHello(session_id=spec.session_id, token="guessed", public_key="evil-key")
        )
        assert (await impostor.expect(Error)).code == ErrorCode.UNAUTHORIZED.value
        await asyncio.wait_for(impostor.closed.wait(), 2.0)

        # The real Player, with the real token, is still admitted.
        player, _ = await scripted_player(cloud)
        offer = await player.expect(SessionOffer)  # the real one is admitted
        assert offer.session_id == spec.session_id

        # A second hello that replays the real token is refused too, because the token works once.
        replay = await cloud.scripted()
        await replay.send(
            PlayerHello(session_id=spec.session_id, token=spec.token, public_key="evil-key")
        )
        assert (await replay.expect(Error)).code == ErrorCode.UNAUTHORIZED.value


async def test_a_member_that_never_answers_times_the_setup_out() -> None:
    """If the robot never answers its offer, the setup times out and every member is told that the
    session closed.
    """
    config = fast_cloud_config(session_setup_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        # Alice asks for the robot. The Player joins and reports its endpoint.
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, spec = await scripted_player(cloud)
        await player.expect(SessionOffer)
        await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
        # The user gets its offer and reports its endpoint. The robot gets its offer and says
        # nothing.
        await user.expect(SessionOffer)
        await user.send(SessionReady(session_id=spec.session_id, endpoint=USER_ENDPOINT))
        await robot.expect(SessionOffer)  # the robot stays silent

        # The setup times out. Everyone is told that the session closed, and the user also gets an
        # error that names the robot.
        notice = await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.SESSION_SETUP_TIMEOUT)
        assert "robot did not start a node" in error.message
        assert notice.detail == error.message
        await closed_with(robot, CloseReason.SETUP_FAILED)
        await closed_with(player, CloseReason.SETUP_FAILED)
        await nothing_left_behind(cloud)


async def test_a_mesh_that_never_verifies_times_the_setup_out() -> None:
    """If robot and user never report a verified mesh, the setup times out and the error names the
    members that were late.
    """
    config = fast_cloud_config(session_setup_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        # Alice asks for the robot and the Player reports its endpoint.
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, spec = await scripted_player(cloud)
        session_id = spec.session_id
        await player.expect(SessionOffer)
        await player.send(SessionReady(session_id=session_id, endpoint=PLAYER_ENDPOINT))
        # Robot and user report their endpoints too.
        for member, endpoint in ((robot, ROBOT_ENDPOINT), (user, USER_ENDPOINT)):
            await member.expect(SessionOffer)
            await member.send(SessionReady(session_id=session_id, endpoint=endpoint))
        # Every member is told the endpoints of its peers.
        for member in (player, robot, user):
            await member.expect(SessionPeers)
        # Only the Player verifies the mesh. Robot and user stay silent, so the setup times out and
        # the error names them.
        await player.send(MeshReady(session_id=session_id))  # robot and user never verify
        await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.SESSION_SETUP_TIMEOUT)
        assert "robot and user did not verify the mesh" in error.message
        await nothing_left_behind(cloud)


async def test_a_member_reporting_failure_aborts_the_setup(cloud: InProcessCloud) -> None:
    """A member that reports ``SessionFailed`` during setup aborts the session.

    The user is told which member failed and why.
    """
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
    """A Player that reports a failure before it is ready counts as a spawn failure."""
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
    """An endpoint that peers cannot dial, such as a wrong transport, a wildcard address or port 0,
    aborts the setup.
    """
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
    """A robot that drops its connection during setup fails the connect with ``ROBOT_OFFLINE``,
    closes the Player and shows as offline.
    """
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
    """A user that drops its connection during setup ends the session for robot and Player, and the
    robot is free again.
    """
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
    """When the user drops out of an active session, robot and Player are told ``USER_DISCONNECTED``
    and nothing is left behind.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await user.close()
    await closed_with(robot, CloseReason.USER_DISCONNECTED)
    await closed_with(player, CloseReason.USER_DISCONNECTED)
    await nothing_left_behind(cloud)


async def test_a_robot_dropping_out_closes_the_session_for_the_others(
    cloud: InProcessCloud,
) -> None:
    """When the robot drops out of an active session, user and Player are told
    ``ROBOT_DISCONNECTED`` and the robot shows as offline.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await robot.close()
    await closed_with(user, CloseReason.ROBOT_DISCONNECTED)
    await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
    await nothing_left_behind(cloud)
    assert await robot_state(cloud, user) == ("offline", False, None)


async def test_missed_heartbeats_close_the_session_and_the_dead_connection() -> None:
    """A robot that sends no heartbeat within the timeout loses its session for everyone, and the
    cloud service closes its dead connection too.
    """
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
    """A Player process that dies ends the session with ``PLAYER_EXITED``, and the robot stays
    online and free.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    await scripted_session(cloud, robot, user)
    cloud.launcher.handles[0].kill()
    notice = await closed_with(user, CloseReason.PLAYER_EXITED)
    assert "exited with code" in notice.detail
    await closed_with(robot, CloseReason.PLAYER_EXITED)
    await nothing_left_behind(cloud)
    assert await robot_state(cloud, user) == ("online", False, None)


async def test_a_player_losing_its_control_link_closes_the_session(cloud: InProcessCloud) -> None:
    """A Player whose control connection drops ends the session with ``PLAYER_EXITED``."""
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await player.close()
    await closed_with(user, CloseReason.PLAYER_EXITED)
    await closed_with(robot, CloseReason.PLAYER_EXITED)
    await nothing_left_behind(cloud)


async def test_a_robot_that_registers_again_orphans_its_old_session(cloud: InProcessCloud) -> None:
    """A robot that registers again on a new connection ends its old session, and the old connection
    is closed. The robot stays online and free.
    """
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
    """A failure report that arrives after the activation, or a mesh report for another session, is
    ignored and the session stays active.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    _, session_id = await scripted_session(cloud, robot, user)
    await robot.send(SessionFailed(session_id=session_id, reason="lost user before activation"))
    await robot.send(MeshReady(session_id="some-other-session"))  # stale, ignored
    await asyncio.sleep(QUIET)
    assert user.pending() == []
    assert await robot_state(cloud, user) == ("online", True, "alice")


async def test_shutdown_tells_every_member_and_stops_every_player(cloud: InProcessCloud) -> None:
    """Shutting the cloud service down tells every member that the session closed with
    ``SERVER_SHUTDOWN``, and stops every Player.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    player, _ = await scripted_session(cloud, robot, user)
    await cloud.server.close()
    for member in (robot, user, player):
        await closed_with(member, CloseReason.SERVER_SHUTDOWN)
        await asyncio.wait_for(member.closed.wait(), 2.0)
    assert cloud.launcher.running == 0
    assert len(cloud.server.sessions) == 0


async def test_shutdown_during_setup_answers_the_pending_request(cloud: InProcessCloud) -> None:
    """A shutdown during setup answers the pending connect request of the user with
    ``SERVER_SHUTDOWN`` and stops the Player.
    """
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
    """When the robot's copy of ``SessionActive`` stays held back until ``member_send_timeout`` runs
    out, the connect fails with ``PEER_SETUP_FAILED``. The robot keeps its connection and can take
    the next session.
    """
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        robot, robot_link = await stalling_robot(cloud)
        user = await scripted_user(cloud)
        # Hold back the robot's ``SessionActive`` notice, then walk the three members up to their
        # mesh reports.
        robot_link.hold_on = SessionActive
        player, _ = await scripted_mesh(cloud, robot, user)

        # The reply to the user waits for the robot's copy, which never goes out.
        await player.expect(SessionActive)
        notice = await closed_with(user, CloseReason.SETUP_FAILED)
        error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
        assert error.message == notice.detail == "the robot is unreachable"
        # The robot and the Player get the closing notice too. The held send was given up once.
        await closed_with(robot, CloseReason.SETUP_FAILED)
        await closed_with(player, CloseReason.SETUP_FAILED)
        assert robot_link.abandoned == 1
        await nothing_left_behind(cloud)

        # The robot heard the end, so it keeps its connection and takes the next session.
        robot_link.hold_on = None
        await scripted_session(cloud, robot, user, req_id="connect-2")


async def test_a_user_that_misses_session_active_ends_the_session_and_a_retry_works() -> None:
    """When the user's ``SessionActive`` reply stays held back until ``member_send_timeout`` runs
    out, the session ends, the robot is free, and a retry works.
    """
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        robot = await scripted_robot(cloud)
        user, user_link = await stalling_user(cloud)
        # Hold back the user's ``SessionActive`` reply.
        user_link.hold_on = SessionActive
        player, _ = await scripted_mesh(cloud, robot, user)

        # Robot and Player are told first. Without the reply the operator knows nothing of
        # the session, so it ends at once and the robot is free.
        for member in (robot, player):
            await member.expect(SessionActive)
            notice = await closed_with(member, CloseReason.SETUP_FAILED)
            assert notice.detail == "the user is unreachable"
        # The user's own connection gets the closure and an error too, and its held reply was given
        # up once.
        await closed_with(user, CloseReason.SETUP_FAILED)
        await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
        assert user_link.abandoned == 1
        await nothing_left_behind(cloud)

        # Release the hold. The same members can start a new session.
        user_link.hold_on = None
        await scripted_session(cloud, robot, user, req_id="connect-2")


async def test_members_that_miss_session_closed_lose_that_connection_and_no_other() -> None:
    """A member that never receives its ``SessionClosed`` notice loses the connection it had in that
    session. No other connection is closed.
    """
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES, **PATIENT)) as cloud:
        # The robot and the user each sit behind a link that can hold messages back.
        robot, robot_link = await stalling_robot(cloud)
        user, user_link = await stalling_user(cloud)
        player, _ = await scripted_session(cloud, robot, user)
        # From now on both links hold back the ``SessionClosed`` notice.
        robot_link.hold_on = user_link.hold_on = SessionClosed

        # The robot process registers again, which ends its old session and retires its old
        # connection in any case. The notices to that connection and to the user hang until
        # the cloud service gives up on them, and then the user loses its connection too.
        again = await scripted_robot(cloud)
        await closed_with(player, CloseReason.ROBOT_DISCONNECTED)
        await asyncio.wait_for(user.closed.wait(), GENEROUS)
        await asyncio.wait_for(robot.closed.wait(), GENEROUS)
        # Each held notice was given up once, and nothing is left behind.
        assert (robot_link.abandoned, user_link.abandoned) == (1, 1)
        await nothing_left_behind(cloud)

        # The old robot connection was closed after the robot registered again. The robot
        # keeps its new one.
        await again.send(Heartbeat(seq=1))
        await again.expect(HeartbeatAck)
        bob = await scripted_user(cloud, "bob")
        await scripted_session(cloud, again, bob, req_id="connect-2")


async def test_a_failed_notice_closes_the_connection_unless_a_newer_session_holds_it() -> None:
    """A connection whose closing notice failed is closed, unless a newer session already uses it.

    Then the connection and the new session stay.
    """
    # The first notice must still be held when bob takes the robot, hence the longer timeout.
    async with InProcessCloud(fast_cloud_config(member_send_timeout=1.0, **PATIENT)) as cloud:
        robot, robot_link = await stalling_robot(cloud)
        alice, bob = await scripted_user(cloud, "alice"), await scripted_user(cloud, "bob")
        # Alice has a session with the robot.
        _, first = await scripted_session(cloud, robot, alice)
        # Alice disconnects while the robot's link holds back the closing notice. Wait until the
        # hold begins.
        robot_link.hold_on = SessionClosed
        await alice.send(DisconnectRobot(req_id="bye", session_id=first))
        await closed_with(alice, CloseReason.USER_REQUESTED)
        await robot_link.holding.wait()

        # Bob takes the robot on the same connection before the first notice fails. That
        # failure leaves the connection and bob's session alone.
        _, second = await scripted_session(cloud, robot, bob, req_id="connect-2")
        await alice.expect(Disconnected)  # sent once the cloud service gave up on the notice
        assert robot_link.abandoned == 1
        # The robot's connection is still open, since it answers a heartbeat, and bob's session is
        # untouched.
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
    """A setup task that is cancelled still closes its session, so a shutdown that waits for the
    session does not hang.
    """
    # asyncio.run cancels every task when the interpreter is interrupted, on Python 3.10
    # at the first Ctrl+C. The shutdown that follows waits for the session to close.
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    # Alice asks for the robot and the Player joins, so the setup task is running.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    session = cloud.server.sessions.get(spec.session_id)
    assert session is not None
    assert session.setup is not None

    # Cancel the setup task, then end the session the way a shutdown does. The call must return.
    session.setup.cancel()
    await asyncio.wait_for(
        cloud.server.sessions.end(spec.session_id, CloseReason.SERVER_SHUTDOWN), 2.0
    )
    # The session is closed and the Player is told. The robot never got an offer, so it hears
    # nothing.
    assert session.closed.is_set()
    await closed_with(player, CloseReason.SERVER_SHUTDOWN)
    assert robot.pending() == []  # the robot never got an offer, so it is told nothing
    await nothing_left_behind(cloud)


async def test_a_setup_cancelled_before_its_first_step_is_closed_by_whoever_ends_it(
    cloud: InProcessCloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A setup that is cancelled before it ran its first step leaves the session open, and the call
    that ends the session closes it.
    """
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    # Wrap ``SessionManager.start`` so that it cancels the setup task right after creating it,
    # before that task ran at all.
    manager = cloud.server.sessions
    started = []
    original = manager.start

    def start_then_cancel(*args: object) -> object:
        """Start a session like ``SessionManager.start`` does, then cancel its setup task before it
        ran, and remember the session.
        """
        session = original(*args)  # type: ignore[arg-type]
        session.setup.cancel()  # the interrupt arrives before the task ran at all
        started.append(session)
        return session

    # Install the wrapper and let alice ask for the robot.
    monkeypatch.setattr(manager, "start", start_then_cancel)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await eventually(lambda: bool(started), what="session started")
    [session] = started
    # End the session the way a shutdown does. The call returns and the session is closed, although
    # its setup never ran.
    await asyncio.wait_for(manager.end(session.session_id, CloseReason.SERVER_SHUTDOWN), 2.0)
    assert session.closed.is_set()
    assert cloud.launcher.specs == []  # the setup never got as far as the Player
    await nothing_left_behind(cloud)


async def test_no_session_starts_while_the_server_is_stopping(cloud: InProcessCloud) -> None:
    """After the session manager began to shut down, a connect is refused with ``SERVER_SHUTDOWN``
    and no Player is launched.
    """
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await cloud.server.sessions.shutdown()
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await failed_with(user, ErrorCode.SERVER_SHUTDOWN)
    assert cloud.launcher.specs == []  # a Player launched now would have nobody to stop it


async def test_a_failing_session_does_not_wait_for_a_slow_player_launch() -> None:
    """A session that fails while its Player is still launching does not wait for the launch.

    The launch is abandoned.
    """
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
    """A Player whose launch finishes in the same moment the session fails is still stopped."""
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        cloud.launcher.silent = True
        # The launcher holds the Player launch at a gate that the test opens later.
        gate = cloud.launcher.start_gate = asyncio.Event()
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        await eventually(lambda: len(cloud.launcher.specs) == 1, what="player launch")

        # Both happen before the setup task runs again: the launch succeeds, the robot leaves.
        gate.set()
        await robot.close()
        await failed_with(user, ErrorCode.ROBOT_OFFLINE)
        # The launch had finished in the meantime. The teardown found the Player process and stopped
        # it exactly once.
        await eventually(lambda: len(cloud.launcher.handles) == 1, what="player handle")
        await nothing_left_behind(cloud)
        assert cloud.launcher.handles[0].stop_calls == 1


async def test_a_player_that_started_in_the_turn_the_setup_is_cancelled_is_still_stopped(
    cloud: InProcessCloud,
) -> None:
    """A Player whose launch finishes in the same turn of the event loop as the cancellation of the
    setup is still recorded and stopped.
    """
    # The launcher holds the Player launch at a gate that the test opens later.
    gate = cloud.launcher.start_gate = asyncio.Event()
    await scripted_robot(cloud)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    await eventually(lambda: len(cloud.launcher.specs) == 1, what="player launch")
    # Find the session whose setup waits for the launch.
    session = cloud.server.sessions.get(cloud.launcher.specs[0].session_id)
    assert session is not None
    assert session.setup is not None

    # The launch finishes and the cancellation arrives in the same turn of the loop.
    gate.set()
    session.setup.cancel()
    # Wait for the cancelled setup to end and for the session to close.
    await asyncio.gather(session.setup, return_exceptions=True)
    await asyncio.wait_for(session.closed.wait(), 2.0)
    # The session recorded the Player that was launched, and the teardown stopped it once.
    assert session.player is cloud.launcher.handles[0]
    await nothing_left_behind(cloud)
    assert cloud.launcher.handles[0].stop_calls == 1


# ------------------------------------------------------------ what members may tell peers


async def test_a_remote_member_cannot_point_its_peers_at_their_own_loopback(
    cloud: InProcessCloud,
) -> None:
    """A robot on another machine cannot advertise a loopback address, since its peers would dial
    their own host. The setup fails with an error that says so.
    """
    # The robot connects as if it ran on another machine.
    robot = await scripted_robot(cloud, remote=True)
    user = await scripted_user(cloud)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    # With a robot on another machine, the Player needs a routable address as well. A
    # loopback one would be refused (test_cloud_endpoints.py).
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    # The robot is offered the session and advertises an address that only works on its own host.
    await robot.expect(SessionOffer)
    await robot.send(SessionReady(session_id=spec.session_id, endpoint="tcp://127.0.0.1:22"))
    # The user gets its offer, then is told that the setup failed, and the error names the address
    # and the reason.
    await user.expect(SessionOffer)
    await closed_with(user, CloseReason.SETUP_FAILED)
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "the robot advertised 'tcp://127.0.0.1:22'" in error.message
    assert "reachable only on the robot's own host" in error.message
    await nothing_left_behind(cloud)


async def test_a_failure_reason_from_a_member_is_bounded_and_stays_on_one_line(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A failure reason sent by a member is cut to a safe length, and line breaks and control
    characters reach the user only as visible escape text.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    # Walk the session up to the point where the robot has its offer.
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
    await robot.expect(SessionOffer)
    # The robot reports a failure whose text holds a fake log line, a terminal escape code and 5000
    # more characters.
    forged = "boom\n00:00:00 INFO [cloud] robot evil registered \x1b[2J" + "x" * 5000
    await robot.send(SessionFailed(session_id=spec.session_id, reason=forged))
    # The user gets its offer. Its closing notice and error then carry a short, one line and clean
    # version of that text.
    await user.expect(SessionOffer)
    notice = await closed_with(user, CloseReason.SETUP_FAILED)
    assert "\n" not in notice.detail
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    assert "\n" not in error.message
    assert "\x1b" not in error.message
    assert len(error.message) < 400
    assert "boom" in error.message


async def test_the_token_of_a_player_never_shows_up_in_a_repr() -> None:
    """The ``repr`` of a ``Session`` hides the one time Player token, so a log line cannot leak it.

    It still shows the session id.
    """
    failure = asyncio.get_running_loop().create_future()
    session = Session("0123456789abcdef", ROBOT_ID, "alice", "one-time-token", 0.0, failure)
    assert "one-time-token" not in repr(session)
    assert "0123456789abcdef" in repr(session)
