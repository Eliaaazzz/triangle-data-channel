"""The endpoints that members report: when the report counts, and which addresses it may name.

A loopback or link local endpoint points whoever dials it at its own host. The cloud service
accepts one only when every member of the session connects from the cloud service's own host.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

import pytest

from cloud_service.sessions import SessionState
from common.errors import CloseReason, ErrorCode
from common.protocol import (
    ConnectRobot,
    MeshReady,
    PeerDescriptor,
    SessionActive,
    SessionFailed,
    SessionOffer,
    SessionPeers,
    SessionReady,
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
    closed_with,
    failed_with,
    fast_cloud_config,
    nothing_left_behind,
    scripted_player,
    scripted_robot,
    scripted_session,
    scripted_user,
)
from tests.unit.test_cloud_server import offered_members, out_of_order

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}
QUIET = 0.05  # long enough for a wrongly sent message to arrive
ROUTABLE = {Role.PLAYER: PLAYER_ENDPOINT, Role.ROBOT: ROBOT_ENDPOINT, Role.USER: USER_ENDPOINT}
ROLES = (Role.PLAYER, Role.ROBOT, Role.USER)  # the order in which the handshake asks them


@pytest.fixture
async def cloud() -> AsyncIterator[InProcessCloud]:
    """Scripted members play the Player too. Held sends outlast every wait of a test."""
    async with InProcessCloud(fast_cloud_config(member_send_timeout=5.0, **PATIENT)) as cloud:
        cloud.launcher.silent = True
        yield cloud


# ----------------------------------------------------------------- reports in the wrong state


async def test_a_ready_report_after_the_setup_is_ignored_with_a_warning(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``SessionReady`` that arrives after the setup is finished is ignored with a warning, and
    the active session keeps the endpoints it has.
    """
    # Connect a robot and a user and take them through the whole handshake, so the session is
    # active.
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    _, session_id = await scripted_session(cloud, robot, user)
    # The robot reports an endpoint again, long after the setup ended.
    await robot.send(SessionReady(session_id=session_id, endpoint="tcp://10.9.9.9:1"))
    await eventually(lambda: len(out_of_order(caplog)) == 1, what="one warning")
    line = out_of_order(caplog)[0]
    assert "session_ready" in line
    assert "the robot" in line
    assert "not in setup" in line

    # Wait a moment, then check that the late report changed nothing and the user heard nothing.
    await asyncio.sleep(QUIET)
    session = cloud.server.sessions.get(session_id)
    assert session is not None
    assert session.state is SessionState.ACTIVE
    assert session.members[Role.ROBOT].endpoint == ROBOT_ENDPOINT  # the report changed nothing
    assert user.pending() == []


async def test_a_second_ready_report_of_a_member_is_ignored_with_a_warning(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A member that sends ``SessionReady`` twice is ignored the second time with a warning, and the
    endpoint of its first report stands.
    """
    robot, user = await scripted_robot(cloud), await scripted_user(cloud)
    # Bring the session to the point where the robot and the user hold their offers.
    player, session_id = await offered_members(cloud, robot, user)
    # The robot reports its endpoint twice, the second time with another endpoint.
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    await robot.send(SessionReady(session_id=session_id, endpoint="tcp://10.9.9.9:1"))
    await eventually(lambda: len(out_of_order(caplog)) == 1, what="one warning")
    line = out_of_order(caplog)[0]
    assert "session_ready" in line
    assert "the robot" in line
    assert "already reported" in line

    # The user reports too. The Player then hears the endpoint of the robot's first report.
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))
    peers = (await player.expect(SessionPeers)).peers
    assert peers["robot"] == PeerDescriptor(ROBOT_KEY, ROBOT_ENDPOINT)  # the first report stands
    assert len(out_of_order(caplog)) == 1


async def test_a_member_cannot_fail_a_session_it_does_not_belong_to(
    cloud: InProcessCloud, caplog: pytest.LogCaptureFixture
) -> None:
    """A member cannot fail a session it does not belong to.

    A ``SessionFailed`` for someone else's session is ignored, and that session still becomes
    active.
    """
    caplog.set_level(logging.DEBUG, logger="cloud.sessions")
    # Set up a first session for alice and a robot, then start a second one for bob and another
    # robot.
    robot, alice = await scripted_robot(cloud), await scripted_user(cloud)
    _, first = await scripted_session(cloud, robot, alice)
    other_robot = await scripted_robot(cloud, "jetbot-02", instance="instance-2")
    bob = await scripted_user(cloud, "bob")
    await bob.send(ConnectRobot(req_id="connect-2", robot_id="jetbot-02"))
    player, spec = await scripted_player(cloud)
    await player.expect(SessionOffer)

    # Alice is in the first session and reports a failure in the name of the second one.
    await alice.send(SessionFailed(session_id=spec.session_id, reason="forged"))

    def ignored() -> list[str]:
        """The log lines that say a stale report was ignored."""
        return [r.getMessage() for r in caplog.records if "ignoring stale" in r.getMessage()]

    await eventually(lambda: bool(ignored()), what="the report ignored")
    assert ignored()[0].startswith("user:alice#")
    # Finish the second session. It becomes active, and the first one is untouched.
    members = {Role.PLAYER: player, Role.ROBOT: other_robot, Role.USER: bob}
    await report(members, spec.session_id, ROUTABLE)
    await finish_setup(members, spec.session_id)  # the second session became active
    session = cloud.server.sessions.get(first)
    assert session is not None
    assert session.state is SessionState.ACTIVE  # and the first one is untouched
    assert alice.pending() == []


# ------------------------------------------------------------------ where an endpoint points


async def start_session(
    cloud: InProcessCloud, remote: Role | None
) -> tuple[dict[Role, ScriptedPeer], str]:
    """Three members, at the point where the Player holds its offer.

    The member in the role ``remote`` connects from another machine.
    """
    robot = await scripted_robot(cloud, remote=remote is Role.ROBOT)
    user = await scripted_user(cloud, remote=remote is Role.USER)
    await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
    player, spec = await scripted_player(cloud, remote=remote is Role.PLAYER)
    await player.expect(SessionOffer)
    return {Role.PLAYER: player, Role.ROBOT: robot, Role.USER: user}, spec.session_id


async def report(
    members: dict[Role, ScriptedPeer], session_id: str, endpoints: dict[Role, str]
) -> None:
    """Each member named in ``endpoints`` reports its endpoint, in the order of the handshake.

    Once the Player has reported, robot and user hold their offers, and the offers are read.
    """
    for role in ROLES:
        if role not in endpoints:
            continue
        await members[role].send(SessionReady(session_id=session_id, endpoint=endpoints[role]))
        if role is Role.PLAYER and len(endpoints) > 1:
            for other in (Role.ROBOT, Role.USER):
                await members[other].expect(SessionOffer)


async def finish_setup(
    members: dict[Role, ScriptedPeer], session_id: str
) -> dict[Role, SessionPeers]:
    """Every member hears the remaining endpoints and verifies the mesh. Return what they heard."""
    heard = {role: await members[role].expect(SessionPeers) for role in ROLES}
    for role in ROLES:
        await members[role].send(MeshReady(session_id=session_id))
    for role in ROLES:
        await members[role].expect(SessionActive)
    return heard


@pytest.mark.parametrize("advertiser", ROLES)
@pytest.mark.parametrize("remote", ROLES)
async def test_a_loopback_endpoint_fails_the_setup_when_a_member_is_on_another_machine(
    cloud: InProcessCloud, remote: Role, advertiser: Role
) -> None:
    """A loopback endpoint fails the setup when any member connects from another machine, whichever
    member advertises it and whichever member is remote. Nobody is told to dial it.
    """
    endpoint = "tcp://127.0.0.1:22"
    # Start a session in which the member in the role ``remote`` connects from another machine.
    members, session_id = await start_session(cloud, remote)
    reporting = ROLES[: ROLES.index(advertiser) + 1]  # a failed setup hears no further report
    # The members report in the order of the handshake, up to the advertiser. The advertiser names a
    # loopback address and the members before it name routable ones.
    await report(
        members, session_id, {role: ROUTABLE[role] for role in reporting} | {advertiser: endpoint}
    )

    # The user hears that the setup failed. The error names the advertiser and the member on another
    # machine.
    user = members[Role.USER]
    if advertiser is not Role.PLAYER:
        await closed_with(user, CloseReason.SETUP_FAILED)  # only offered members are told
    error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
    name = advertiser.value
    assert f"the {name} advertised '{endpoint}'" in error.message
    assert f"reachable only on the {name}'s own host" in error.message
    assert f"on another machine: {remote.value}" in error.message
    # Wait a moment for any message sent by mistake, then check that no offer or peer notice carries
    # the loopback endpoint.
    await asyncio.sleep(QUIET)
    for peer in members.values():  # no offer and no peer notice tells anybody to dial it
        dialing = [m for m in peer.pending() if isinstance(m, SessionOffer | SessionPeers)]
        assert all(endpoint not in message.encode() for message in dialing)
    await nothing_left_behind(cloud)


@pytest.mark.parametrize("endpoint", ["tcp://169.254.169.254:80", "tcp://localhost:22"])
async def test_a_local_user_cannot_point_a_remote_robot_at_its_own_host(
    cloud: InProcessCloud, endpoint: str
) -> None:
    """A user on the cloud service's own machine cannot point a robot on another machine at the
    robot's own host: a link local or ``localhost`` endpoint of the user fails the setup, and the
    robot gets no peer notice.
    """
    members, session_id = await start_session(cloud, Role.ROBOT)
    robot = members[Role.ROBOT]
    await report(members, session_id, {**ROUTABLE, Role.USER: endpoint})

    await closed_with(members[Role.USER], CloseReason.SETUP_FAILED)
    error = await failed_with(members[Role.USER], ErrorCode.PEER_SETUP_FAILED)
    assert f"the user advertised '{endpoint}'" in error.message
    await asyncio.sleep(QUIET)
    assert not [m for m in robot.pending() if isinstance(m, SessionPeers)]


async def test_a_session_of_local_members_accepts_loopback_and_link_local_endpoints(
    cloud: InProcessCloud,
) -> None:
    """When every member connects from the cloud service's own machine, loopback, ``localhost`` and
    link local endpoints are accepted and passed on to the peers.
    """
    # Start a session in which every member is local.
    members, session_id = await start_session(cloud, None)
    # Each member reports an endpoint that points at its own host.
    endpoints = {
        Role.PLAYER: "tcp://127.0.0.1:5003",
        Role.ROBOT: "tcp://localhost:5001",
        Role.USER: "tcp://169.254.7.7:5002",
    }
    # Run the handshake to the end and collect what each member heard about the others.
    await report(members, session_id, endpoints)
    heard = await finish_setup(members, session_id)
    # The Player hears the robot and the user. The robot and the user each hear the other one.
    assert heard[Role.PLAYER].peers == {
        "robot": PeerDescriptor(ROBOT_KEY, endpoints[Role.ROBOT]),
        "user": PeerDescriptor(USER_KEY, endpoints[Role.USER]),
    }
    assert heard[Role.ROBOT].peers == {"user": PeerDescriptor(USER_KEY, endpoints[Role.USER])}
    assert heard[Role.USER].peers == {"robot": PeerDescriptor(ROBOT_KEY, endpoints[Role.ROBOT])}
    session = cloud.server.sessions.get(session_id)
    assert session is not None
    assert session.members[Role.PLAYER].endpoint == endpoints[Role.PLAYER]  # told in the offers


@pytest.mark.parametrize("remote", ROLES)
async def test_a_session_with_a_member_on_another_machine_runs_on_routable_endpoints(
    cloud: InProcessCloud, remote: Role
) -> None:
    """A session with a member on another machine becomes active when every endpoint is routable."""
    members, session_id = await start_session(cloud, remote)
    await report(members, session_id, ROUTABLE)
    await finish_setup(members, session_id)
    session = cloud.server.sessions.get(session_id)
    assert session is not None
    assert session.state is SessionState.ACTIVE
