"""Unit tests for ``user.client.UserClient``."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from common.control import Connector, ControlChannel
from common.errors import ChannelClosed, CloudError, ErrorCode, MeshError, ProtocolError
from common.mesh import MeshMessage
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Error,
    HeartbeatAck,
    Hello,
    ListRobots,
    PeerDescriptor,
    RobotInfo,
    RobotList,
    SessionClosed,
    SessionOffer,
    SessionReady,
    Welcome,
)
from common.teleop import EVENT_COMMAND_EXECUTED, robot_status_fields
from common.topics import Role, Topic
from tests.harness import CloudEnd, HarnessSession, MemberHarness
from tests.helpers import ROBOT_ID, UnreadFailures, eventually
from tests.system import StallingChannel
from user.client import UserClient
from user.config import UserConfig
from user.session import EVENT_CLOSED, SessionEvent, UserSession


@dataclass
class _RobotHolder:
    moving: bool = False
    armed: bool = True
    epoch: int = 1
    command: str = "stop"
    left: float = 0.0
    right: float = 0.0

    def fields(self) -> dict[str, object]:
        return robot_status_fields(
            moving=self.moving,
            armed=self.armed,
            epoch=self.epoch,
            command=self.command,
            left=self.left,
            right=self.right,
        )


# For a wait that a test expects to end by itself. A slow machine must not turn it into a
# failure, so it is long. A test that wants a timeout to expire passes its own short value.
PATIENT = 10.0
# How long a stop waits in the tests whose robot never confirms one.
UNCONFIRMED = 0.2


def _fast_config(
    *,
    user_id: str = "alice",
    token: str | None = None,
    request_timeout: float = PATIENT,
    connect_timeout: float = PATIENT,
    stop_confirm_timeout: float = PATIENT,
) -> UserConfig:
    return UserConfig(
        user_id=user_id,
        token=token,
        request_timeout=request_timeout,
        connect_timeout=connect_timeout,
        arm_wait_timeout=PATIENT,
        stop_retry_interval=0.03,
        stop_confirm_timeout=stop_confirm_timeout,
    )


async def _start_client(
    harness: MemberHarness,
    config: UserConfig | None = None,
) -> tuple[UserClient, CloudEnd, Hello]:
    client = UserClient(
        config or _fast_config(),
        transport=harness.transport,
        connect=harness.connect,
    )
    start_task = asyncio.create_task(client.start())
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    await start_task
    return client, cloud, hello


async def _connect_session(
    harness: MemberHarness,
    client: UserClient,
    cloud: CloudEnd,
    public_key: str,
    robot_id: str = ROBOT_ID,
) -> tuple[HarnessSession, object]:
    connect_task = asyncio.create_task(client.connect_robot(robot_id))
    request = await cloud.expect(ConnectRobot)
    assert request.robot_id == robot_id
    harness_session = await harness.open_session(
        cloud,
        public_key=public_key,
        req_id=request.req_id,
    )
    user_session = await connect_task
    return harness_session, user_session


async def test_start_sends_hello_with_identity_and_token() -> None:
    harness = MemberHarness(Role.USER)
    config = _fast_config(user_id="bob", token="tok-123")
    client = UserClient(config, transport=harness.transport, connect=harness.connect)
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        hello = await cloud.expect(Hello)
        assert hello.user_id == "bob"
        assert hello.token == "tok-123"
        assert hello.public_key
        await cloud.send(Welcome(user_id="bob"))
        await start_task
        assert client.connected
        with pytest.raises(MeshError):
            await client.start()
    finally:
        await client.close()
        await harness.close()


async def test_start_unauthorized_raises_cloud_error_and_closes_channel() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(_fast_config(), transport=harness.transport, connect=harness.connect)
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        await cloud.expect(Hello)
        await cloud.send(Error(code=ErrorCode.UNAUTHORIZED.value, message="bad token"))
        with pytest.raises(CloudError) as exc_info:
            await start_task
        assert exc_info.value.code == ErrorCode.UNAUTHORIZED.value
        assert not client.connected
        await asyncio.wait_for(cloud.closed.wait(), 1.0)
    finally:
        await client.close()
        await harness.close()


async def test_start_timeout_raises_internal_error_and_closes_channel() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(
        _fast_config(request_timeout=0.05),
        transport=harness.transport,
        connect=harness.connect,
    )
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        await cloud.expect(Hello)
        with pytest.raises(CloudError) as exc_info:
            await start_task
        assert exc_info.value.code == ErrorCode.INTERNAL_ERROR.value
        assert not client.connected
        await asyncio.wait_for(cloud.closed.wait(), 1.0)
    finally:
        await client.close()
        await harness.close()


def _connector_for(channel: ControlChannel) -> Connector:
    async def connect() -> ControlChannel:
        return channel

    return connect


async def test_a_hello_that_cannot_be_sent_ends_the_start_at_the_request_timeout() -> None:
    harness = MemberHarness(Role.USER)
    channel, cloud_end = StallingChannel.pair()
    channel.hold_on = Hello  # the hello never leaves, as on a full write buffer
    config = _fast_config(request_timeout=0.05)
    client = UserClient(config, transport=harness.transport, connect=_connector_for(channel))
    try:
        starting = asyncio.create_task(client.start())
        done, _ = await asyncio.wait({starting}, timeout=PATIENT)
        assert done, "the start waited for the send of its hello"
        with pytest.raises(CloudError) as exc_info:
            starting.result()
        assert exc_info.value.code == ErrorCode.INTERNAL_ERROR.value
        assert channel.abandoned == 1
        assert cloud_end.closed
        assert not client.connected
    finally:
        channel.release.set()  # a held send goes now, so nothing waits on it
        await client.close()
        await harness.close()


async def test_a_start_that_gives_up_on_its_hello_leaves_no_failure_that_nobody_reads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    unread = UnreadFailures(caplog)
    harness = MemberHarness(Role.USER)
    channel, _cloud_end = StallingChannel.pair()
    channel.hold_on = Hello
    config = _fast_config(request_timeout=0.05)
    client = UserClient(config, transport=harness.transport, connect=_connector_for(channel))
    with pytest.raises(CloudError):
        await asyncio.wait_for(client.start(), PATIENT)
    # The start gave up while its hello was held back, so nothing awaits the welcome. Then
    # it closed the client, and the close fails a welcome that is still pending.
    await client.close()
    await harness.close()
    del client  # it holds the welcome
    assert await unread.collected() == []


async def test_start_channel_closed_before_welcome_raises_channel_closed() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(_fast_config(), transport=harness.transport, connect=harness.connect)
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        await cloud.expect(Hello)
        await cloud.close()
        with pytest.raises(ChannelClosed):
            await start_task
    finally:
        await client.close()
        await harness.close()


async def test_a_message_that_comes_before_the_welcome_does_not_end_the_start() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(_fast_config(), transport=harness.transport, connect=harness.connect)
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        hello = await cloud.expect(Hello)
        await cloud.send(HeartbeatAck(seq=1))  # an answer to nothing this client sent
        await cloud.send(Welcome(user_id=hello.user_id))
        await asyncio.wait_for(start_task, PATIENT)
        assert client.connected
    finally:
        await client.close()
        await harness.close()


async def test_list_robots_returns_directory_and_propagates_cloud_errors() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, _ = await _start_client(harness)
    try:
        expected = [
            RobotInfo(
                robot_id="jetbot-01",
                status="online",
                busy=False,
                operator=None,
                last_seen_age=0.2,
            ),
            RobotInfo(
                robot_id="jetbot-02",
                status="online",
                busy=True,
                operator="carol",
                last_seen_age=1.1,
            ),
        ]
        list_task = asyncio.create_task(client.list_robots())
        req = await cloud.expect(ListRobots)
        await cloud.send(RobotList(req_id=req.req_id, robots=expected))
        assert await list_task == expected

        err_task = asyncio.create_task(client.list_robots())
        req2 = await cloud.expect(ListRobots)
        await cloud.send(
            Error(code=ErrorCode.INTERNAL_ERROR.value, message="boom", req_id=req2.req_id)
        )
        with pytest.raises(CloudError) as exc_info:
            await err_task
        assert exc_info.value.code == ErrorCode.INTERNAL_ERROR.value
    finally:
        await client.close()
        await harness.close()


async def test_connect_robot_happy_path_and_all_six_links() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        assert user_session is client.session
        assert user_session.active
        assert user_session.robot_id == ROBOT_ID
        assert user_session.session_id == harness_session.session_id
        assert user_session.command_ttl == 0.3
        await eventually(lambda: all(user_session.links().values()), what="all six links true")
        assert set(user_session.links()) == {
            "robot->user",
            "user->robot",
            "player->user",
            "user->player",
            "robot->player",
            "player->robot",
        }
    finally:
        await harness.close_session(cloud, harness_session)
        await client.close()
        await harness.close()
    assert harness.network.node_count == 0


async def test_connect_robot_not_found_allows_later_connect() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        first = asyncio.create_task(client.connect_robot("missing-bot"))
        req = await cloud.expect(ConnectRobot)
        await cloud.send(
            Error(code=ErrorCode.ROBOT_NOT_FOUND.value, message="unknown", req_id=req.req_id)
        )
        with pytest.raises(CloudError) as exc_info:
            await first
        assert exc_info.value.code == ErrorCode.ROBOT_NOT_FOUND.value
        assert client.session is None

        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        assert user_session.active
        await harness.close_session(cloud, harness_session)
    finally:
        await client.close()
        await harness.close()
    assert harness.network.node_count == 0


async def test_connect_robot_setup_failure_after_offer_releases_user_node() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, _ = await _start_client(harness)
    try:
        connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
        req = await cloud.expect(ConnectRobot)
        robot_id_key = harness.transport.new_identity().public_key
        player_id_key = harness.transport.new_identity().public_key
        await cloud.send(
            SessionOffer(
                session_id="session-fail",
                robot_id=ROBOT_ID,
                role=Role.USER.value,
                peers={
                    Role.ROBOT.value: PeerDescriptor(public_key=robot_id_key),
                    Role.PLAYER.value: PeerDescriptor(public_key=player_id_key),
                },
                status_interval=0.05,
                handshake_interval=0.01,
                peer_timeout=0.3,
                command_ttl=0.3,
            )
        )
        await cloud.expect(SessionReady)
        assert harness.network.node_count == 1
        await cloud.send(SessionClosed(session_id="session-fail", reason="setup_failed"))
        await cloud.send(
            Error(
                code=ErrorCode.PEER_SETUP_FAILED.value,
                message="robot failed",
                req_id=req.req_id,
            )
        )
        with pytest.raises(CloudError) as exc_info:
            await connect_task
        assert exc_info.value.code == ErrorCode.PEER_SETUP_FAILED.value
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_second_connect_while_session_active_raises_user_busy_locally() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, _ = await _connect_session(harness, client, cloud, hello.public_key)
        with pytest.raises(CloudError) as exc_info:
            await client.connect_robot("jetbot-02")
        assert exc_info.value.code == ErrorCode.USER_BUSY.value
        assert cloud.pending() == []
        await harness.close_session(cloud, harness_session)
    finally:
        await client.close()
        await harness.close()


async def test_connect_robot_rejects_invalid_id_and_handles_timeout() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, _ = await _start_client(harness, _fast_config(connect_timeout=0.05))
    try:
        with pytest.raises(ProtocolError):
            await client.connect_robot("bad/robot")
        assert cloud.pending() == []

        connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
        await cloud.expect(ConnectRobot)
        with pytest.raises(CloudError) as exc_info:
            await connect_task
        assert exc_info.value.code == ErrorCode.SESSION_SETUP_TIMEOUT.value
        assert not client.connected
        await asyncio.wait_for(cloud.closed.wait(), 1.0)
    finally:
        await client.close()
        await harness.close()


async def test_cloud_closes_session_notifies_listeners_and_allows_reconnect() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        events: list[SessionEvent] = []
        user_session.add_listener(events.append)

        await harness.close_session(cloud, harness_session, reason="robot_disconnected")
        reason = await asyncio.wait_for(user_session.wait_closed(), 1.0)
        assert reason == "robot_disconnected"
        assert user_session.closed
        assert user_session.close_reason == "robot_disconnected"
        assert client.session is None
        assert any(e.kind == EVENT_CLOSED and e.reason == "robot_disconnected" for e in events)

        harness_session2, user_session2 = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        assert user_session2.active
        await harness.close_session(cloud, harness_session2)
    finally:
        await client.close()
        await harness.close()
    assert harness.network.node_count == 0


async def test_control_channel_loss_closes_session_and_releases_node() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        await cloud.close()
        reason = await asyncio.wait_for(user_session.wait_closed(), 1.0)
        assert reason == "control_lost"
        await asyncio.wait_for(client.wait_closed(), 1.0)
        assert not client.connected
        assert client.session is None
        await harness_session.close()
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


def _stops(harness_session: HarnessSession) -> list[MeshMessage]:
    """The stop commands the scripted robot has received."""
    received = harness_session.inbox[Role.ROBOT].messages
    return [m for m in received if m.topic is Topic.COMMAND and m.payload == {"command": "stop"}]


async def _confirm_stop_on_command(harness_session: HarnessSession, holder: _RobotHolder) -> None:
    """Once a stop command arrives, stand still and report it as executed, like the real robot."""
    await eventually(lambda: bool(_stops(harness_session)))
    holder.moving = False
    holder.command = "stop"
    await harness_session.robot.publish_status(
        event=EVENT_COMMAND_EXECUTED, command_seq=_stops(harness_session)[-1].seq
    )


async def test_disconnect_stops_motion_before_closing_the_session() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        holder = _RobotHolder(moving=False, armed=True, epoch=1)
        harness_session.robot.set_status_provider(holder.fields)
        await eventually(lambda: user_session.robot is not None and user_session.robot.armed)

        await user_session.drive("forward")
        holder.moving = True
        await eventually(
            lambda: len(harness_session.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= 1
        )

        stop_watcher = asyncio.create_task(_confirm_stop_on_command(harness_session, holder))
        disc_task = asyncio.create_task(client.disconnect())
        req = await cloud.expect(DisconnectRobot)
        assert req.session_id == harness_session.session_id
        await stop_watcher
        await cloud.send(SessionClosed(session_id=req.session_id, reason="user_requested"))
        await cloud.send(Disconnected(req_id=req.req_id, session_id=req.session_id))
        await disc_task
        await harness_session.close()
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_disconnect_closes_the_session_without_session_closed_notice() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        disc_task = asyncio.create_task(client.disconnect())
        req = await cloud.expect(DisconnectRobot)
        await cloud.send(Disconnected(req_id=req.req_id, session_id=req.session_id))
        await disc_task
        await harness_session.close()
        assert user_session.closed
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_disconnect_with_no_active_session_does_nothing() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, _hello = await _start_client(harness)
    try:
        await client.disconnect()
        assert cloud.pending() == []
    finally:
        await client.close()
        await harness.close()


async def test_close_is_idempotent_and_context_manager_cleans_up() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(_fast_config(), transport=harness.transport, connect=harness.connect)
    entered = asyncio.create_task(client.__aenter__())
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    assert await entered is client
    await client.__aexit__(None, None, None)
    await client.close()
    assert not client.connected
    await harness.close()
    assert harness.network.node_count == 0


async def test_requests_fail_when_not_connected_and_unsolicited_error_is_safe() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(_fast_config(), transport=harness.transport, connect=harness.connect)
    with pytest.raises(ChannelClosed):
        await client.list_robots()
    with pytest.raises(ChannelClosed):
        await client.connect_robot(ROBOT_ID)

    client, cloud, _ = await _start_client(harness)
    try:
        # Unsolicited error without req_id is logged and does not break the control channel.
        await cloud.send(Error(code=ErrorCode.INTERNAL_ERROR.value, message="notice"))
        list_task = asyncio.create_task(client.list_robots())
        req = await cloud.expect(ListRobots)
        await cloud.send(RobotList(req_id=req.req_id, robots=[]))
        assert await list_task == []
    finally:
        await client.close()
        await harness.close()


async def test_setup_error_without_session_closed_still_releases_node() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, _ = await _start_client(harness)
    try:
        connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
        req = await cloud.expect(ConnectRobot)
        await cloud.send(
            SessionOffer(
                session_id="session-orphan",
                robot_id=ROBOT_ID,
                role=Role.USER.value,
                peers={
                    Role.ROBOT.value: PeerDescriptor(
                        public_key=harness.transport.new_identity().public_key
                    ),
                    Role.PLAYER.value: PeerDescriptor(
                        public_key=harness.transport.new_identity().public_key
                    ),
                },
                status_interval=0.05,
                handshake_interval=0.01,
                peer_timeout=0.3,
                command_ttl=0.3,
            )
        )
        await cloud.expect(SessionReady)
        assert harness.network.node_count == 1
        await cloud.send(
            Error(code=ErrorCode.PEER_SETUP_FAILED.value, message="boom", req_id=req.req_id)
        )
        with pytest.raises(CloudError) as exc_info:
            await connect_task
        assert exc_info.value.code == ErrorCode.PEER_SETUP_FAILED.value
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_close_handles_disconnect_error_and_releases_local_session() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        hs, user_session = await _connect_session(harness, client, cloud, hello.public_key)
        close_task = asyncio.create_task(client.close())
        req = await cloud.expect(DisconnectRobot)
        await cloud.send(
            Error(code=ErrorCode.SESSION_NOT_FOUND.value, message="gone", req_id=req.req_id)
        )
        await close_task
        await hs.close()
        assert user_session.closed
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_a_request_the_cloud_never_answers_is_a_cloud_error() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, _ = await _start_client(harness, _fast_config(request_timeout=0.1))
    try:
        with pytest.raises(CloudError, match="did not answer list_robots within"):
            await client.list_robots()
        await cloud.expect(ListRobots)
    finally:
        await client.close()
        await harness.close()


async def test_a_disconnect_that_cannot_be_sent_closes_the_control_connection() -> None:
    harness = MemberHarness(Role.USER)
    channel, cloud_end = StallingChannel.pair()
    cloud = CloudEnd(cloud_end)
    # Short, so the disconnect gives up soon. It also bounds the start, which must succeed.
    config = _fast_config(request_timeout=1.0)
    client = UserClient(config, transport=harness.transport, connect=_connector_for(channel))
    try:
        starting = asyncio.create_task(client.start())
        hello = await cloud.expect(Hello)
        await cloud.send(Welcome(user_id=hello.user_id))
        await starting
        hs, _ = await _connect_session(harness, client, cloud, hello.public_key)
        channel.hold_on = DisconnectRobot  # the request never leaves
        disconnecting = asyncio.create_task(client.disconnect())
        done, _ = await asyncio.wait({disconnecting}, timeout=PATIENT)
        assert done, "the disconnect waited for its send past the request timeout"
        with pytest.raises(CloudError, match="did not answer disconnect_robot"):
            disconnecting.result()
        # The request can still arrive later. Either way, the cloud service ends the session
        # of a closed connection.
        await asyncio.wait_for(cloud.closed.wait(), PATIENT)
        assert not client.connected
        assert client.session is None
        await hs.close()
    finally:
        channel.release.set()  # a held send goes now, so nothing waits on it
        await client.close()
        await cloud.close()
        await harness.close()
    assert harness.network.node_count == 0


async def _refuse_disconnect_during_setup(cloud: CloudEnd) -> None:
    """Answer a ``disconnect_robot`` the way the cloud service does while it sets a session up."""
    request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
    await cloud.send(
        Error(
            code=ErrorCode.BAD_REQUEST.value,
            message="the session is still being set up",
            req_id=request.req_id,
        )
    )


async def test_cancelling_a_connect_closes_the_client_and_leaves_nothing_half_built() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    refusing: asyncio.Task[None] | None = None
    try:
        connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
        request = await cloud.expect(ConnectRobot)
        # The mesh is up and only the activation is missing when the operator gives up.
        harness_session = await harness.open_session(
            cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
        )
        assert harness.network.node_count == 3
        refusing = asyncio.create_task(_refuse_disconnect_during_setup(cloud))
        connecting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await connecting
        # Closing the control connection is what makes the cloud service drop its half. A
        # request to end a session in setup would only be refused.
        await asyncio.wait_for(cloud.closed.wait(), 2.0)
        assert not refusing.done(), "the client asked to end a session that is still in setup"
        assert not client.connected
        assert client.session is None
        await harness_session.close()
        assert harness.network.node_count == 0
    finally:
        if refusing is not None:
            refusing.cancel()
        await client.close()
        await harness.close()


async def test_disconnect_reports_a_stop_the_robot_never_confirmed() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        # The robot moves and never reports idle, whatever it is told.
        holder = _RobotHolder(moving=True, command="forward", left=0.5, right=0.5)
        harness_session.robot.set_status_provider(holder.fields)
        await harness_session.robot.publish_status()
        await eventually(lambda: user_session.robot is not None and user_session.robot.moving)

        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        assert await disconnecting is False
        commands = harness_session.inbox[Role.ROBOT].payloads(Topic.COMMAND)
        assert commands
        assert all(command == {"command": "stop"} for command in commands)
        await harness_session.close()
        assert client.session is None
    finally:
        await client.close()
        await harness.close()


async def test_disconnect_repeats_a_stop_the_robot_has_not_confirmed() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        # The robot reports idle and never answers a command: the operator's view of a robot
        # whose reports stopped arriving after the first one.
        harness_session.robot.set_status_provider(_RobotHolder().fields)
        await eventually(lambda: user_session.robot is not None and user_session.robot.armed)
        await user_session.drive("forward")
        assert await user_session.stop() is False
        assert user_session.intent is None
        assert not user_session.robot.moving
        sent_before = len(_stops(harness_session))

        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        assert await disconnecting is False
        assert len(_stops(harness_session)) > sent_before
        await harness_session.close()
    finally:
        await client.close()
        await harness.close()


async def _moving_and_deaf(harness_session: HarnessSession, user_session: UserSession) -> None:
    """The scripted robot moves and never reports a stop, whatever it is told."""
    holder = _RobotHolder(moving=True, command="forward", left=0.5, right=0.5)
    harness_session.robot.set_status_provider(holder.fields)
    await harness_session.robot.publish_status()
    await eventually(lambda: user_session.robot is not None and user_session.robot.moving)


async def test_an_unconfirmed_stop_is_reported_even_when_ending_the_session_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        await _moving_and_deaf(harness_session, user_session)
        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot)
        await cloud.send(
            Error(code=ErrorCode.SESSION_NOT_FOUND.value, message="gone", req_id=request.req_id)
        )
        assert await disconnecting is False  # the news that matters most reaches the caller
        assert "gone" in caplog.text
        assert client.session is None
        await harness_session.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_failed_disconnect_request_is_raised_when_no_stop_is_in_doubt() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        harness_session, _ = await _connect_session(harness, client, cloud, hello.public_key)
        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot)
        await cloud.send(
            Error(code=ErrorCode.SESSION_NOT_FOUND.value, message="gone", req_id=request.req_id)
        )
        with pytest.raises(CloudError, match="gone"):
            await disconnecting
        assert client.session is None
        await harness_session.close()
    finally:
        await client.close()
        await harness.close()


async def test_close_says_when_it_ends_a_session_without_a_confirmed_stop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        harness_session, user_session = await _connect_session(
            harness, client, cloud, hello.public_key
        )
        await _moving_and_deaf(harness_session, user_session)
        closing = asyncio.create_task(client.close())
        request = await cloud.expect(DisconnectRobot)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        await closing
        assert "did not confirm the stop" in caplog.text
        await harness_session.close()
    finally:
        await client.close()
        await harness.close()
