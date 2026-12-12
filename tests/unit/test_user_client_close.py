"""``UserClient`` releases its connection and its tasks, whoever closes it and however."""

from __future__ import annotations

import asyncio

import pytest

from common.control import ControlChannel
from common.errors import ChannelClosed, ControlConnectError, MeshError
from common.protocol import ConnectRobot, Hello, Welcome
from common.topics import Role
from tests.harness import CloudEnd, MemberHarness
from tests.helpers import ROBOT_ID, eventually
from tests.system import InProcessCloud
from tests.unit.test_user_client import PATIENT, _connect_session, _RobotHolder
from tests.unit.test_user_client import _start_client as _start_client_and_greet
from user.client import UserClient
from user.config import UserConfig


def _client(harness: MemberHarness) -> UserClient:
    config = UserConfig(user_id="alice", request_timeout=10.0)
    return UserClient(config, transport=harness.transport, connect=harness.connect)


async def _start_client(harness: MemberHarness) -> tuple[UserClient, CloudEnd]:
    client = _client(harness)
    starting = asyncio.create_task(client.start())
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    await starting
    return client, cloud


def _client_tasks() -> list[str]:
    names = (task.get_name() for task in asyncio.all_tasks())
    return [name for name in names if name.startswith(("user-watch", "control-reader"))]


async def test_a_start_that_is_cancelled_releases_the_connection_and_its_tasks() -> None:
    harness = MemberHarness(Role.USER)
    client = _client(harness)
    starting = asyncio.create_task(client.start())
    cloud = await harness.accept()
    await cloud.expect(Hello)
    starting.cancel()  # the operator gives up while the welcome is still on its way
    with pytest.raises(asyncio.CancelledError):
        await starting
    await asyncio.wait_for(cloud.closed.wait(), 2.0)
    await asyncio.wait_for(client.wait_closed(), 1.0)
    assert not client.connected
    assert _client_tasks() == []
    await harness.close()


async def test_a_start_during_another_is_refused_and_close_leaves_no_connection_open() -> None:
    async with InProcessCloud() as cloud:
        dialling, gate = asyncio.Event(), asyncio.Event()

        async def slow_connect() -> ControlChannel:
            dialling.set()
            await gate.wait()
            return await cloud.connect()

        config = UserConfig(user_id="alice", request_timeout=PATIENT)
        client = UserClient(config, transport=cloud.network.transport(), connect=slow_connect)
        first = asyncio.create_task(client.start())
        try:
            await asyncio.wait_for(dialling.wait(), PATIENT)
            # The first start is still dialling. The second is refused before it dials.
            with pytest.raises(MeshError, match="already started"):
                await asyncio.wait_for(client.start(), 1.0)
            gate.set()
            await asyncio.wait_for(first, PATIENT)
            assert client.connected
            assert cloud.server.connection_count == 1
        finally:
            gate.set()
            await client.close()
            await asyncio.gather(first, return_exceptions=True)
        await eventually(lambda: cloud.server.connection_count == 0, what="no open connection")
        assert _client_tasks() == []


async def test_a_start_whose_connection_failed_can_be_tried_again() -> None:
    async with InProcessCloud() as cloud:
        config = UserConfig(user_id="alice", request_timeout=PATIENT)
        client = UserClient(config, transport=cloud.network.transport(), connect=cloud.connect)
        try:
            cloud.refuse_connections = True
            with pytest.raises(ControlConnectError):
                await client.start()
            cloud.refuse_connections = False  # the cloud service is reachable again
            await asyncio.wait_for(client.start(), PATIENT)
            assert client.connected
        finally:
            await client.close()


class _HeldClose:
    """Holds back the release of the client's mesh participant until ``release`` is set.

    ``reasons`` lists the reason of every call, in the order the calls came.
    """

    def __init__(self, client: UserClient) -> None:
        self.entered, self.release = asyncio.Event(), asyncio.Event()
        self.reasons: list[str] = []
        participant = client._participant
        assert participant is not None
        close = participant.close

        async def held(reason: str = "local_close", detail: str = "") -> None:
            self.reasons.append(reason)
            self.entered.set()
            await self.release.wait()
            await close(reason, detail)

        participant.close = held


async def test_a_second_close_of_the_client_waits_for_the_first() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud = await _start_client(harness)
    held = _HeldClose(client)
    first = asyncio.create_task(client.close())
    await asyncio.wait_for(held.entered.wait(), 1.0)
    second = asyncio.create_task(client.close())
    await asyncio.sleep(0.02)
    assert not second.done()  # the control connection is still open
    assert not cloud.closed.is_set()
    held.release.set()
    await asyncio.gather(first, second)
    assert cloud.closed.is_set()
    assert _client_tasks() == []
    await harness.close()


async def test_a_close_of_the_client_that_is_cancelled_still_releases_everything() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud = await _start_client(harness)
    held = _HeldClose(client)
    first = asyncio.create_task(client.close())
    await asyncio.wait_for(held.entered.wait(), 1.0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert not cloud.closed.is_set()
    held.release.set()
    await asyncio.wait_for(client.close(), 1.0)  # waits for the run the first call began
    assert cloud.closed.is_set()
    await asyncio.wait_for(client.wait_closed(), 1.0)
    assert _client_tasks() == []
    await harness.close()


async def test_a_close_after_the_control_connection_dropped_reports_the_unsent_stop() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client_and_greet(harness)
    hs, session = await _connect_session(harness, client, cloud, hello.public_key)
    hs.robot.set_status_provider(_RobotHolder().fields)
    await hs.robot.publish_status()
    await eventually(lambda: session.robot is not None, what="the robot's first status")
    await session.drive("forward")  # from here on a stop is owed
    held = _HeldClose(client)
    await cloud.close()  # the cloud service drops the connection
    await asyncio.wait_for(held.entered.wait(), PATIENT)  # the end of the session has begun
    closing = asyncio.create_task(client.close())  # the operator leaves in the meantime
    await eventually(lambda: held.reasons == ["control_lost", "local_close"], what="the close")
    held.release.set()
    await asyncio.wait_for(closing, PATIENT)
    assert client.stop_unconfirmed  # so the exit code says that the robot may still move
    assert session.close_reason == "control_lost"
    await hs.close()
    await harness.close()


async def test_a_cancelled_release_still_closes_a_session_that_is_in_setup() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client_and_greet(harness)
    connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(
        cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
    )
    session = client.session
    assert session is not None
    held = _HeldClose(client)
    closing = asyncio.create_task(client.close())
    await asyncio.wait_for(held.entered.wait(), PATIENT)
    # A Ctrl+C during the close: asyncio.run cancels every task left at its end, and the
    # release of the client is one of them.
    (release,) = [task for task in asyncio.all_tasks() if task.get_name() == "user-close-alice"]
    release.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert session.closed  # nothing of the session runs on, though its mesh is not released
    assert session.close_reason == "local_close"
    await asyncio.wait_for(cloud.closed.wait(), PATIENT)
    held.release.set()  # the failed setup releases the mesh of the session
    with pytest.raises(ChannelClosed):
        await connecting
    await asyncio.wait_for(client.wait_closed(), PATIENT)
    await hs.close()
    await harness.close()
    assert harness.network.node_count == 0
    assert _client_tasks() == []
