"""How ``UserClient.connect_robot`` ends when the setup meets an end, a cancel or a timeout."""

from __future__ import annotations

import asyncio

import pytest

from common import tasks
from common.errors import CloudError, ErrorCode
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    PeerDescriptor,
    SessionActive,
    SessionClosed,
    SessionOffer,
    SessionReady,
)
from common.topics import Role
from tests.harness import MemberHarness
from tests.helpers import ROBOT_ID
from tests.unit.test_user_client import PATIENT, _fast_config, _start_client

# Long enough for the offer to arrive on a busy machine, short enough to wait for.
CONNECT_TIMEOUT = 1.0
# What closing the client may take once the connect gave up. Far below the request timeout.
PROMPT = 3.0


def _wait_for_as_before_python_3_12(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give ``wait_for`` the extra loop turns it takes before Python 3.12, on every version.

    In those turns a session_closed that follows session_active at once is handled before
    connect_robot reads the reply.
    """
    monkeypatch.setattr(tasks, "_WAIT_FOR_IS_SAFE", False)


async def test_a_session_that_ends_right_after_its_activation_is_still_returned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wait_for_as_before_python_3_12(monkeypatch)
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
        request = await cloud.expect(ConnectRobot)
        hs = await harness.open_session(
            cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
        )
        # The robot drops at the moment of activation, so the two messages arrive together,
        # and the end is handled before connect_robot reads the reply.
        await cloud.send(SessionActive(session_id=hs.session_id, req_id=request.req_id))
        await cloud.send(
            SessionClosed(session_id=hs.session_id, reason="robot_disconnected", detail="dropped")
        )
        session = await connecting
        assert session.session_id == hs.session_id
        assert await asyncio.wait_for(session.wait_closed(), PATIENT) == "robot_disconnected"
        assert client.session is None
        assert client.connected
        await hs.close()
    finally:
        await client.close()
        await harness.close()


def _offer(harness: MemberHarness) -> SessionOffer:
    """An offer whose peers never show up, so the session stays in setup."""
    peers = {
        role.value: PeerDescriptor(public_key=harness.transport.new_identity().public_key)
        for role in (Role.ROBOT, Role.PLAYER)
    }
    return SessionOffer(
        session_id="session-in-setup",
        robot_id=ROBOT_ID,
        role=Role.USER.value,
        peers=peers,
        status_interval=0.05,
        handshake_interval=0.01,
        peer_timeout=0.3,
        command_ttl=0.3,
    )


async def test_a_connect_that_times_out_in_setup_closes_without_waiting_for_the_cloud() -> None:
    harness = MemberHarness(Role.USER)
    config = _fast_config(connect_timeout=CONNECT_TIMEOUT, request_timeout=PATIENT)
    client, cloud, _ = await _start_client(harness, config)
    try:
        connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
        await cloud.expect(ConnectRobot)
        await cloud.send(_offer(harness))
        await cloud.expect(SessionReady)
        # From here on the cloud service says nothing, as a stalled one would.
        done, _ = await asyncio.wait({connecting}, timeout=CONNECT_TIMEOUT + PROMPT)
        assert done, "closing the client waited for an answer from the cloud service"
        with pytest.raises(CloudError) as exc_info:
            await connecting
        assert exc_info.value.code == ErrorCode.SESSION_SETUP_TIMEOUT.value
        # Closing the control connection is what cancels the setup on the cloud side.
        assert cloud.closed.is_set()
        assert not any(isinstance(message, DisconnectRobot) for message in cloud.pending())
        assert client.session is None
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()


async def test_a_connect_cancelled_as_its_session_becomes_active_still_ends_it() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
        request = await cloud.expect(ConnectRobot)
        hs = await harness.open_session(
            cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
        )
        # The activation reaches the client in the turn of the loop in which it is cancelled.
        await cloud.send(SessionActive(session_id=hs.session_id, req_id=request.req_id))
        connecting.cancel()
        # The session is active now, so the cloud service accepts the request to end it.
        leaving = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        assert leaving.session_id == hs.session_id
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="user_requested"))
        await cloud.send(Disconnected(req_id=leaving.req_id, session_id=hs.session_id))
        with pytest.raises(asyncio.CancelledError):
            await connecting
        await asyncio.wait_for(cloud.closed.wait(), PATIENT)
        assert client.session is None
        await hs.close()
        assert harness.network.node_count == 0
    finally:
        await client.close()
        await harness.close()
