"""How ``UserClient.connect_robot`` ends when the setup meets an end, a cancel or a timeout."""

from __future__ import annotations

import asyncio

from common.protocol import ConnectRobot, SessionActive, SessionClosed
from common.topics import Role
from tests.harness import MemberHarness
from tests.helpers import ROBOT_ID
from tests.unit.test_user_client import PATIENT, _start_client


async def test_a_session_that_ends_right_after_its_activation_is_still_returned() -> None:
    harness = MemberHarness(Role.USER)
    client, cloud, hello = await _start_client(harness)
    try:
        connecting = asyncio.create_task(client.connect_robot(ROBOT_ID))
        request = await cloud.expect(ConnectRobot)
        hs = await harness.open_session(
            cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
        )
        # The robot drops at the moment of activation, so the two messages arrive together.
        # Before Python 3.12 the end is handled before connect_robot reads the reply.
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
