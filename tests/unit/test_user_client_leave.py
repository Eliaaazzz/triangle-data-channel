"""How ``UserClient`` reports a stop that nobody confirmed when it ends a session or itself."""

from __future__ import annotations

import asyncio

import pytest

from common.errors import ChannelClosed, ErrorCode
from common.protocol import Disconnected, DisconnectRobot, Error, SessionClosed
from common.topics import Role
from tests.harness import MemberHarness
from tests.helpers import QUICK_LOSS, eventually
from tests.unit.test_user_client import (
    PATIENT,
    UNCONFIRMED,
    _connect_session,
    _fast_config,
    _moving_and_deaf,
    _RobotHolder,
    _start_client,
    _stops,
)
from tests.unit.test_user_client_close import _HeldClose
from user.client import UserClient
from user.session import EVENT_CLOSED, SessionEvent


async def test_a_robot_last_seen_moving_is_told_to_stop_after_it_was_lost() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3, timings=QUICK_LOSS)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)  # moving on its own: this session sent nothing
        harness.network.block(hs.endpoints[Role.ROBOT], hs.endpoint)
        await eventually(lambda: session.robot is None, what="the loss of the robot")

        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        assert await disconnecting is False
        assert _stops(hs) != []  # the link to the robot still worked
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_drive_while_the_session_ends_makes_the_disconnect_unconfirmed() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        hs.robot.set_status_provider(_RobotHolder(moving=False, armed=True, epoch=1).fields)
        await eventually(lambda: session.robot is not None and session.robot.armed)

        disconnecting = asyncio.create_task(client.disconnect())  # nothing to stop yet
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await session.drive("forward")  # another task of the program, a moment too late
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        assert await disconnecting is False
        assert session.stop_owed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


@pytest.mark.parametrize("moving", [True, False])
async def test_a_close_remembers_whether_it_left_a_stop_unconfirmed(moving: bool) -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        if moving:
            await _moving_and_deaf(hs, session)
        assert client.stop_unconfirmed is False
        closing = asyncio.create_task(client.close())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        await closing
        assert client.stop_unconfirmed is moving
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_an_unconfirmed_stop_outlives_an_interrupted_disconnect() -> None:
    # Ctrl+C at that moment: close() then finds no session to learn the outcome from.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        disconnecting = asyncio.create_task(client.disconnect())
        await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="user_requested"))
        await eventually(lambda: client.session is None, what="the end of the session")
        disconnecting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        await client.close()
        assert client.stop_unconfirmed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_an_unconfirmed_stop_outlives_an_interrupt_while_the_stop_still_waits() -> None:
    # The session ends while the stop waits, and Ctrl+C comes before that wait returns.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness, _fast_config(stop_confirm_timeout=PATIENT))
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="the stop")

        def interrupt(event: SessionEvent) -> None:
            if event.kind == EVENT_CLOSED:
                disconnecting.cancel()  # what asyncio.run does at the first Ctrl+C

        session.add_listener(interrupt)
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="robot_disconnected"))
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        await client.close()
        assert client.stop_unconfirmed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_close_repeats_a_stop_that_an_interrupt_cut_short_while_the_session_lasts() -> None:
    # close() still sees the session, so it asks again and learns the outcome itself.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness, _fast_config(stop_confirm_timeout=PATIENT))
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="the stop")
        disconnecting.cancel()  # Ctrl+C while the stop waits
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        assert client.session is session
        sent = len(_stops(hs))
        hs.robot.set_status_provider(_RobotHolder().fields)  # the robot hears again and stops
        hs.answer_stops()
        closing = asyncio.create_task(client.close())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        await closing
        assert len(_stops(hs)) > sent
        assert client.stop_unconfirmed is False  # the stop of close() was confirmed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


@pytest.mark.parametrize("first", ["push", "answer"])
@pytest.mark.parametrize("leave", ["disconnect", "close"])
async def test_a_session_the_cloud_service_ended_before_it_read_the_disconnect_is_over(
    leave: str, first: str, caplog: pytest.LogCaptureFixture
) -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        leaving = asyncio.create_task(getattr(client, leave)())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        ended = SessionClosed(session_id=hs.session_id, reason="robot_disconnected")
        answer = Error(
            code=ErrorCode.SESSION_NOT_FOUND.value,
            message=f"this connection has no session {hs.session_id!r}",
            req_id=request.req_id,
        )
        # The real cloud service forgets the session one turn of its loop before it pushes
        # the end, so the answer to a request read in that turn goes out first.
        for message in (ended, answer) if first == "push" else (answer, ended):
            await cloud.send(message)
        # disconnect() reports that no stop is in doubt. close() returns nothing.
        assert await leaving is (True if leave == "disconnect" else None)
        assert session.close_reason == "robot_disconnected"
        assert client.session is None
        assert not client.stop_unconfirmed
        assert "SESSION_NOT_FOUND" not in caplog.text
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_close_during_the_dial_of_start_leaves_no_connection_behind() -> None:
    harness = MemberHarness(Role.USER)
    dialling, gate = asyncio.Event(), asyncio.Event()

    async def slow_connect() -> object:
        dialling.set()
        await gate.wait()
        return await harness.connect()

    client = UserClient(_fast_config(), transport=harness.transport, connect=slow_connect)  # type: ignore[arg-type]
    starting = asyncio.create_task(client.start())
    await asyncio.wait_for(dialling.wait(), PATIENT)
    await client.close()
    gate.set()  # the connection opens after the close
    with pytest.raises(ChannelClosed):
        await starting
    cloud = await harness.accept(timeout=PATIENT)
    await asyncio.wait_for(cloud.closed.wait(), PATIENT)
    tasks = [task.get_name() for task in asyncio.all_tasks()]
    assert not any(name.startswith(("user-watch", "control-reader")) for name in tasks)
    await harness.close()


async def test_a_disconnect_after_the_control_connection_dropped_ends_the_session_here() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        held = _HeldClose(client)
        await cloud.close()  # the cloud service drops the connection
        await asyncio.wait_for(held.entered.wait(), PATIENT)  # the end of the session has begun
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(
            lambda: held.reasons == ["control_lost", "user_requested"], what="the disconnect"
        )
        held.release.set()
        # Nothing of this session moved the robot, so no stop is in doubt.
        assert await asyncio.wait_for(disconnecting, PATIENT) is True
        assert session.close_reason == "control_lost"
        assert client.session is None
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_session_that_ends_during_the_stop_of_a_disconnect_is_not_ended_again() -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="a stop at the robot")
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="robot_disconnected"))
        # The robot never confirmed the stop, and the session is over already.
        assert await asyncio.wait_for(disconnecting, PATIENT) is False
        assert session.close_reason == "robot_disconnected"
        assert not any(isinstance(message, DisconnectRobot) for message in cloud.pending())
        await hs.close()
    finally:
        await client.close()
        await harness.close()
