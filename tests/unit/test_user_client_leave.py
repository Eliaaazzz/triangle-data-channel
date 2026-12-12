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
    """A robot that was last seen moving is told to stop even after the session lost it, because the
    link towards it may still work. The stop stays unconfirmed.
    """
    # A mesh that declares a peer lost after one second of silence, and a client with a short wait
    # for the stop.
    harness = MemberHarness(Role.USER, command_ttl=0.3, timings=QUICK_LOSS)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        # Open a session whose robot reports itself moving and never confirms a stop.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)  # moving on its own: this session sent nothing
        # Drop what the robot publishes towards the user, and wait until the session sees the robot
        # as lost.
        harness.network.block(hs.endpoints[Role.ROBOT], hs.endpoint)
        await eventually(lambda: session.robot is None, what="the loss of the robot")

        # Disconnect. The client still asks the robot to stop and then asks the cloud service to end
        # the session.
        disconnecting = asyncio.create_task(client.disconnect())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        # The disconnect reports the stop as unconfirmed, though the stop command went out on the
        # link that still worked.
        assert await disconnecting is False
        assert _stops(hs) != []  # the link to the robot still worked
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_drive_while_the_session_ends_makes_the_disconnect_unconfirmed() -> None:
    """A drive that goes out while the session ends makes the disconnect report an unconfirmed stop,
    and the session still owes a stop.
    """
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        # Open a session with a robot that is idle.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        hs.robot.set_status_provider(_RobotHolder(moving=False, armed=True, epoch=1).fields)
        await eventually(lambda: session.robot is not None and session.robot.armed)

        # Start to leave. The client asks the cloud service to end the session, and no stop is
        # needed yet.
        disconnecting = asyncio.create_task(client.disconnect())  # nothing to stop yet
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await session.drive("forward")  # another task of the program, a moment too late
        # Answer the request. The disconnect reports an unconfirmed stop, because a motion went out
        # after the client checked, and the session still owes a stop.
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        assert await disconnecting is False
        assert session.stop_owed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


@pytest.mark.parametrize("moving", [True, False])
async def test_a_close_remembers_whether_it_left_a_stop_unconfirmed(moving: bool) -> None:
    """``close`` remembers whether it left a stop unconfirmed: true when the robot was moving and
    never confirmed, false otherwise.
    """
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        # Open a session. In the moving case the robot reports motion and never confirms a stop.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        if moving:
            await _moving_and_deaf(hs, session)
        assert client.stop_unconfirmed is False
        # Close the client, which ends the session. Answer the request to end it.
        closing = asyncio.create_task(client.close())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        await closing
        # The client remembers a stop in doubt only when the robot was moving.
        assert client.stop_unconfirmed is moving
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_an_unconfirmed_stop_outlives_an_interrupted_disconnect() -> None:
    """A stop that nobody confirmed is still remembered when Ctrl+C interrupts ``disconnect`` after
    the session ended.
    """
    # Ctrl+C at that moment: close() then finds no session to learn the outcome from.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(
        harness, _fast_config(stop_confirm_timeout=UNCONFIRMED)
    )
    try:
        # Open a session with a robot that moves and never confirms a stop.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        # Start to leave. The cloud service ends the session with a notice once it has the request.
        disconnecting = asyncio.create_task(client.disconnect())
        await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="user_requested"))
        # Wait for the end of the session, then cancel the disconnect, as Ctrl+C would.
        await eventually(lambda: client.session is None, what="the end of the session")
        disconnecting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        # A later ``close`` has no session left to learn the outcome from, yet it still knows that
        # the stop was unconfirmed.
        await client.close()
        assert client.stop_unconfirmed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_an_unconfirmed_stop_outlives_an_interrupt_while_the_stop_still_waits() -> None:
    """A stop that nobody confirmed is still remembered when the session ends while the stop waits
    and Ctrl+C interrupts the disconnect.
    """
    # The session ends while the stop waits, and Ctrl+C comes before that wait returns.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness, _fast_config(stop_confirm_timeout=PATIENT))
    try:
        # Open a session with a robot that moves and never confirms a stop.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        # Start to disconnect and wait until the client sent its stop.
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="the stop")

        def interrupt(event: SessionEvent) -> None:
            """Cancel the disconnect when the session closes, as the first Ctrl+C would."""
            if event.kind == EVENT_CLOSED:
                disconnecting.cancel()  # what asyncio.run does at the first Ctrl+C

        # Install the listener, then end the session from the side of the cloud service while the
        # stop waits.
        session.add_listener(interrupt)
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="robot_disconnected"))
        # The disconnect ends cancelled, and a later ``close`` still knows that the stop was
        # unconfirmed.
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        await client.close()
        assert client.stop_unconfirmed
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_close_repeats_a_stop_that_an_interrupt_cut_short_while_the_session_lasts() -> None:
    """When Ctrl+C cuts a stop short while the session lasts, ``close`` sends the stop again and
    learns the outcome itself.
    """
    # close() still sees the session, so it asks again and learns the outcome itself.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness, _fast_config(stop_confirm_timeout=PATIENT))
    try:
        # Open a session with a robot that moves and does not answer stops.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        # Start to disconnect, wait until a stop is out, then cancel the disconnect as Ctrl+C would.
        # The session lasts.
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="the stop")
        disconnecting.cancel()  # Ctrl+C while the stop waits
        with pytest.raises(asyncio.CancelledError):
            await disconnecting
        assert client.session is session
        # Note how many stops went out, then let the robot hear again and confirm stops.
        sent = len(_stops(hs))
        hs.robot.set_status_provider(_RobotHolder().fields)  # the robot hears again and stops
        hs.answer_stops()
        # ``close`` sends the stop again and then ends the session. Answer the request to end it.
        closing = asyncio.create_task(client.close())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        await cloud.send(Disconnected(req_id=request.req_id, session_id=request.session_id))
        await closing
        # The stop of ``close`` went out and was confirmed, so nothing is left unconfirmed.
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
    """A session that the cloud service ended before it read the disconnect request is over.

    ``disconnect`` and ``close`` both accept that, in either order of the end notice and the error
    reply.
    """
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        # Open a session and start to leave it, with ``disconnect`` or with ``close``.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        leaving = asyncio.create_task(getattr(client, leave)())
        request = await cloud.expect(DisconnectRobot, timeout=PATIENT)
        # Build the end notice and the error that answers the request. The cloud service has
        # forgotten the session already.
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
        # The session is closed with the reason of the cloud service, the client has no session
        # left, and the refusal does not appear in the log.
        assert session.close_reason == "robot_disconnected"
        assert client.session is None
        assert not client.stop_unconfirmed
        assert "SESSION_NOT_FOUND" not in caplog.text
        await hs.close()
    finally:
        await client.close()
        await harness.close()


async def test_a_close_during_the_dial_of_start_leaves_no_connection_behind() -> None:
    """A ``close`` during the dial of ``start`` leaves no connection and no task behind."""
    harness = MemberHarness(Role.USER)
    # A gate that holds the dial open, so the test can close the client during it.
    dialling, gate = asyncio.Event(), asyncio.Event()

    async def slow_connect() -> object:
        """Say that dialing began, wait for the gate, then open the connection."""
        dialling.set()
        await gate.wait()
        return await harness.connect()

    # Start the client, which dials through the slow connector.
    client = UserClient(_fast_config(), transport=harness.transport, connect=slow_connect)  # type: ignore[arg-type]
    starting = asyncio.create_task(client.start())
    await asyncio.wait_for(dialling.wait(), PATIENT)
    # Close the client in the middle of the dial, then let the connection open.
    await client.close()
    gate.set()  # the connection opens after the close
    # ``start`` fails with ``ChannelClosed``. The cloud service sees the connection that opened late
    # being closed.
    with pytest.raises(ChannelClosed):
        await starting
    cloud = await harness.accept(timeout=PATIENT)
    await asyncio.wait_for(cloud.closed.wait(), PATIENT)
    # No task of the client is left.
    tasks = [task.get_name() for task in asyncio.all_tasks()]
    assert not any(name.startswith(("user-watch", "control-reader")) for name in tasks)
    await harness.close()


async def test_a_disconnect_after_the_control_connection_dropped_ends_the_session_here() -> None:
    """A ``disconnect`` after the control connection dropped still ends the session on this side,
    and the close reason stays ``control_lost``.
    """
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        # Open a session, then hold back the release of the session that the loss of the control
        # connection starts.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        held = _HeldClose(client)
        # The cloud service drops the control connection, which starts the end of the session. Wait
        # until that end has begun.
        await cloud.close()  # the cloud service drops the connection
        await asyncio.wait_for(held.entered.wait(), PATIENT)  # the end of the session has begun
        # Disconnect while that end is under way. This asks to end the session as well.
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(
            lambda: held.reasons == ["control_lost", "user_requested"], what="the disconnect"
        )
        # Let the release go, so that both ends of the session finish.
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
    """A session that ends while ``disconnect`` waits for its stop is not ended a second time, so no
    ``DisconnectRobot`` request is sent.
    """
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    client, cloud, hello = await _start_client(harness)
    try:
        # Open a session with a robot that moves and never confirms a stop.
        hs, session = await _connect_session(harness, client, cloud, hello.public_key)
        await _moving_and_deaf(hs, session)
        # Start to disconnect and wait until the stop is out.
        disconnecting = asyncio.create_task(client.disconnect())
        await eventually(lambda: _stops(hs) != [], what="a stop at the robot")
        # The cloud service ends the session while the stop waits.
        await cloud.send(SessionClosed(session_id=hs.session_id, reason="robot_disconnected"))
        # The robot never confirmed the stop, and the session is over already.
        assert await asyncio.wait_for(disconnecting, PATIENT) is False
        # The close reason is the one of the cloud service, and the client sent no request to end a
        # session that was over.
        assert session.close_reason == "robot_disconnected"
        assert not any(isinstance(message, DisconnectRobot) for message in cloud.pending())
        await hs.close()
    finally:
        await client.close()
        await harness.close()
