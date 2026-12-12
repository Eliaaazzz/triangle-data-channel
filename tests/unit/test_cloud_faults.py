"""Faults in the parts the cloud service relies on, and how far each one reaches.

A Player launch that hangs, a launcher or a Player handle that raises, a channel that fails
with an error nobody expects: each fault stays inside its own session or its own connection.
The service logs it, frees what it held and goes on serving everyone else.
"""

from __future__ import annotations

import asyncio
import logging

import pytest

from cloud_service.supervisor import PlayerHandle, PlayerSpec
from common.control import MemoryChannel
from common.errors import CloseReason, ErrorCode
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Heartbeat,
    HeartbeatAck,
    Message,
    Register,
    Registered,
)
from tests.helpers import ROBOT_ID, eventually
from tests.system import (
    ROBOT_KEY,
    InProcessCloud,
    InProcessPlayerHandle,
    closed_with,
    failed_with,
    fast_cloud_config,
    nothing_left_behind,
    scripted_robot,
    scripted_session,
    scripted_user,
)

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}


def logged(caplog: pytest.LogCaptureFixture, text: str) -> list[logging.LogRecord]:
    """The log records whose message contains ``text``."""
    return [record for record in caplog.records if text in record.getMessage()]


class FailingChannel(MemoryChannel):
    """A channel whose ``receive`` raises an error that no handler expects, once armed."""

    def __init__(self, name: str) -> None:
        """Create the channel with no fault armed."""
        super().__init__(name)
        self.fault: Exception | None = None

    async def receive(self) -> Message:
        """Take the next message from the channel, then raise the armed fault, if there is one, in
        place of handing the message over.
        """
        message = await super().receive()
        if self.fault is not None:
            raise self.fault
        return message


# ----------------------------------------------------------------------------- the launch


async def test_a_player_process_that_does_not_start_in_time_fails_the_setup() -> None:
    """A Player process that does not start within ``player_start_timeout`` fails the setup with
    ``PLAYER_SPAWN_FAILED``. The launch is abandoned and the robot is never offered the session.
    """
    config = fast_cloud_config(player_start_timeout=0.2, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.start_gate = asyncio.Event()  # never set: the process never comes up
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        error = await failed_with(user, ErrorCode.PLAYER_SPAWN_FAILED)
        assert error.message == "starting the player process timed out"
        assert cloud.launcher.abandoned_launches == 1  # the launcher was told to give up
        await nothing_left_behind(cloud)
        assert robot.pending() == []  # the robot was never offered the session


async def test_a_setup_that_crashes_answers_the_user_and_frees_robot_and_user_at_once(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A bug in the setup answers the user with an internal error, logs the details, and frees the
    robot and the user for the next session at once.
    """
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        # Prepare a launcher that raises an unexpected error on its first launch and works as usual
        # after that.
        launch = cloud.launcher.launch
        bugs = [RuntimeError("the launcher has a bug")]

        async def launch_with_a_bug(spec: PlayerSpec) -> PlayerHandle:
            """Raise the prepared bug on the first launch, then launch as usual."""
            if bugs:
                raise bugs.pop()
            return await launch(spec)

        monkeypatch.setattr(cloud.launcher, "launch", launch_with_a_bug)
        # Register a robot and a user, then ask for the robot. The launch raises.
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        # The user gets a short generic error. The details go to the log with the traceback.
        error = await failed_with(user, ErrorCode.INTERNAL_ERROR)
        assert error.message == "setup failed"  # the details stay in the log
        [crash] = logged(caplog, "setup crashed")
        assert crash.levelno == logging.ERROR
        assert crash.exc_info is not None
        assert "the launcher has a bug" in caplog.text
        # No session, Player or reservation is left behind.
        await nothing_left_behind(cloud)

        # The robot and the user can start the next session at once.
        await scripted_session(cloud, robot, user, req_id="connect-2")


# ------------------------------------------------------------------------------- the stop


async def test_a_player_that_fails_to_stop_is_logged_and_frees_its_place(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A Player that fails to stop is logged as a failed background task, and its place in the cloud
    service is freed.
    """
    # Make the first stop of a Player finish and then raise an error.
    stop = InProcessPlayerHandle.stop
    faults = [OSError("the process table cannot be read")]

    async def stop_then_fail(handle: InProcessPlayerHandle) -> None:
        """Stop the Player as usual, then raise the prepared error.

        Only the first call has one to raise.
        """
        await stop(handle)
        if faults:
            raise faults.pop()

    monkeypatch.setattr(InProcessPlayerHandle, "stop", stop_then_fail)
    # Run a cloud service with room for one session, and bring up that session.
    async with InProcessCloud(fast_cloud_config(max_sessions=1, **PATIENT)) as cloud:
        robot, user = await scripted_robot(cloud), await scripted_user(cloud)
        player, session_id = await scripted_session(cloud, robot, user)
        # The user ends the session, and all three members are told.
        await user.send(DisconnectRobot(req_id="bye", session_id=session_id))
        for member in (robot, player, user):
            await closed_with(member, CloseReason.USER_REQUESTED)
        await user.expect(Disconnected)

        # The failed stop is logged once as an error of a background task.
        await eventually(lambda: bool(logged(caplog, "background task")), what="failure logged")
        [failure] = logged(caplog, "background task")
        assert failure.getMessage() == f"background task stop-{session_id} failed"
        assert failure.levelno == logging.ERROR
        assert failure.exc_info is not None
        # The failed stop did not keep the place of the session, so a new session fits.
        assert cloud.server.sessions.capacity_in_use == 0
        await scripted_session(cloud, robot, user, req_id="connect-2")  # the one place is free


# ------------------------------------------------------------------------- the connection


async def test_an_unexpected_error_on_one_connection_closes_it_and_spares_the_others(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An unexpected error on one connection closes that connection and releases what it held, and
    the other connections keep working.
    """
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        # Register a robot on a channel that can be armed to fail, and register a second robot.
        client, server_end = FailingChannel.pair("client", "cloud")
        robot = await cloud.scripted_on(client, server_end)
        await robot.send(Register(robot_id=ROBOT_ID, instance_id="i-1", public_key=ROBOT_KEY))
        await robot.expect(Registered)
        other = await scripted_robot(cloud, "jetbot-02", instance="i-2")

        # Arm the first channel. Its next receive raises an error that nobody expects.
        server_end.fault = RuntimeError("the WebSocket library failed")
        await robot.send(Heartbeat(seq=1))
        await asyncio.wait_for(robot.closed.wait(), 2.0)
        # The failure is logged with its traceback, under the label of that connection.
        [failure] = logged(caplog, "connection handler failed")
        assert failure.getMessage().startswith(f"robot:{ROBOT_ID}#")
        assert failure.exc_info is not None
        # The robot behind that connection is marked offline.
        record = cloud.server.registry.get(ROBOT_ID)
        assert record is not None
        assert not record.online  # what the connection held is released

        # The second robot still gets its heartbeat answered.
        await other.send(Heartbeat(seq=1))
        assert (await other.expect(HeartbeatAck)).seq == 1
