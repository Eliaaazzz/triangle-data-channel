"""Failures that arrive at an awkward moment: during a shutdown, or several at once."""

from __future__ import annotations

import asyncio
import logging

import pytest

from cloud_service.server import CLOSE_GOING_AWAY
from cloud_service.sessions import _finish_all
from common.errors import CloseReason, CloudError, ErrorCode
from common.protocol import ConnectRobot, Register, Registered, SessionOffer, SessionReady
from tests.helpers import ROBOT_ID, eventually
from tests.system import (
    PLAYER_ENDPOINT,
    ROBOT_KEY,
    InProcessCloud,
    StallingChannel,
    closed_with,
    failed_with,
    fast_cloud_config,
    scripted_player,
    scripted_robot,
    stalling_robot,
    stalling_user,
)
from tests.unit.test_cloud_server import GatedCloseChannel

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}


def errors_logged(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]


# ----------------------------------------------------------------- a robot registers again


async def test_the_server_closing_while_a_robot_registers_again_ends_without_an_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    config = fast_cloud_config(member_send_timeout=5.0, **PATIENT)
    async with InProcessCloud(config) as cloud:
        stale = await scripted_robot(cloud)
        client, server_end = StallingChannel.pair("client-2", "cloud")
        server_end.hold_on = Registered  # the answer to the second registration is held back
        again = await cloud.scripted_on(client, server_end)
        await again.send(
            Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY)
        )
        await asyncio.wait_for(server_end.holding.wait(), 2.0)

        with caplog.at_level(logging.INFO, logger="cloud"):
            await cloud.server.close()  # runs to its end while the registration still waits
            server_end.release.set()
            await eventually(lambda: cloud.server.connection_count == 0, what="handlers ended")

        assert errors_logged(caplog) == []
        assert "connection handler failed" not in caplog.text
        await asyncio.wait_for(stale.closed.wait(), 2.0)  # the replaced connection is closed


async def test_a_registration_that_ends_while_the_server_is_still_closing_leaves_the_close_to_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    config = fast_cloud_config(member_send_timeout=5.0, **PATIENT)
    async with InProcessCloud(config) as cloud:
        client, stale_end = GatedCloseChannel.pair("client-1", "cloud")
        client.close_gate.set()  # only the close of the server's end is held
        stale = await cloud.scripted_on(client, stale_end)
        await stale.send(
            Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY)
        )
        await stale.expect(Registered)
        client, server_end = StallingChannel.pair("client-2", "cloud")
        server_end.hold_on = Registered
        again = await cloud.scripted_on(client, server_end)
        await again.send(
            Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY)
        )
        await asyncio.wait_for(server_end.holding.wait(), 2.0)

        closing = asyncio.create_task(cloud.server.close())
        await asyncio.wait_for(stale_end.close_started.wait(), 2.0)  # the shutdown waits here
        server_end.release.set()
        await eventually(lambda: cloud.server.connection_count == 1, what="registration ended")
        assert not closing.done()
        assert stale_end.close_calls == [(CLOSE_GOING_AWAY, "server shutdown")]

        stale_end.close_gate.set()
        await asyncio.wait_for(closing, 2.0)
        await asyncio.wait_for(stale.closed.wait(), 2.0)
        assert errors_logged(caplog) == []


async def test_a_registration_that_replaces_a_connection_still_closes_it_while_the_server_runs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with InProcessCloud(fast_cloud_config(**PATIENT)) as cloud:
        stale = await scripted_robot(cloud)
        await scripted_robot(cloud)  # the same robot id and instance, on a new connection
        await asyncio.wait_for(stale.closed.wait(), 2.0)
        assert errors_logged(caplog) == []


# ------------------------------------------------------------- steps that fail side by side


async def _fails(message: str) -> None:
    raise CloudError(ErrorCode.PEER_SETUP_FAILED, message)


async def _succeeds() -> None:
    return None


async def test_finish_all_raises_the_first_failure_and_logs_every_other_one(
    caplog: pytest.LogCaptureFixture,
) -> None:
    steps = (_fails("first step"), _succeeds(), _fails("second step"), _fails("third"))
    with (
        caplog.at_level(logging.DEBUG, logger="cloud.sessions"),
        pytest.raises(CloudError, match="first step"),
    ):
        await _finish_all(*steps)
    dropped = [r for r in caplog.records if r.name == "cloud.sessions"]
    assert [r.levelno for r in dropped] == [logging.DEBUG, logging.DEBUG]
    assert "second step" in dropped[0].getMessage()
    assert "third" in dropped[1].getMessage()


async def test_finish_all_logs_nothing_when_at_most_one_step_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.DEBUG, logger="cloud.sessions"):
        await _finish_all(_succeeds(), _succeeds())
        with pytest.raises(CloudError, match="alone"):
            await _finish_all(_succeeds(), _fails("alone"))
    assert not [r for r in caplog.records if r.name == "cloud.sessions"]


async def test_two_offers_that_fail_leave_the_second_failure_in_the_debug_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    config = fast_cloud_config(member_send_timeout=5.0, **PATIENT)
    async with InProcessCloud(config) as cloud:
        cloud.launcher.silent = True
        _, robot_link = await stalling_robot(cloud)
        user, user_link = await stalling_user(cloud)
        robot_link.fail_on = user_link.fail_on = SessionOffer
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        player, spec = await scripted_player(cloud)
        await player.expect(SessionOffer)

        with caplog.at_level(logging.DEBUG, logger="cloud.sessions"):
            await player.send(SessionReady(session_id=spec.session_id, endpoint=PLAYER_ENDPOINT))
            await closed_with(user, CloseReason.SETUP_FAILED)
            error = await failed_with(user, ErrorCode.PEER_SETUP_FAILED)
        assert "the robot is unreachable" in error.message  # the offers go out robot first
        dropped = [
            r.getMessage()
            for r in caplog.records
            if r.levelno == logging.DEBUG and "the user is unreachable" in r.getMessage()
        ]
        assert len(dropped) == 1
