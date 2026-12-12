"""The cloud service as a whole: the lifetime of its server, and what its listener logs."""

from __future__ import annotations

import logging
import socket

import pytest

from cloud_service.app import _local_port
from cloud_service.app import _transport_logger as listener_log
from common.errors import CloseReason, ErrorCode
from tests.system import (
    InProcessCloud,
    closed_with,
    fast_cloud_config,
    nothing_left_behind,
    scripted_robot,
    scripted_session,
    scripted_user,
)
from tests.unit.test_cloud_server import refused

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}


async def test_a_server_in_an_async_with_block_serves_until_the_block_ends() -> None:
    cloud = InProcessCloud(fast_cloud_config(**PATIENT))
    try:
        async with cloud.server as server:
            assert server is cloud.server
            robot, user = await scripted_robot(cloud), await scripted_user(cloud)
            player, _ = await scripted_session(cloud, robot, user)

        # Leaving the block stopped the server: the session ended and its Player stopped.
        for member in (robot, player, user):
            await closed_with(member, CloseReason.SERVER_SHUTDOWN)
        await nothing_left_behind(cloud)
        await refused(await cloud.scripted(), ErrorCode.SERVER_SHUTDOWN)
    finally:
        await cloud.close()


class Listening:
    """What the listener tells of one of its sockets."""

    def __init__(self, family: socket.AddressFamily, port: int) -> None:
        self.family = family
        self.port = port

    def getsockname(self) -> tuple[str, int]:
        return ("", self.port)


BOTH = (Listening(socket.AF_INET6, 6), Listening(socket.AF_INET, 4))


@pytest.mark.parametrize(
    ("sockets", "host", "port"),
    [
        (BOTH, "127.0.0.1", 4),
        (BOTH, "::1", 6),
        (BOTH, "localhost", 6),  # its clients try each of its addresses
        (BOTH[:1], "127.0.0.1", 6),  # the one listener there is
    ],
)
def test_the_port_reported_is_that_of_the_listener_the_local_address_reaches(
    sockets: tuple[Listening, ...], host: str, port: int
) -> None:
    # With port 0 each listening socket gets a port of its own.
    assert _local_port(sockets, host) == port  # type: ignore[arg-type]


def log_like_the_library(message: str) -> None:
    """Log ``message`` the way the WebSocket library logs an error: with its traceback."""
    try:
        raise ConnectionResetError("the peer went away")
    except ConnectionResetError:
        listener_log.error(message, exc_info=True)


def test_other_errors_of_the_websocket_library_keep_their_level_and_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Only a failed opening handshake is shortened to one line (see test_cloud_listener.py).
    log_like_the_library("keepalive ping failed")
    [record] = caplog.records
    assert (record.levelno, record.getMessage()) == (logging.ERROR, "keepalive ping failed")
    assert record.exc_info is not None
    assert "ConnectionResetError: the peer went away" in caplog.text
