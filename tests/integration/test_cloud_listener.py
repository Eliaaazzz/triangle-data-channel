"""The listener of the cloud service on real sockets.

It serves the address its own Players dial. A connection that never becomes a WebSocket
leaves one line in the log.
"""

from __future__ import annotations

import asyncio
import logging
import socket

import pytest

from cloud_service.app import serve
from cloud_service.config import CloudConfig
from common.control import connect_websocket
from common.errors import ErrorCode
from common.protocol import Error, PlayerHello
from tests.helpers import eventually

SECRET = "listener-test-secret-0123456789abcdef"


def ipv6_loopback_works() -> bool:
    """True when this machine has IPv6 and can bind a socket to ``::1``."""
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6) as probe:
            probe.bind(("::1", 0))
    except OSError:
        return False
    return True


async def test_a_player_reaches_a_server_that_listens_on_the_ipv6_wildcard() -> None:
    """A cloud service that listens on ``::`` is reachable at the dial back URL of its Players."""
    if not ipv6_loopback_works():
        pytest.skip("this machine has no IPv6 loopback")
    await a_player_gets_through(
        CloudConfig(auth_secret=SECRET, host="::", port=0, allow_insecure=True)
    )


async def test_a_player_reaches_a_server_on_both_families_at_ports_the_system_picks() -> None:
    """A cloud service on the empty host is reachable at the dial back URL of its Players.

    Its IPv4 and IPv6 listeners each get a port of their own, and the URL carries the port of the
    listener that its host (127.0.0.1) reaches.
    """
    # The empty host listens on IPv4 and IPv6, and each of the two listeners gets a port.
    # asyncio lists them in an order that follows the hash seed: PYTHONHASHSEED=0 puts IPv6
    # first. The unit test of the choice of port in test_cloud_app.py sees both orders.
    await a_player_gets_through(
        CloudConfig(auth_secret=SECRET, host="", port=0, allow_insecure=True)
    )


async def a_player_gets_through(config: CloudConfig) -> None:
    """Serve ``config``, and check that a Player reaches it at its dial back URL.

    The ``player_hello`` names a made up session, so the answer is ``UNAUTHORIZED``.
    """
    async with serve(config) as cloud:
        channel = await connect_websocket(config.dial_back_url(cloud.port))
        try:
            await channel.send(PlayerHello(session_id="none", token="none", public_key="key"))
            answer = await channel.receive()  # any answer shows that the Player got through
        finally:
            await channel.close()
    assert isinstance(answer, Error)
    assert answer.code == ErrorCode.UNAUTHORIZED.value


def transport_lines(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """The log records of the WebSocket listener, from logger ``cloud.websocket``."""
    return [record for record in caplog.records if record.name == "cloud.websocket"]


async def test_a_probe_that_connects_and_leaves_is_one_warning_line_in_the_log(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A probe that connects and leaves makes one warning line in the log, with no traceback."""
    # A port scanner or a health check opens the port and leaves without a request.
    config = CloudConfig(auth_secret=SECRET, host="127.0.0.1", port=0)
    async with serve(config) as cloud:
        # Open a TCP connection and close it again at once.
        _, writer = await asyncio.open_connection("127.0.0.1", cloud.port)
        writer.close()
        await writer.wait_closed()
        # Wait for the listener to log the probe, while the service still runs.
        await eventually(lambda: bool(transport_lines(caplog)), what="the probe logged")
    # The probe left exactly one record: a warning, with no traceback.
    [line] = transport_lines(caplog)
    assert line.levelno == logging.WARNING
    assert line.getMessage() == "dropped a connection that did not complete the WebSocket handshake"
    assert line.exc_info is None
    assert "Traceback" not in caplog.text
