"""The listener of the cloud service on real sockets: the address its own Players dial."""

from __future__ import annotations

import socket

import pytest

from cloud_service.app import serve
from cloud_service.config import CloudConfig
from common.control import connect_websocket
from common.errors import ErrorCode
from common.protocol import Error, PlayerHello

SECRET = "listener-test-secret-0123456789abcdef"


def ipv6_loopback_works() -> bool:
    if not socket.has_ipv6:
        return False
    try:
        with socket.socket(socket.AF_INET6) as probe:
            probe.bind(("::1", 0))
    except OSError:
        return False
    return True


async def test_a_player_reaches_a_server_that_listens_on_the_ipv6_wildcard() -> None:
    if not ipv6_loopback_works():
        pytest.skip("this machine has no IPv6 loopback")
    config = CloudConfig(auth_secret=SECRET, host="::", port=0, allow_insecure=True)
    async with serve(config) as cloud:
        channel = await connect_websocket(config.dial_back_url(cloud.port))
        try:
            await channel.send(PlayerHello(session_id="none", token="none", public_key="key"))
            answer = await channel.receive()  # any answer shows that the Player got through
        finally:
            await channel.close()
    assert isinstance(answer, Error)
    assert answer.code == ErrorCode.UNAUTHORIZED.value
