"""``UserClient`` releases its connection and its tasks, whoever closes it and however."""

from __future__ import annotations

import asyncio

import pytest

from common.protocol import Hello, Welcome
from common.topics import Role
from tests.harness import CloudEnd, MemberHarness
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


class _HeldClose:
    """Holds back the release of the client's mesh participant until ``release`` is set."""

    def __init__(self, client: UserClient) -> None:
        self.entered, self.release = asyncio.Event(), asyncio.Event()
        participant = client._participant
        assert participant is not None
        close = participant.close

        async def held(reason: str = "local_close", detail: str = "") -> None:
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
