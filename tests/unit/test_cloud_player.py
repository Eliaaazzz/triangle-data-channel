"""The Player: sensor classification and the runtime that joins one session."""

from __future__ import annotations

import asyncio
import math
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest

from cloud_service.player import PLAYER_SESSION_ENV
from cloud_service.player.processing import (
    STATUS_CRITICAL,
    STATUS_INVALID,
    STATUS_NORMAL,
    STATUS_WARNING,
    Thresholds,
    classify,
    process,
)
from cloud_service.player.runtime import (
    EXIT_CONTROL_LOST,
    EXIT_OK,
    EXIT_REJECTED,
    PlayerConfig,
    PlayerRuntime,
)
from common.auth import PLAYER_TOKEN_ENV
from common.config import ClientNetworkConfig
from common.errors import CloseReason, ConfigError, ErrorCode
from common.protocol import Error, PlayerHello
from common.topics import Role, Topic
from tests.harness import CloudEnd, MemberHarness
from tests.helpers import SESSION_ID, eventually

TOKEN = "one-time-token"
WAIT = 3.0


# ------------------------------------------------------------------------------ processing


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        (25.5, STATUS_NORMAL),
        (0, STATUS_NORMAL),
        (-40.0, STATUS_NORMAL),
        (29.999, STATUS_NORMAL),
        (30.0, STATUS_WARNING),
        (35, STATUS_WARNING),
        (39.999, STATUS_WARNING),
        (40.0, STATUS_CRITICAL),
        (1e9, STATUS_CRITICAL),
        (10**400, STATUS_CRITICAL),  # too large for a float, and still a number
        (-(10**400), STATUS_NORMAL),
        (None, STATUS_INVALID),
        ("25.5", STATUS_INVALID),
        (True, STATUS_INVALID),
        (math.nan, STATUS_INVALID),
        (math.inf, STATUS_INVALID),
        ([25.5], STATUS_INVALID),
    ],
)
def test_classify(state: object, expected: str) -> None:
    assert classify(state, Thresholds()) == expected


def test_process_matches_the_brief_and_keeps_other_fields() -> None:
    assert process({"state": 25.5}, Thresholds()) == {"state": 25.5, "status": "normal"}
    assert process({"state": 45, "unit": "C"}, Thresholds()) == {
        "state": 45,
        "unit": "C",
        "status": "critical",
    }
    assert process({}, Thresholds()) == {"status": "invalid"}


def test_custom_thresholds_and_their_validation() -> None:
    assert classify(12, Thresholds(warning=10, critical=20)) == STATUS_WARNING
    with pytest.raises(ConfigError):
        Thresholds(warning=40, critical=30)
    with pytest.raises(ConfigError):
        Thresholds(warning=math.nan, critical=30)


# ---------------------------------------------------------------------------------- config


def test_config_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(PLAYER_SESSION_ENV, "abc")
    monkeypatch.setenv(PLAYER_TOKEN_ENV, TOKEN)
    monkeypatch.setenv("MESH_PLAYER_WARNING_THRESHOLD", "10")
    monkeypatch.setenv("MESH_PLAYER_CRITICAL_THRESHOLD", "20")
    monkeypatch.setenv("MESH_CLOUD_URL", "ws://127.0.0.1:9")
    config = PlayerConfig.from_env()
    assert (config.session_id, config.token) == ("abc", TOKEN)
    assert config.thresholds == Thresholds(10, 20)
    assert config.network.cloud_url == "ws://127.0.0.1:9"
    assert TOKEN not in repr(config)


def test_a_player_started_by_hand_gets_a_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PLAYER_SESSION_ENV, raising=False)
    monkeypatch.delenv(PLAYER_TOKEN_ENV, raising=False)
    with pytest.raises(ConfigError, match=PLAYER_TOKEN_ENV):
        PlayerConfig.from_env()


def test_a_player_never_sends_its_token_in_clear_text_to_another_machine() -> None:
    remote = ClientNetworkConfig(cloud_url="ws://cloud.example:8765")
    with pytest.raises(ConfigError, match="without TLS"):
        PlayerConfig(session_id=SESSION_ID, token=TOKEN, network=remote)
    # TLS lifts the refusal, and so does the explicit word of whoever runs the server.
    for allowed in (
        replace(remote, cloud_url="wss://cloud.example:8765"),
        replace(remote, allow_insecure=True),
        ClientNetworkConfig(cloud_url="ws://127.0.0.1:8765"),
    ):
        assert PlayerConfig(session_id=SESSION_ID, token=TOKEN, network=allowed).network is allowed


# --------------------------------------------------------------------------------- runtime


class Rig:
    def __init__(self) -> None:
        self.harness = MemberHarness(Role.PLAYER)
        self.runtime = PlayerRuntime(
            PlayerConfig(session_id=SESSION_ID, token=TOKEN),
            transport=self.harness.transport,
            connect=self.harness.connect,
        )
        self.run = asyncio.create_task(self.runtime.run())
        self.cloud: CloudEnd

    async def hello(self) -> PlayerHello:
        self.cloud = await self.harness.accept()
        return await self.cloud.expect(PlayerHello)

    async def exit_code(self) -> int:
        return await asyncio.wait_for(self.run, WAIT)


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    rig = Rig()
    try:
        yield rig
    finally:
        rig.runtime.stop()
        await asyncio.gather(rig.run, return_exceptions=True)
        await rig.harness.close()


async def test_the_player_introduces_itself_with_session_and_token(rig: Rig) -> None:
    hello = await rig.hello()
    assert (hello.session_id, hello.token) == (SESSION_ID, TOKEN)
    assert hello.public_key == rig.runtime.public_key


async def test_sensor_samples_are_classified_and_republished_for_the_user(rig: Rig) -> None:
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    first = await session.robot.publish(Topic.SENSOR, {"state": 25.5})
    second = await session.robot.publish(Topic.SENSOR, {"state": 41.0})
    third = await session.robot.publish(Topic.SENSOR, {"state": "broken"})
    user = session.inbox[Role.USER]
    await eventually(lambda: len(user.payloads(Topic.PROCESSED)) == 3, what="processed")
    assert user.payloads(Topic.PROCESSED, Role.PLAYER) == [
        {"state": 25.5, "status": "normal"},
        {"state": 41.0, "status": "critical"},
        {"state": "broken", "status": "invalid"},
    ]
    # ``ref`` pairs each result with its sample.
    refs = [m.ref for m in user.messages if m.topic is Topic.PROCESSED]
    assert refs == [first, second, third]
    # The matrix keeps processed data away from the robot.
    assert session.inbox[Role.ROBOT].payloads(Topic.PROCESSED) == []
    assert rig.runtime.processed == 3


async def test_the_player_exits_cleanly_when_the_session_closes(rig: Rig) -> None:
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await rig.harness.close_session(rig.cloud, session, CloseReason.USER_REQUESTED.value)
    assert await rig.exit_code() == EXIT_OK
    await eventually(lambda: rig.cloud.channel.closed, what="control connection closed")


async def test_a_refusal_by_the_cloud_ends_the_player(rig: Rig) -> None:
    await rig.hello()
    await rig.cloud.send(Error(code=ErrorCode.UNAUTHORIZED.value, message="invalid player token"))
    assert await rig.exit_code() == EXIT_REJECTED


async def test_losing_the_cloud_ends_the_player_and_its_mesh_session(rig: Rig) -> None:
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await rig.cloud.close()
    assert await rig.exit_code() == EXIT_CONTROL_LOST
    # The peers learn at once that the Player left: it said goodbye on the mesh.
    await eventually(lambda: not session.user.peer_alive(Role.PLAYER), what="user sees it")
    await eventually(lambda: not session.robot.peer_alive(Role.PLAYER), what="robot sees it")


async def test_stop_leaves_the_session_and_returns(rig: Rig) -> None:
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    rig.runtime.stop()
    assert await rig.exit_code() == EXIT_OK
    await eventually(lambda: not session.user.peer_alive(Role.PLAYER), what="user sees it")
    assert rig.harness.network.node_count == 2  # only the two played members remain


async def test_malformed_control_messages_are_skipped(rig: Rig) -> None:
    hello = await rig.hello()
    await rig.cloud.channel.send_raw("{not json")
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await session.robot.publish(Topic.SENSOR, {"state": 1})
    await eventually(lambda: rig.runtime.processed == 1, what="still serving")


async def test_an_unreachable_cloud_is_reported_as_an_exit_code() -> None:
    harness = MemberHarness(Role.PLAYER)
    harness.refuse_connections = True
    runtime = PlayerRuntime(
        PlayerConfig(session_id=SESSION_ID, token=TOKEN),
        transport=harness.transport,
        connect=harness.connect,
    )
    try:
        assert await runtime.run() == EXIT_CONTROL_LOST
    finally:
        await harness.close()
