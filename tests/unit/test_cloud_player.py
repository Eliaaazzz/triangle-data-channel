"""The Player: sensor classification and the runtime that joins one session."""

from __future__ import annotations

import asyncio
import json
import logging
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
from common.control import ControlChannel, MemoryChannel
from common.errors import CloseReason, ConfigError, ControlConnectError, ErrorCode
from common.participant import MeshParticipant
from common.protocol import Error, HeartbeatAck, PlayerHello
from common.pubsub.base import MAX_FRAME_BYTES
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
    """``classify`` gives normal below 30, warning from 30 up to 40, and critical from 40.

    Anything that is not a finite number (None, text, a boolean, NaN, infinity, a list) is invalid,
    and a whole number too large for a float still counts as a number.
    """
    assert classify(state, Thresholds()) == expected


def test_process_matches_the_brief_and_keeps_other_fields() -> None:
    """``process`` returns the payload with a ``status`` added and every other field kept.

    A payload with no ``state`` gets the status invalid.
    """
    assert process({"state": 25.5}, Thresholds()) == {"state": 25.5, "status": "normal"}
    assert process({"state": 45, "unit": "C"}, Thresholds()) == {
        "state": 45,
        "unit": "C",
        "status": "critical",
    }
    assert process({}, Thresholds()) == {"status": "invalid"}


def test_custom_thresholds_and_their_validation() -> None:
    """Custom thresholds change the result.

    Thresholds that are out of order or not finite are refused with ``ConfigError``.
    """
    assert classify(12, Thresholds(warning=10, critical=20)) == STATUS_WARNING
    with pytest.raises(ConfigError):
        Thresholds(warning=40, critical=30)
    with pytest.raises(ConfigError):
        Thresholds(warning=math.nan, critical=30)


# ---------------------------------------------------------------------------------- config


def test_config_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """``PlayerConfig.from_env`` reads the session, the token, the thresholds and the cloud URL from
    the environment, and keeps the token out of the ``repr`` of the config.
    """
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
    """A Player started by hand, without the session and token that the cloud service sets, gets a
    ``ConfigError`` that names the variables it needs.
    """
    monkeypatch.delenv(PLAYER_SESSION_ENV, raising=False)
    monkeypatch.delenv(PLAYER_TOKEN_ENV, raising=False)
    with pytest.raises(ConfigError, match=PLAYER_TOKEN_ENV):
        PlayerConfig.from_env()


def test_a_player_never_sends_its_token_in_clear_text_to_another_machine() -> None:
    """A Player refuses to send its token over plain ``ws://`` to another machine.

    TLS, an explicit permission or a loopback address lifts the refusal.
    """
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
    """The Player runtime under test, running as a task, with a stand in for the cloud service and
    for the two other session members.
    """

    def __init__(self) -> None:
        """Start a ``PlayerRuntime`` on the in memory transport and run it as a background task."""
        self.harness = MemberHarness(Role.PLAYER)
        self.runtime = PlayerRuntime(
            PlayerConfig(session_id=SESSION_ID, token=TOKEN),
            transport=self.harness.transport,
            connect=self.harness.connect,
        )
        self.run = asyncio.create_task(self.runtime.run())
        self.cloud: CloudEnd

    async def hello(self) -> PlayerHello:
        """Accept the control connection of the Player and return the ``PlayerHello`` it sends
        first.
        """
        self.cloud = await self.harness.accept()
        return await self.cloud.expect(PlayerHello)

    async def exit_code(self) -> int:
        """Wait up to ``WAIT`` seconds for the run to end and return its exit code."""
        return await asyncio.wait_for(self.run, WAIT)


@pytest.fixture
async def rig() -> AsyncIterator[Rig]:
    """A running Player.

    After the test it stops the Player and closes everything the harness opened.
    """
    rig = Rig()
    try:
        yield rig
    finally:
        rig.runtime.stop()
        await asyncio.gather(rig.run, return_exceptions=True)
        await rig.harness.close()


async def test_the_player_introduces_itself_with_session_and_token(rig: Rig) -> None:
    """The Player introduces itself with the session id and the token it was given, and its public
    key.
    """
    hello = await rig.hello()
    assert (hello.session_id, hello.token) == (SESSION_ID, TOKEN)
    assert hello.public_key == rig.runtime.public_key


async def test_sensor_samples_are_classified_and_republished_for_the_user(rig: Rig) -> None:
    """A sensor sample from the robot reaches the user as a processed message with a status.

    The field ``ref`` ties each answer to its sample, and the robot never receives them.
    """
    # Bring the Player into a session with a scripted robot and user.
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    # The robot sends three samples: a normal one, a critical one and one with a broken state.
    first = await session.robot.publish(Topic.SENSOR, {"state": 25.5})
    second = await session.robot.publish(Topic.SENSOR, {"state": 41.0})
    third = await session.robot.publish(Topic.SENSOR, {"state": "broken"})
    user = session.inbox[Role.USER]
    # Wait until the user has received the three processed answers.
    await eventually(lambda: len(user.payloads(Topic.PROCESSED)) == 3, what="processed")
    # Each answer is the sample plus the status that the thresholds give it.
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
    """When the session closes, the Player exits with
    ``EXIT_OK`` and closes its control connection.
    """
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await rig.harness.close_session(rig.cloud, session, CloseReason.USER_REQUESTED.value)
    assert await rig.exit_code() == EXIT_OK
    await eventually(lambda: rig.cloud.channel.closed, what="control connection closed")


async def test_a_refusal_by_the_cloud_ends_the_player(rig: Rig) -> None:
    """An error from the cloud service ends the Player with ``EXIT_REJECTED``."""
    await rig.hello()
    await rig.cloud.send(Error(code=ErrorCode.UNAUTHORIZED.value, message="invalid player token"))
    assert await rig.exit_code() == EXIT_REJECTED


async def test_losing_the_cloud_ends_the_player_and_its_mesh_session(rig: Rig) -> None:
    """When the cloud service drops the control connection, the Player exits with
    ``EXIT_CONTROL_LOST``. It says goodbye on the mesh first, so its peers see it leave.
    """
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
    """``stop`` makes the Player leave the session and return ``EXIT_OK``.

    Only the nodes of the two other members remain on the network.
    """
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    rig.runtime.stop()
    assert await rig.exit_code() == EXIT_OK
    await eventually(lambda: not session.user.peer_alive(Role.PLAYER), what="user sees it")
    assert rig.harness.network.node_count == 2  # only the two played members remain


async def test_malformed_control_messages_are_skipped(rig: Rig) -> None:
    """A control message that is not valid JSON is skipped, and the Player keeps serving the
    session.
    """
    hello = await rig.hello()
    await rig.cloud.channel.send_raw("{not json")
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await session.robot.publish(Topic.SENSOR, {"state": 1})
    await eventually(lambda: rig.runtime.processed == 1, what="still serving")


async def test_a_control_message_meant_for_a_robot_is_ignored_and_the_player_serves_on(
    rig: Rig, caplog: pytest.LogCaptureFixture
) -> None:
    """A control message that is meant for robots (a heartbeat acknowledgement) is ignored with a
    debug line, and the Player keeps serving.
    """
    caplog.set_level(logging.DEBUG, logger=f"player:{SESSION_ID}")
    hello = await rig.hello()
    await rig.cloud.send(HeartbeatAck(seq=1))  # the cloud service sends these to robots only
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    await session.robot.publish(Topic.SENSOR, {"state": 1})
    await eventually(lambda: rig.runtime.processed == 1, what="still serving")
    assert "ignored unexpected heartbeat_ack" in caplog.text


async def test_an_unreachable_cloud_is_reported_as_an_exit_code() -> None:
    """A Player that cannot reach the cloud service returns ``EXIT_CONTROL_LOST``."""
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


async def test_a_stop_during_a_slow_connect_abandons_the_attempt_and_ends_the_run() -> None:
    """A stop that arrives while the connection is still opening cancels the attempt and ends the
    run with ``EXIT_OK``.
    """
    harness = MemberHarness(Role.PLAYER)
    connecting = asyncio.Event()
    abandoned = asyncio.Event()

    async def never_connects() -> object:
        """Report that the attempt began, then wait until it is cancelled and record the
        cancellation.
        """
        connecting.set()
        try:
            await asyncio.Event().wait()
        finally:
            abandoned.set()
        raise ControlConnectError("unreachable")

    # Build a Player whose connection attempt never finishes.
    runtime = PlayerRuntime(
        PlayerConfig(session_id=SESSION_ID, token=TOKEN),
        transport=harness.transport,
        connect=never_connects,  # type: ignore[arg-type]
    )
    run = asyncio.create_task(runtime.run())
    try:
        # Wait until the Player is connecting, then ask it to stop.
        await asyncio.wait_for(connecting.wait(), WAIT)
        runtime.stop()
        # The run ends with ``EXIT_OK`` and the hanging attempt was cancelled.
        assert await asyncio.wait_for(run, WAIT) == EXIT_OK
        assert abandoned.is_set()  # the connection attempt was cancelled
    finally:
        # Leave nothing running, whatever the outcome.
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()


async def test_a_stop_that_arrives_with_the_connection_sends_no_hello() -> None:
    """A stop that is set before ``run`` starts ends the run, although the connection opens at the
    same moment. The Player lets go of that connection and never sends its hello.
    """
    harness = MemberHarness(Role.PLAYER)
    runtime = PlayerRuntime(
        PlayerConfig(session_id=SESSION_ID, token=TOKEN),
        transport=harness.transport,
        connect=harness.connect,
    )
    runtime.stop()  # before the connection exists
    try:
        # Run the Player. It leaves at once because the stop is already set.
        assert await asyncio.wait_for(runtime.run(), WAIT) == EXIT_OK
        # The connection was opened all the same, so check what the Player did with it.
        cloud = await harness.accept()
        await asyncio.wait_for(cloud.closed.wait(), WAIT)  # the Player let go of it
        assert cloud.pending() == []  # and never said hello
    finally:
        await harness.close()


async def test_a_cancellation_in_the_turn_the_connection_opens_still_closes_it() -> None:
    """A run that is cancelled in the same loop turn in which the connection opens still closes that
    connection.
    """
    harness = MemberHarness(Role.PLAYER)
    connecting = asyncio.Event()
    open_it = asyncio.Event()
    opened: list[MemoryChannel] = []

    async def connect() -> ControlChannel:
        """Wait until the test lets the connection open, then open it and remember the channel."""
        connecting.set()
        await open_it.wait()
        channel = await harness.connect()
        assert isinstance(channel, MemoryChannel)
        opened.append(channel)
        return channel

    # Build a Player whose connection opens only when the test says so.
    runtime = PlayerRuntime(
        PlayerConfig(session_id=SESSION_ID, token=TOKEN),
        transport=harness.transport,
        connect=connect,
    )
    run = asyncio.create_task(runtime.run())
    try:
        # Wait until the Player is connecting.
        await asyncio.wait_for(connecting.wait(), WAIT)
        open_it.set()  # the connection opens in the next turn
        run.cancel()  # and the cancellation arrives in that same turn
        # Let the cancelled run unwind, then check how it ended.
        await asyncio.wait_for(asyncio.gather(run, return_exceptions=True), WAIT)
        assert run.cancelled()
        assert len(opened) == 1
        assert opened[0].closed  # nobody was handed the channel, so the runtime closed it
    finally:
        # Clean up whatever is still running or open.
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await asyncio.gather(*(channel.close() for channel in opened))
        await harness.close()


async def test_a_cancellation_during_a_slow_connect_abandons_the_attempt() -> None:
    """Cancelling the run while the connection is still opening cancels the attempt too."""
    harness = MemberHarness(Role.PLAYER)
    connecting = asyncio.Event()
    abandoned = asyncio.Event()

    async def never_connects() -> ControlChannel:
        """Report that the attempt began, then wait until it is cancelled and record the
        cancellation.
        """
        connecting.set()
        try:
            await asyncio.Event().wait()
        finally:
            abandoned.set()
        raise ControlConnectError("unreachable")

    # Build a Player whose connection attempt never finishes.
    runtime = PlayerRuntime(
        PlayerConfig(session_id=SESSION_ID, token=TOKEN),
        transport=harness.transport,
        connect=never_connects,
    )
    run = asyncio.create_task(runtime.run())
    try:
        # Wait until the Player is connecting, cancel the run and let it unwind.
        await asyncio.wait_for(connecting.wait(), WAIT)
        run.cancel()
        await asyncio.wait_for(asyncio.gather(run, return_exceptions=True), WAIT)
        assert run.cancelled()
        assert abandoned.is_set()  # the connection attempt was cancelled with the run
    finally:
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        await harness.close()


async def test_a_stop_wins_over_a_control_message_that_is_ready_with_it(rig: Rig) -> None:
    """A stop wins when a control message is ready at the same moment.

    The error that arrived with it is ignored, so the exit code is ``EXIT_OK``.
    """
    await rig.hello()
    await rig.cloud.send(Error(code=ErrorCode.UNAUTHORIZED.value, message="invalid player token"))
    rig.runtime.stop()  # nothing awaited in between: the Player finds both ready at once
    assert await rig.exit_code() == EXIT_OK


async def test_a_cancellation_while_the_mesh_closes_still_closes_the_control_connection(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second cancellation that arrives while the mesh is closing still lets the control
    connection be closed.
    """
    # Build a slow close for the mesh that the test can hold open, so the run can be cancelled while
    # it is closing.
    closing = asyncio.Event()
    finish = asyncio.Event()
    close = MeshParticipant.close

    async def slow_close(self: MeshParticipant, *args: object, **kwargs: object) -> None:
        """Announce that the close began, wait until the test lets it go on, then run the real
        close.
        """
        closing.set()
        await finish.wait()
        await close(self, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(MeshParticipant, "close", slow_close)
    await rig.hello()
    rig.run.cancel()  # the first cancellation ends the session loop
    await asyncio.wait_for(closing.wait(), WAIT)
    rig.run.cancel()  # the second one arrives while the mesh is closing
    # Let the mesh finish closing and wait for the run to end.
    finish.set()
    await asyncio.gather(rig.run, return_exceptions=True)
    # The control connection was closed all the same.
    await asyncio.wait_for(rig.cloud.closed.wait(), WAIT)


async def test_a_sample_whose_answer_is_too_large_is_skipped_with_one_warning(
    rig: Rig, caplog: pytest.LogCaptureFixture
) -> None:
    """When a sample fits the frame limit and its answer (the sample plus its status) does not, the
    sample is skipped with one warning. The Player goes on with the next sample.
    """
    # Bring the Player into a session.
    hello = await rig.hello()
    session = await rig.harness.open_session(
        rig.cloud, public_key=hello.public_key, session_id=SESSION_ID
    )
    # The sample fits the frame limit. The answer carries the status as well and does not.
    fitting = MAX_FRAME_BYTES - len(json.dumps({"state": 25.5, "pad": ""})) - 5
    # Send a sample whose answer is too large, and then a normal one.
    with caplog.at_level(logging.WARNING):
        await session.robot.publish(Topic.SENSOR, {"state": 25.5, "pad": "x" * fitting})
        await session.robot.publish(Topic.SENSOR, {"state": 26.5})
        user = session.inbox[Role.USER]
        await eventually(lambda: len(user.payloads(Topic.PROCESSED)) == 1, what="the next answer")
    # Only the normal sample was answered.
    assert user.payloads(Topic.PROCESSED) == [{"state": 26.5, "status": "normal"}]
    assert rig.runtime.processed == 1  # the skipped sample is not counted
    # The sample with the too large answer caused exactly one warning: a single line without a
    # traceback that names the size.
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1
    assert warnings[0].exc_info is None  # one line without a traceback
    assert "processed" in warnings[0].getMessage()
    assert str(MAX_FRAME_BYTES + 15) in warnings[0].getMessage()
