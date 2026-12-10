"""Unit tests for the exit code of ``user.cli`` when a session ends as the operator leaves."""

from __future__ import annotations

import asyncio
import io
from collections.abc import AsyncIterator
from typing import cast

import pytest

from common.control import ControlChannel
from common.errors import ErrorCode
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Error,
    Hello,
    Message,
    SessionActive,
    SessionClosed,
    Welcome,
)
from common.pubsub.memory import MemoryNetwork
from common.topics import Role, Topic
from tests.harness import MemberHarness
from tests.helpers import ROBOT_ID, eventually
from tests.unit.test_user_cli import (
    _make_session,
    _RecordingConsole,
    _RobotState,
    _start_cli_connect,
)
from tests.unit.test_user_client_setup import _wait_for_as_before_python_3_12
from user import cli
from user.cli import (
    EXIT_CLOUD_ERROR,
    EXIT_CONFIG_ERROR,
    EXIT_CONNECTION_LOST,
    EXIT_INTERRUPTED,
    EXIT_OK,
    EXIT_STOP_UNCONFIRMED,
    Console,
    Outcome,
    _leave,
    _process_session_lines,
    build_parser,
    run,
    stop_unconfirmed_text,
)
from user.session import UserSession

WAIT = 10.0


class _SessionThatEnds:
    """Stands for a session that ends in the turn of the loop in which a line arrives.

    ``closed`` is true by then, and the task that waits in ``wait_closed`` has not run yet.
    """

    def __init__(self) -> None:
        self.closed = False

    async def wait_closed(self) -> str:
        await asyncio.Event().wait()
        return ""


@pytest.mark.parametrize("last_line", ["quit", None])
async def test_a_session_that_ends_as_the_last_line_arrives_is_a_lost_connection(
    last_line: str | None,
) -> None:
    session = _SessionThatEnds()

    async def lines() -> AsyncIterator[str]:
        session.closed = True
        if last_line is not None:
            yield last_line

    code = await _process_session_lines(cast(UserSession, session), Console(io.StringIO()), lines())
    assert code == EXIT_CONNECTION_LOST


async def test_a_command_loop_that_is_cancelled_stops_waiting_for_the_next_line() -> None:
    session = _SessionThatEnds()  # nothing sets closed here, so it stays open
    released = asyncio.Event()

    async def lines() -> AsyncIterator[str]:
        try:
            await asyncio.Event().wait()  # the operator types nothing
            yield "never"
        finally:
            released.set()

    def readers() -> list[asyncio.Task[object]]:
        return [task for task in asyncio.all_tasks() if task.get_name() == "cli-next-line"]

    looping = asyncio.create_task(
        _process_session_lines(cast(UserSession, session), Console(io.StringIO()), lines())
    )
    await eventually(lambda: readers() != [], what="the wait for the next line")
    # From Python 3.11 on, asyncio.run cancels the main task when the operator presses Ctrl+C.
    looping.cancel()
    with pytest.raises(asyncio.CancelledError):
        await looping
    assert released.is_set()
    assert readers() == []


async def test_leaving_a_session_that_ended_under_a_moving_robot_is_an_error_exit() -> None:
    harness, client, cloud, hs, session, _ = await _make_session()
    console = _RecordingConsole()
    try:
        await session.drive("forward")
        # The session ends by itself before the operator's client could ask for a stop.
        await cloud.send(SessionClosed(session_id=session.session_id, reason="robot_lost"))
        await asyncio.wait_for(session.wait_closed(), WAIT)
        assert await _leave(client, session, console) == EXIT_STOP_UNCONFIRMED
        assert console.lines == [stop_unconfirmed_text(session)]
        assert console.lines[0] == (
            "STOP NOT CONFIRMED: the robot did not report a stop as executed. "
            "Without renewals its motion lease ends within 0.3 s."
        )
    finally:
        await hs.close()
        await client.close()
        await harness.close()


async def test_leaving_a_session_that_ended_after_a_confirmed_stop_is_a_clean_exit() -> None:
    harness, client, cloud, hs, session, _ = await _make_session()
    console = _RecordingConsole()
    try:
        await session.drive("forward")
        assert await session.stop() is True
        await cloud.send(SessionClosed(session_id=session.session_id, reason="robot_lost"))
        await asyncio.wait_for(session.wait_closed(), WAIT)
        assert await _leave(client, session, console) == EXIT_OK
        assert console.lines == []
    finally:
        await hs.close()
        await client.close()
        await harness.close()


@pytest.mark.parametrize("first", ["push", "answer"])
async def test_a_session_the_cloud_service_ends_while_the_operator_leaves_is_a_clean_exit(
    first: str,
) -> None:
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet", "--script", "quit"])
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=request.req_id)
    leaving = await cloud.expect(DisconnectRobot)
    # The robot dropped while the request was on its way. The cloud service pushes the end of
    # the session and answers the request it can no longer match to a session, in either
    # order: it forgets the session one turn of its loop before the push goes out.
    ended = SessionClosed(session_id=hs.session_id, reason="robot_disconnected")
    answer = Error(
        code=ErrorCode.SESSION_NOT_FOUND.value,
        message=f"this connection has no session {hs.session_id!r}",
        req_id=leaving.req_id,
    )
    for message in (ended, answer) if first == "push" else (answer, ended):
        await cloud.send(message)
    # The same exit as for a session that ended a moment before the operator left: no stop
    # was owed, so the operator's last line ended the run as asked.
    assert await running == EXIT_OK
    assert "[session] closed: robot_disconnected" in console.lines
    assert not any("SESSION_NOT_FOUND" in line for line in console.lines)
    await harness.close()


async def test_a_session_that_ends_as_it_becomes_active_is_a_lost_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _wait_for_as_before_python_3_12(monkeypatch)  # the end overtakes the reply
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet", "--script", "status"])
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(
        cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
    )
    await cloud.send(SessionActive(session_id=hs.session_id, req_id=request.req_id))
    await cloud.send(
        SessionClosed(session_id=hs.session_id, reason="robot_disconnected", detail="dropped")
    )
    assert await running == EXIT_CONNECTION_LOST
    assert "[session] closed: robot_disconnected (dropped)" in console.lines
    assert not any(line.startswith("Protocol error") for line in console.lines)
    await hs.close()
    await harness.close()


async def test_an_interrupted_session_records_the_stop_that_nobody_confirmed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MESH_STOP_CONFIRM_TIMEOUT", "0.1")
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet"])

    async def lines() -> AsyncIterator[str]:
        yield "forward"
        await asyncio.Event().wait()  # the operator types nothing more

    outcome = Outcome()
    running = asyncio.create_task(
        run(
            args,
            transport=harness.transport,
            connect=harness.connect,
            console=_RecordingConsole(),
            lines=lines(),
            outcome=outcome,
        )
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=request.req_id)
    hs.robot.set_status_provider(_RobotState(moving=True).fields)  # it never answers a stop
    await hs.robot.publish_status()
    commands = hs.inbox[Role.ROBOT].payloads
    await eventually(lambda: any(c["command"] == "forward" for c in commands(Topic.COMMAND)))

    running.cancel()  # what asyncio.run does to the main task when the operator presses Ctrl+C
    leaving = await cloud.expect(DisconnectRobot)
    await cloud.send(Disconnected(req_id=leaving.req_id, session_id=leaving.session_id))
    with pytest.raises(asyncio.CancelledError):
        await running
    assert outcome.stop_unconfirmed
    assert {"command": "stop"} in commands(Topic.COMMAND)
    await harness.close()


@pytest.mark.parametrize(
    ("unconfirmed", "code"), [(True, EXIT_STOP_UNCONFIRMED), (False, EXIT_INTERRUPTED)]
)
def test_an_unconfirmed_stop_outranks_the_interrupt_in_the_exit_code(
    monkeypatch: pytest.MonkeyPatch, unconfirmed: bool, code: int
) -> None:
    async def interrupted(*args: object, outcome: Outcome, **settings: object) -> int:
        outcome.stop_unconfirmed = unconfirmed
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "run", interrupted)
    assert cli.main(["list"]) == code


async def test_a_subcommand_that_run_has_no_handler_for_is_a_configuration_error() -> None:
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    args = build_parser().parse_args(["list"])
    args.command = "watch"  # a subcommand the parser gained before run learned it
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    assert await running == EXIT_CONFIG_ERROR
    assert console.lines == ["Unknown subcommand: 'watch'"]
    await asyncio.wait_for(cloud.closed.wait(), WAIT)  # the connection is released
    await harness.close()


async def test_a_dial_that_times_out_is_a_lost_connection() -> None:
    async def dial() -> ControlChannel:
        raise asyncio.TimeoutError  # a connector that gives up without an error of its own

    console = _RecordingConsole()
    args = build_parser().parse_args(["list"])
    transport = MemoryNetwork().transport()
    code = await run(args, transport=transport, connect=dial, console=console)
    assert code == EXIT_CONNECTION_LOST
    assert console.lines == ["Connection lost: the cloud service did not answer in time"]


@pytest.mark.parametrize("reply", ["of another kind", "for another session"])
async def test_a_reply_to_connect_that_does_not_fit_the_request_is_a_protocol_error(
    reply: str,
) -> None:
    argv = ["connect", ROBOT_ID, "--quiet", "--script", "quit"]
    harness, console, running, cloud, hello, request = await _start_cli_connect(argv)
    hs = await harness.open_session(
        cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
    )
    answer: Message = Disconnected(req_id=request.req_id, session_id=hs.session_id)
    shown = "Protocol error: unexpected reply 'disconnected' to connect_robot"
    if reply == "for another session":
        answer = SessionActive(session_id="session-9", req_id=request.req_id)
        shown = "Protocol error: session 'session-9' was not established locally"
    await cloud.send(answer)
    assert await running == EXIT_CLOUD_ERROR
    assert console.lines == [shown]
    await harness.close()
    assert harness.network.node_count == 0  # the session that was set up is released
