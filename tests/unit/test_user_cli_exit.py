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
        """Start with a session that is still open."""
        self.closed = False

    async def wait_closed(self) -> str:
        """Wait forever, so the task that waits here has not noticed the end of the session."""
        await asyncio.Event().wait()
        return ""


@pytest.mark.parametrize("last_line", ["quit", None])
async def test_a_session_that_ends_as_the_last_line_arrives_is_a_lost_connection(
    last_line: str | None,
) -> None:
    """A session that ends in the same turn in which the last line arrives, or in which the lines
    run out, makes the command loop return the connection lost exit code.
    """
    session = _SessionThatEnds()

    async def lines() -> AsyncIterator[str]:
        """Mark the session as closed, then give the last line if there is one."""
        session.closed = True
        if last_line is not None:
            yield last_line

    code = await _process_session_lines(cast(UserSession, session), Console(io.StringIO()), lines())
    assert code == EXIT_CONNECTION_LOST


async def test_a_command_loop_that_is_cancelled_stops_waiting_for_the_next_line() -> None:
    """Cancelling the command loop also ends its wait for the next line, so no task is left that
    reads input.
    """
    session = _SessionThatEnds()  # nothing sets closed here, so it stays open
    # ``released`` shows that the input generator was closed.
    released = asyncio.Event()

    async def lines() -> AsyncIterator[str]:
        """Wait for input that never comes, and note when the generator is released."""
        try:
            await asyncio.Event().wait()  # the operator types nothing
            yield "never"
        finally:
            released.set()

    def readers() -> list[asyncio.Task[object]]:
        """The tasks that wait for the next input line."""
        return [task for task in asyncio.all_tasks() if task.get_name() == "cli-next-line"]

    # Run the command loop and wait until it waits for the next line.
    looping = asyncio.create_task(
        _process_session_lines(cast(UserSession, session), Console(io.StringIO()), lines())
    )
    await eventually(lambda: readers() != [], what="the wait for the next line")
    # From Python 3.11 on, asyncio.run cancels the main task when the operator presses Ctrl+C.
    looping.cancel()
    # The cancellation reaches the caller, the input generator was released and no wait for a line
    # is left.
    with pytest.raises(asyncio.CancelledError):
        await looping
    assert released.is_set()
    assert readers() == []


async def test_leaving_a_session_that_ended_under_a_moving_robot_is_an_error_exit() -> None:
    """Leaving a session that ended after a drive command, with no stop sent since, prints the stop
    warning and returns the stop unconfirmed exit code.
    """
    # Open a session on a mesh with a scripted robot.
    harness, client, cloud, hs, session, _ = await _make_session()
    console = _RecordingConsole()
    try:
        # Drive forward. The client sent a motion command and no stop since, so a stop is owed.
        await session.drive("forward")
        # The session ends by itself before the operator's client could ask for a stop.
        await cloud.send(SessionClosed(session_id=session.session_id, reason="robot_lost"))
        await asyncio.wait_for(session.wait_closed(), WAIT)
        # Leave the session after its end. The stop warning is printed and the exit code says that
        # the stop is unconfirmed.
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
    """Leaving a session that ended after the robot confirmed a stop exits cleanly and prints
    nothing.
    """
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
    """When the cloud service ends the session as the operator leaves, the CLI exits cleanly,
    whichever comes first: the end notice or the error that answers the request.
    """
    # Run the CLI on a script that only quits.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet", "--script", "quit"])
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=request.req_id)
    # The script ends at once, so the CLI asks to disconnect.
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
    # Deliver the end notice and the error answer in the order of this case.
    for message in (ended, answer) if first == "push" else (answer, ended):
        await cloud.send(message)
    # The same exit as for a session that ended a moment before the operator left: no stop
    # was owed, so the operator's last line ended the run as asked.
    assert await running == EXIT_OK
    # The end of the session is printed, and the refusal of the request is kept from the operator.
    assert "[session] closed: robot_disconnected" in console.lines
    assert not any("SESSION_NOT_FOUND" in line for line in console.lines)
    await harness.close()


async def test_a_session_that_ends_as_it_becomes_active_is_a_lost_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A session that ends as it becomes active makes ``connect`` return the connection lost exit
    code, and the reason of the end is printed without a protocol error.
    """
    _wait_for_as_before_python_3_12(monkeypatch)  # the end overtakes the reply
    # Run the CLI on a script with a status command, against a scripted cloud service.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet", "--script", "status"])
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user and offer the session, but hold back its activation.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(
        cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
    )
    # The cloud service activates the session and ends it in the next message, so the CLI sees the
    # end together with the reply.
    await cloud.send(SessionActive(session_id=hs.session_id, req_id=request.req_id))
    await cloud.send(
        SessionClosed(session_id=hs.session_id, reason="robot_disconnected", detail="dropped")
    )
    # The CLI returns the connection lost exit code, prints the reason, and reports no protocol
    # error.
    assert await running == EXIT_CONNECTION_LOST
    assert "[session] closed: robot_disconnected (dropped)" in console.lines
    assert not any(line.startswith("Protocol error") for line in console.lines)
    await hs.close()
    await harness.close()


async def test_an_interrupted_session_records_the_stop_that_nobody_confirmed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When Ctrl+C cancels ``run`` while the robot has not confirmed a stop, the ``Outcome`` records
    the unconfirmed stop and a stop command was sent.
    """
    # Use a short wait for the confirmation of a stop.
    monkeypatch.setenv("MESH_STOP_CONFIRM_TIMEOUT", "0.1")
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    args = build_parser().parse_args(["connect", ROBOT_ID, "--quiet"])

    async def lines() -> AsyncIterator[str]:
        """Give one ``forward`` command, then wait for input that never comes."""
        yield "forward"
        await asyncio.Event().wait()  # the operator types nothing more

    # Start the CLI with an ``Outcome`` that it fills in as it ends.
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
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    request = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=request.req_id)
    # The robot reports that it moves and never answers a stop. Wait until the ``forward`` command
    # reached it.
    hs.robot.set_status_provider(_RobotState(moving=True).fields)  # it never answers a stop
    await hs.robot.publish_status()
    commands = hs.inbox[Role.ROBOT].payloads
    await eventually(lambda: any(c["command"] == "forward" for c in commands(Topic.COMMAND)))

    running.cancel()  # what asyncio.run does to the main task when the operator presses Ctrl+C
    # The CLI still asks to disconnect. Answer the request.
    leaving = await cloud.expect(DisconnectRobot)
    await cloud.send(Disconnected(req_id=leaving.req_id, session_id=leaving.session_id))
    # The cancellation reaches the caller. The outcome says that the stop is unconfirmed, and a stop
    # command was sent.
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
    """``main`` returns the stop unconfirmed exit code when Ctrl+C comes with a stop in doubt, and
    the interrupted exit code otherwise.
    """

    async def interrupted(*args: object, outcome: Outcome, **settings: object) -> int:
        """Stand in for ``run``.

        Record whether a stop is unconfirmed, then raise ``KeyboardInterrupt``.
        """
        outcome.stop_unconfirmed = unconfirmed
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "run", interrupted)
    assert cli.main(["list"]) == code


async def test_a_subcommand_that_run_has_no_handler_for_is_a_configuration_error() -> None:
    """A subcommand that ``run`` has no handler for is a configuration error, and the control
    connection is closed.
    """
    # Build a mesh and a console, parse a ``list`` command, then rename its subcommand to one that
    # ``run`` has no handler for.
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    args = build_parser().parse_args(["list"])
    args.command = "watch"  # a subcommand the parser gained before run learned it
    # Run the CLI, and play the welcome of the cloud service.
    running = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    # ``run`` reports the unknown subcommand and returns the configuration error exit code. The
    # control connection is released.
    assert await running == EXIT_CONFIG_ERROR
    assert console.lines == ["Unknown subcommand: 'watch'"]
    await asyncio.wait_for(cloud.closed.wait(), WAIT)  # the connection is released
    await harness.close()


async def test_a_dial_that_times_out_is_a_lost_connection() -> None:
    """A connection attempt that raises
    ``asyncio.TimeoutError`` is reported as a lost connection.
    """

    async def dial() -> ControlChannel:
        """Stand in for a connector that gives up without an error of its own."""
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
    """A reply to ``connect_robot`` of the wrong kind, or for a session that was not set up here, is
    a protocol error with the cloud error exit code. The session that was set up is released.
    """
    # Start the CLI on a script that quits, and open the session without activating it.
    argv = ["connect", ROBOT_ID, "--quiet", "--script", "quit"]
    harness, console, running, cloud, hello, request = await _start_cli_connect(argv)
    hs = await harness.open_session(
        cloud, public_key=hello.public_key, activate=False, req_id=request.req_id
    )
    # By default the answer is a message of another kind than ``session_active``.
    answer: Message = Disconnected(req_id=request.req_id, session_id=hs.session_id)
    shown = "Protocol error: unexpected reply 'disconnected' to connect_robot"
    # The other case: a ``session_active`` for a session that was not set up here.
    if reply == "for another session":
        answer = SessionActive(session_id="session-9", req_id=request.req_id)
        shown = "Protocol error: session 'session-9' was not established locally"
    await cloud.send(answer)
    # ``run`` returns the cloud error exit code and prints the protocol error, and the session that
    # was set up is released.
    assert await running == EXIT_CLOUD_ERROR
    assert console.lines == [shown]
    await harness.close()
    assert harness.network.node_count == 0  # the session that was set up is released
