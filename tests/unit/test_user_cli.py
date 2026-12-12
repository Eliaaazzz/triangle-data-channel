"""Unit tests for ``user.cli``: ``CommandInterpreter``, formatting, and ``run``."""

from __future__ import annotations

import asyncio
import io
import json
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass, fields
from pathlib import Path

import pytest

from common.errors import ConfigError, ErrorCode
from common.protocol import (
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Error,
    Hello,
    ListRobots,
    Message,
    RobotInfo,
    RobotList,
    SessionClosed,
    Welcome,
)
from common.pubsub.zmq_node import ZmqTransport
from common.teleop import (
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    EVENT_SAFETY_STOP,
    robot_status_fields,
)
from common.topics import Role, Topic
from tests.harness import CloudEnd, HarnessSession, MemberHarness
from tests.helpers import ROBOT_ID, eventually
from user.cli import (
    EXIT_CLOUD_ERROR,
    EXIT_CONFIG_ERROR,
    EXIT_CONNECTION_LOST,
    EXIT_OK,
    EXIT_STOP_UNCONFIRMED,
    CommandInterpreter,
    Console,
    _StdinLineSource,
    build_parser,
    format_event,
    main,
    run,
)
from user.client import UserClient
from user.config import UserConfig
from user.session import (
    EVENT_CLOSED,
    EVENT_MOTION_CANCELLED,
    EVENT_PEER_LOST,
    EVENT_PEER_RECOVERED,
    SessionEvent,
    UserSession,
)


class _RecordingConsole(Console):
    """A console that also keeps every line it writes, for the tests to read."""

    def __init__(self) -> None:
        """Write to a memory stream and keep the written lines in ``lines``."""
        super().__init__(io.StringIO())
        self.lines: list[str] = []

    def write(self, text: str) -> None:
        """Remember the line, then write it like a normal console does."""
        self.lines.append(text)
        super().write(text)


@dataclass
class _RobotState:
    """The state that a scripted robot reports in its status messages.

    A test changes it to script the robot.
    """

    moving: bool = False
    armed: bool = True
    epoch: int = 1
    fault: str | None = None

    def fields(self) -> dict[str, object]:
        """The fields of a robot status message that show this state."""
        return robot_status_fields(
            moving=self.moving,
            armed=self.armed,
            epoch=self.epoch,
            command="forward" if self.moving else "stop",
            left=0.5 if self.moving else 0.0,
            right=0.5 if self.moving else 0.0,
            fault=self.fault,
        )


# For a wait that a test expects to end by itself. A slow machine must not turn it into a
# failure, so it is long. A test that wants a timeout to expire passes its own short value.
PATIENT = 10.0
# How long a stop waits in the tests whose robot never confirms one.
UNCONFIRMED = 0.08


async def _make_session(
    stop_confirm_timeout: float = PATIENT,
) -> tuple[MemberHarness, UserClient, CloudEnd, HarnessSession, UserSession, _RobotState]:
    """Build a user session on a memory mesh with a scripted robot that reports itself armed and
    idle. Return everything that a test needs to drive and close it.
    """
    # Build the memory mesh with a motion lease of 0.3 seconds.
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    config = UserConfig(
        user_id="alice",
        request_timeout=PATIENT,
        connect_timeout=PATIENT,
        arm_wait_timeout=PATIENT,
        stop_retry_interval=0.02,
        stop_confirm_timeout=stop_confirm_timeout,
    )
    # Start the client. It says hello to the scripted cloud service and is welcomed.
    client = UserClient(config, transport=harness.transport, connect=harness.connect)
    start_task = asyncio.create_task(client.start())
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    await start_task

    # Ask for the robot, and let the scripted cloud service open the session for that request.
    connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
    req = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)
    session = await connect_task

    # Give the robot a status that says armed and idle, let it answer stops, and wait until the user
    # sees it armed.
    state = _RobotState()
    hs.robot.set_status_provider(state.fields)
    hs.answer_stops()
    await hs.robot.publish_status()
    await eventually(lambda: session.robot is not None and session.robot.armed)
    return harness, client, cloud, hs, session, state


def test_format_event_variants() -> None:
    """``format_event`` turns each kind of session event into one line for the operator."""
    # Events about the commands of the robot show the command number when they have one.
    assert format_event(SessionEvent(kind=EVENT_COMMAND_EXECUTED, command_seq=12)) == (
        "[robot] command_executed (seq 12)"
    )
    assert (
        format_event(SessionEvent(kind=EVENT_COMMAND_REJECTED, reason="stale_epoch", command_seq=4))
        == "[robot] command_rejected: stale_epoch (seq 4)"
    )
    # A safety stop shows its reason and its epoch.
    assert (
        format_event(SessionEvent(kind=EVENT_SAFETY_STOP, reason="lease_expired", epoch=4))
        == "[robot] SAFETY STOP: lease_expired, epoch 4"
    )
    # Events of the session itself start with the session label.
    assert (
        format_event(SessionEvent(kind=EVENT_MOTION_CANCELLED, reason="epoch_changed"))
        == "[session] motion_cancelled: epoch_changed"
    )
    assert format_event(SessionEvent(kind=EVENT_PEER_LOST, detail="robot")) == (
        "[session] peer_lost: robot"
    )
    assert format_event(SessionEvent(kind=EVENT_PEER_RECOVERED, detail="robot")) == (
        "[session] peer_recovered: robot"
    )
    assert format_event(SessionEvent(kind=EVENT_CLOSED, reason="robot_disconnected")) == (
        "[session] closed: robot_disconnected"
    )


@dataclass
class _InterpreterEnv:
    """Everything that a command interpreter test needs: the mesh, the session, the state of the
    robot, the console and the interpreter.
    """

    harness: MemberHarness
    client: UserClient
    cloud: CloudEnd
    hs: HarnessSession
    session: UserSession
    state: _RobotState
    console: _RecordingConsole
    interp: CommandInterpreter


@pytest.fixture
async def interpreter_env() -> AsyncIterator[_InterpreterEnv]:
    """A command interpreter on a live session, with a console that records its output.

    The session is closed afterwards.
    """
    harness, client, cloud, hs, session, state = await _make_session()
    console = _RecordingConsole()
    interp = CommandInterpreter(session, console)
    try:
        yield _InterpreterEnv(harness, client, cloud, hs, session, state, console, interp)
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


def _sample_robots() -> list[RobotInfo]:
    """Two robots for the list tests: one idle and one busy with an operator."""
    # One idle robot that was seen 0.4 seconds ago, and one busy robot that bob operates.
    return [
        RobotInfo(
            robot_id="jetbot-01",
            status="online",
            busy=False,
            operator=None,
            last_seen_age=0.4,
        ),
        RobotInfo(
            robot_id="jetbot-02",
            status="online",
            busy=True,
            operator="bob",
            last_seen_age=2.0,
        ),
    ]


async def _run_list(
    argv: list[str], robots: list[RobotInfo], *, omitted: int = 0
) -> tuple[int, list[str]]:
    """Run the CLI with ``argv`` against a scripted cloud service that answers with ``robots``, and
    with ``omitted`` as the number of robots that it left out. Return the exit code and the lines
    that the console received.
    """
    # Prepare a mesh, a recording console and the parsed command line.
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    args = build_parser().parse_args(argv)
    # Start the CLI in a task.
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Play the cloud service. Welcome the user, then answer its robot list request.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ListRobots)
    await cloud.send(RobotList(req_id=req.req_id, robots=robots, omitted=omitted))
    # Wait for the CLI to finish, then return its exit code and what it printed.
    code = await task
    await harness.close()
    return code, console.lines


async def _start_cli_connect(
    argv: list[str], *, command_ttl: float = 0.3
) -> tuple[MemberHarness, _RecordingConsole, asyncio.Task[int], CloudEnd, Hello, ConnectRobot]:
    """Start the CLI with ``argv`` and answer its hello.

    Return as soon as the CLI has sent its connect request, which is left unanswered.
    """
    harness = MemberHarness(Role.USER, command_ttl=command_ttl)
    console = _RecordingConsole()
    args = build_parser().parse_args(argv)
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ConnectRobot)
    return harness, console, task, cloud, hello, req


async def test_blank_input_line_is_ignored(interpreter_env: _InterpreterEnv) -> None:
    """A blank input line does nothing and keeps the command loop going."""
    assert await interpreter_env.interp.execute("   ") is True
    assert interpreter_env.console.lines == []


async def test_help_lists_available_commands(interpreter_env: _InterpreterEnv) -> None:
    """``help`` prints the list of commands."""
    assert await interpreter_env.interp.execute("help") is True
    assert any("forward|backward|left|right" in line for line in interpreter_env.console.lines)


async def test_drive_commands_report_the_requested_motion(
    interpreter_env: _InterpreterEnv,
) -> None:
    """A drive command reports the motion it sent, with the speed when one was given."""
    interp, console = interpreter_env.interp, interpreter_env.console
    assert await interp.execute("forward") is True
    assert "Sent forward." in console.lines[-1]
    assert await interp.execute("left 0.4") is True
    assert "Sent left (speed 0.4)." in console.lines[-1]
    assert await interp.execute("backward 0.5") is True
    assert await interp.execute("right") is True


async def test_status_displays_the_current_session_state(
    interpreter_env: _InterpreterEnv,
) -> None:
    """``status`` prints the robot state, the last motion that the operator asked for, and the state
    of all six mesh links.
    """
    interp, console = interpreter_env.interp, interpreter_env.console
    # Send a drive command, then read the status. It shows the robot state, the last motion the
    # operator asked for and all six mesh links.
    assert await interp.execute("right") is True
    console.lines.clear()
    assert await interp.execute("status") is True
    joined = "\n".join(console.lines)
    assert "state=idle" in joined
    assert "armed=True" in joined
    assert "epoch=1" in joined
    assert "Intent: right" in joined
    for link_name in (
        "robot->user",
        "user->robot",
        "player->user",
        "user->player",
        "robot->player",
        "player->robot",
    ):
        assert link_name in joined

    # After a drive command with a speed, the status shows that speed as the intent.
    assert await interp.execute("forward 0.5") is True
    console.lines.clear()
    assert await interp.execute("status") is True
    assert any("speed=0.5" in line for line in console.lines)
    # After a stop the intent is none.
    assert await interp.execute("stop") is True
    console.lines.clear()
    assert await interp.execute("status") is True
    assert any("Intent: none" in line for line in console.lines)


async def test_invalid_drive_arguments_print_errors(interpreter_env: _InterpreterEnv) -> None:
    """A drive command with a bad speed, an out of range speed or extra words prints an error and
    keeps the loop going.
    """
    interp, console = interpreter_env.interp, interpreter_env.console
    assert await interp.execute("forward abc") is True
    assert "Invalid speed" in console.lines[-1]
    assert await interp.execute("forward 2.0") is True
    assert "Drive error" in console.lines[-1]
    assert await interp.execute("forward 0.5 extra") is True
    assert "Usage: forward" in console.lines[-1]


async def test_say_prints_the_sent_message(interpreter_env: _InterpreterEnv) -> None:
    """``say`` prints the text that it sent."""
    assert await interpreter_env.interp.execute("say hello player") is True
    assert "Said: hello player" in interpreter_env.console.lines[-1]


async def test_empty_say_prints_an_error(interpreter_env: _InterpreterEnv) -> None:
    """``say`` with no text prints an error."""
    assert await interpreter_env.interp.execute("say   ") is True
    assert "Say error" in interpreter_env.console.lines[-1]


async def test_sleep_waits_for_a_valid_duration(interpreter_env: _InterpreterEnv) -> None:
    """``sleep`` with a valid duration waits and keeps the command loop going."""
    assert await interpreter_env.interp.execute("sleep 0.01") is True


async def test_invalid_sleep_arguments_print_errors(interpreter_env: _InterpreterEnv) -> None:
    """``sleep`` with a negative or non numeric duration, or with extra words, prints an error."""
    interp, console = interpreter_env.interp, interpreter_env.console
    assert await interp.execute("sleep -1") is True
    assert "Invalid duration" in console.lines[-1]
    assert await interp.execute("sleep nope") is True
    assert "Invalid duration" in console.lines[-1]
    assert await interp.execute("sleep 1 2") is True
    assert "Usage: sleep" in console.lines[-1]


async def test_a_stop_with_extra_words_still_stops(interpreter_env: _InterpreterEnv) -> None:
    """A stop typed with extra words still stops the robot, and the console says which words it
    ignored.
    """
    # In a hurry people type "stop now". A stop is never refused for the way it was typed.
    interpreter_env.state.moving = False
    assert await interpreter_env.interp.execute("STOP now") is True
    assert "Ignored 'now'" in interpreter_env.console.lines[-2]
    assert "confirmed idle" in interpreter_env.console.lines[-1]
    received = interpreter_env.hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)
    assert {"command": "stop"} in received


async def test_stop_reports_when_the_robot_confirms_idle(
    interpreter_env: _InterpreterEnv,
) -> None:
    """A stop reports that the robot confirmed it is idle."""
    interpreter_env.state.moving = False
    assert await interpreter_env.interp.execute("stop") is True
    assert "confirmed idle" in interpreter_env.console.lines[-1]


async def test_stop_warns_when_the_robot_stays_moving() -> None:
    """A stop prints a warning when the robot keeps moving, and the warning says that the motion
    lease ends within 0.3 seconds.
    """
    harness, client, cloud, hs, session, state = await _make_session(UNCONFIRMED)
    console = _RecordingConsole()
    try:
        state.moving = True
        await hs.robot.publish_status()
        assert await CommandInterpreter(session, console).execute("stop") is True
        assert console.lines[-1].startswith("STOP NOT CONFIRMED")
        assert "0.3 s" in console.lines[-1]  # the lease that bounds the motion
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_unknown_command_prints_an_error(interpreter_env: _InterpreterEnv) -> None:
    """An unknown command prints an error that names it."""
    assert await interpreter_env.interp.execute("fly") is True
    assert "Unknown command: fly" in interpreter_env.console.lines[-1]


async def test_drive_prints_an_error_when_the_robot_is_lost(
    interpreter_env: _InterpreterEnv,
) -> None:
    """A drive command prints an error once the link to the robot is lost."""
    await interpreter_env.hs.robot.close()
    await eventually(lambda: not interpreter_env.session.links()["robot->user"])
    assert await interpreter_env.interp.execute("forward") is True
    assert "Drive error" in interpreter_env.console.lines[-1]


async def test_quit_commands_end_the_command_loop(interpreter_env: _InterpreterEnv) -> None:
    """``quit`` and ``exit`` end the command loop."""
    assert await interpreter_env.interp.execute("quit") is False
    assert await interpreter_env.interp.execute("exit") is False


async def test_run_list_prints_robots_as_text() -> None:
    """``list`` prints one text line per robot, with its availability and its operator."""
    code, lines = await _run_list(["list"], _sample_robots())
    assert code == EXIT_OK
    assert len(lines) == 2
    assert "jetbot-01" in lines[0]
    assert "idle" in lines[0]
    assert "jetbot-02" in lines[1]
    assert "busy" in lines[1]
    assert "operator=bob" in lines[1]


async def test_run_list_prints_empty_notice_when_no_robots_exist() -> None:
    """``list`` prints a notice when no robot is connected."""
    code, lines = await _run_list(["list"], [])
    assert code == EXIT_OK
    assert lines == ["No robots connected."]


async def test_run_list_prints_robots_as_json() -> None:
    """``list --json`` prints the robots as one JSON list."""
    code, lines = await _run_list(["list", "--json"], _sample_robots())
    assert code == EXIT_OK
    parsed = json.loads(lines[0])
    assert [row["robot_id"] for row in parsed] == ["jetbot-01", "jetbot-02"]


async def test_a_list_the_cloud_cut_to_fit_one_message_says_how_many_robots_it_left_out(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When the cloud service cut the list to fit one message, ``list`` says how many robots it left
    out. In JSON mode the note goes to the log.
    """
    code, lines = await _run_list(["list"], _sample_robots(), omitted=3)
    assert code == EXIT_OK
    assert len(lines) == 3
    assert lines[2] == "3 more robots are not shown: the list fits one 64 KiB message."
    # JSON output stays a list of robots, and the note goes to the log.
    code, lines = await _run_list(["list", "--json"], _sample_robots(), omitted=1)
    assert code == EXIT_OK
    assert len(json.loads(lines[0])) == 2
    assert "1 more robot is not shown" in caplog.text


async def test_run_list_returns_connection_lost_when_cloud_is_unreachable() -> None:
    """``list`` returns the connection lost exit code when the cloud service cannot be reached."""
    harness = MemberHarness(Role.USER)
    harness.refuse_connections = True
    console = _RecordingConsole()
    args = build_parser().parse_args(["list"])
    code = await run(args, transport=harness.transport, connect=harness.connect, console=console)
    assert code == EXIT_CONNECTION_LOST
    await harness.close()


async def test_run_connect_script_executes_commands_cleanly() -> None:
    """A scripted ``connect`` runs each command, stops the robot, leaves the session cleanly and
    releases all its network nodes.
    """
    # A script that says hello, drives forward, sleeps, stops and quits, run with quiet heartbeats.
    argv = [
        "connect",
        ROBOT_ID,
        "--quiet",
        "--script",
        "say hello; forward 0.5; sleep 0.02; stop; quit",
    ]
    # Start the CLI and open the session for its connect request.
    harness, console, task, cloud, hello, req = await _start_cli_connect(argv)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)
    # Give the robot a status and let it answer stops.
    state = _RobotState()
    hs.robot.set_status_provider(state.fields)
    hs.answer_stops()
    await hs.robot.publish_status()

    # The script ends with ``quit``, so the CLI asks to disconnect. Play the reply of the cloud
    # service.
    disc = await cloud.expect(DisconnectRobot)
    await cloud.send(SessionClosed(session_id=disc.session_id, reason="user_requested"))
    await cloud.send(Disconnected(req_id=disc.req_id, session_id=disc.session_id))
    # The CLI exits cleanly. It printed the session and the links, and the Player and the robot
    # received the note and the commands.
    assert await task == EXIT_OK
    assert any(hs.session_id in line for line in console.lines)
    assert any("Links:" in line for line in console.lines)
    assert any(e.get("note") == "hello" for e in hs.inbox[Role.PLAYER].events(Role.USER))
    cmds = hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)
    assert any(c.get("command") == "forward" and c.get("speed") == 0.5 for c in cmds)
    assert any(c == {"command": "stop"} for c in cmds)
    # Close the mesh. No node may be left behind.
    await harness.close()
    assert harness.network.node_count == 0


async def test_run_connect_reports_a_cloud_error() -> None:
    """``connect`` prints the error of the cloud service and returns the cloud error exit code."""
    argv = ["connect", ROBOT_ID, "--script", "quit"]
    harness, console, task, cloud, _hello, req = await _start_cli_connect(argv)
    await cloud.send(
        Error(code=ErrorCode.ROBOT_BUSY.value, message="robot already busy", req_id=req.req_id)
    )
    assert await task == EXIT_CLOUD_ERROR
    assert any("ROBOT_BUSY: robot already busy" in line for line in console.lines)
    await harness.close()


async def test_run_connect_session_lost_mid_script_returns_connection_lost() -> None:
    """A session that ends while a script is running makes ``connect`` print the reason and return
    the connection lost exit code.
    """
    # Start the CLI on a script that says hi, sleeps for five seconds and quits.
    parser = build_parser()
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = parser.parse_args(["connect", ROBOT_ID, "--script", "say hi; sleep 5; quit"])
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)

    # Wait until the note of the script reached the Player, then end the session from the side of
    # the cloud service.
    await eventually(
        lambda: any(e.get("note") == "hi" for e in hs.inbox[Role.PLAYER].events(Role.USER))
    )
    await harness.close_session(cloud, hs, reason="robot_disconnected")
    # The CLI reports the end and returns the connection lost exit code.
    assert await task == EXIT_CONNECTION_LOST
    assert any("[session] closed: robot_disconnected" in line for line in console.lines)
    await harness.close()


async def test_run_connect_session_lost_while_waiting_for_next_line() -> None:
    """A session that ends while the CLI waits for the next input line makes ``connect`` return the
    connection lost exit code.
    """
    parser = build_parser()
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    args = parser.parse_args(["connect", ROBOT_ID])
    # A line source that gives no line until the test sets this event, so the CLI waits for input.
    blocker = asyncio.Event()

    async def _blocked_lines() -> AsyncIterator[str]:
        """A line source that gives nothing until the test sets ``blocker``, then gives ``quit``."""
        await blocker.wait()
        yield "quit"

    # Start the CLI with that line source.
    task = asyncio.create_task(
        run(
            args,
            transport=harness.transport,
            connect=harness.connect,
            console=console,
            lines=_blocked_lines(),
        )
    )
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)
    # Once the CLI is connected, the cloud service closes the session while the CLI waits for a
    # line.
    await eventually(lambda: any("Connected to" in line for line in console.lines))
    await harness.close_session(cloud, hs, reason="player_exited")
    assert await task == EXIT_CONNECTION_LOST
    await harness.close()


async def test_run_rejects_invalid_config_and_robot_id() -> None:
    """``run`` returns the configuration error exit code for a bad robot id or a bad user id.

    A bad robot id dials no connection.
    """
    parser = build_parser()
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    # A robot id with a slash is refused before any connection is tried.
    bad_robot_args = parser.parse_args(["connect", "bad/robot", "--script", "quit"])
    code = await run(
        bad_robot_args,
        transport=harness.transport,
        connect=harness.connect,
        console=console,
    )
    assert code == EXIT_CONFIG_ERROR
    assert harness.connect_attempts == 0

    # A user id with a slash is refused as well.
    bad_user_args = parser.parse_args(["--user-id", "bad/user", "list"])
    code2 = await run(
        bad_user_args,
        transport=harness.transport,
        connect=harness.connect,
        console=console,
    )
    assert code2 == EXIT_CONFIG_ERROR
    await harness.close()


async def test_stdin_line_source_reads_from_stream_and_stops_on_eof() -> None:
    """The line source delivers the lines of its stream and stops at the end of the input."""
    stream = io.StringIO("help\nsay hi\n")
    source = _StdinLineSource(stream=stream)
    collected: list[str] = []
    try:
        async for line in source.lines():
            collected.append(line.strip())
    finally:
        source.close()
    assert collected == ["help", "say hi"]


async def test_input_stays_pending_while_more_lines_wait_in_the_queue() -> None:
    """The line source reports pending input while lines wait in its queue, and stops reporting it
    once the queue is empty.
    """
    # The reader thread has queued both lines and the end of the input before the first is
    # read. The test does not depend on how the threads happen to interleave.
    source = _StdinLineSource(io.StringIO("status\nquit\n"))
    lines = source.lines()
    try:
        # Wait until the reader thread queued both lines and the end of the input.
        await eventually(lambda: source._queue.qsize() == 3, what="two lines and the end")
        # Reading the first line leaves the input pending, because a line still waits.
        assert await lines.__anext__() == "status\n"
        assert source._pending.is_set()  # a line still waits
        # After the last line and the end of the input, nothing is pending.
        assert await lines.__anext__() == "quit\n"
        with pytest.raises(StopAsyncIteration):
            await lines.__anext__()
        assert not source._pending.is_set()
    finally:
        source.close()
        await lines.aclose()


def test_main_returns_config_error_on_bad_usage() -> None:
    """``main`` returns the configuration error exit code for an unknown flag and for a wildcard
    bind host without an advertise host.
    """
    assert main(["--unknown-flag"]) == EXIT_CONFIG_ERROR
    assert main(["--bind-host", "0.0.0.0", "list"]) == EXIT_CONFIG_ERROR


def test_connect_help_names_the_heartbeat_variable_only_at_its_flag(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The help of ``connect`` names the heartbeat variable once, at its ``--quiet`` flag.

    The help of ``list`` has no such flag, so it names the variable among the settings that exist
    only as variables.
    """
    assert main(["connect", "--help"]) == 0
    assert capsys.readouterr().out.count("QUIET_HEARTBEATS") == 1  # at --quiet
    # list has no flag for it.
    assert main(["list", "--help"]) == 0
    assert "QUIET_HEARTBEATS" in capsys.readouterr().out.split("environment only")[1]


def test_main_builds_the_zeromq_transport_on_the_loop_it_runs_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``main`` builds the ZeroMQ transport while the event loop runs, because on Windows the
    transport checks that loop.
    """
    # On Windows the transport checks that loop. Before it runs, only a guess is possible.
    loops: list[asyncio.AbstractEventLoop] = []

    def for_hosts(bind_host: str, advertise_host: str | None = None) -> ZmqTransport:
        """Record the loop on which the transport is built, then end the run with a configuration
        error.
        """
        loops.append(asyncio.get_running_loop())
        raise ConfigError("the test ends the run here")

    monkeypatch.setattr(ZmqTransport, "for_hosts", staticmethod(for_hosts))
    assert main(["list"]) == EXIT_CONFIG_ERROR
    assert len(loops) == 1


async def test_run_connect_script_without_quit_still_exits_cleanly() -> None:
    """A script that does not end with ``quit`` still leaves the session cleanly when its commands
    run out.
    """
    # Start the CLI on a script that has no ``quit``.
    parser = build_parser()
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    args = parser.parse_args(["connect", ROBOT_ID, "--script", "status; say done"])
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)

    # The script ran out, so the CLI disconnects by itself. Play the reply of the cloud service.
    disc = await cloud.expect(DisconnectRobot)
    await cloud.send(SessionClosed(session_id=disc.session_id, reason="user_requested"))
    await cloud.send(Disconnected(req_id=disc.req_id, session_id=disc.session_id))
    # The CLI exits cleanly. Its status said that the robot is unknown, and the note reached the
    # Player.
    assert await task == EXIT_OK
    assert any("Robot: unknown" in line for line in console.lines)
    assert any(e.get("note") == "done" for e in hs.inbox[Role.PLAYER].events(Role.USER))
    # Close the mesh. No node may be left behind.
    await harness.close()
    assert harness.network.node_count == 0


# ------------------------------------------------------- honest output and exit codes


def test_the_console_never_passes_control_characters_to_the_terminal() -> None:
    """The console writes a message on one line and shows control characters, such as terminal
    escape codes, as visible text, so none of them reaches the terminal.
    """
    stream = io.StringIO()
    escape, newline = chr(27), chr(10)
    Console(stream).write(f"robot says{newline}Stopped (confirmed idle).{escape}[2J")
    written = stream.getvalue()
    assert written.count(newline) == 1  # the one that ends the line
    assert escape not in written
    assert "Stopped (confirmed idle)." in written  # visible, as part of the same line


async def test_status_shows_a_fault_and_stop_tells_a_closed_session_apart() -> None:
    """``status`` shows a fault that the robot reports, and ``stop`` tells an unconfirmed stop and a
    closed session apart.
    """
    # Start a session in which a stop gets only a short wait for its confirmation.
    harness, client, cloud, hs, session, state = await _make_session(UNCONFIRMED)
    console = _RecordingConsole()
    interp = CommandInterpreter(session, console)
    try:
        # Make the robot report that it moves with a fault, then read the status.
        state.moving, state.fault = True, "stop_failed"
        await hs.robot.publish_status()
        await eventually(lambda: session.robot is not None and session.robot.fault is not None)
        assert await interp.execute("status") is True
        assert any("state=moving" in line and "fault=stop_failed" in line for line in console.lines)

        # A stop that the robot does not confirm prints the unconfirmed warning.
        assert await interp.execute("stop") is True
        assert console.lines[-1].startswith("STOP NOT CONFIRMED")

        # Close the session from the side of the cloud service. A later stop says that the session
        # is closed.
        await harness.close_session(cloud, hs, reason="robot_disconnected")
        await eventually(lambda: session.closed)
        assert await interp.execute("stop") is True
        assert console.lines[-1] == "Stop not sent: the session is closed."
    finally:
        await client.close()
        await harness.close()


async def test_sleep_ends_when_the_operator_types() -> None:
    """``sleep`` ends early when the operator types a new line.

    A script has nobody typing, so its sleep runs its full time.
    """
    harness, client, cloud, hs, session, _state = await _make_session()
    console = _RecordingConsole()
    # ``typed`` stands for the operator typing a new line.
    typed = asyncio.Event()
    interp = CommandInterpreter(session, console, input_pending=typed.wait)
    try:
        # Start a long sleep and check that it is still waiting.
        sleeping = asyncio.create_task(interp.execute("sleep 30"))
        await asyncio.sleep(0.03)
        assert not sleeping.done()
        # The operator types. The sleep ends early with a note.
        typed.set()  # for example "stop", which must not wait for the sleep to finish
        assert await asyncio.wait_for(sleeping, 1.0) is True
        assert console.lines[-1] == "Sleep ended early: new input."

        # A script has nobody typing: its sleep runs its course.
        scripted = CommandInterpreter(session, console)
        console.lines.clear()
        assert await scripted.execute("sleep 0.02") is True
        assert console.lines == []
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


@pytest.mark.parametrize(
    ("script", "moving", "refused"),
    [
        ("forward; quit", True, False),
        # The operator's own stop went unconfirmed, and the last status still says idle.
        ("forward; stop; quit", False, False),
        # The cloud service refuses the request that ends the session.
        ("forward; quit", True, True),
    ],
)
async def test_leaving_while_the_robot_does_not_confirm_the_stop_is_an_error_exit(
    monkeypatch: pytest.MonkeyPatch, script: str, moving: bool, refused: bool
) -> None:
    """Leaving a session whose robot did not confirm a stop returns the stop unconfirmed exit code.

    This holds when the robot still moves, when the stop of the operator went unconfirmed, and when
    the cloud service refuses the request to end the session.
    """
    # Use a short wait for the confirmation of a stop, so that the test ends quickly.
    monkeypatch.setenv("MESH_STOP_CONFIRM_TIMEOUT", "0.1")
    harness = MemberHarness(Role.USER, command_ttl=0.3)
    console = _RecordingConsole()
    # Start the CLI on the script of this case.
    arguments = ["connect", ROBOT_ID, "--quiet", "--script", script]
    args = build_parser().parse_args(arguments)
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user and open the session.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ConnectRobot)
    hs = await harness.open_session(cloud, public_key=hello.public_key, req_id=req.req_id)
    # The robot reports its state and never answers a stop.
    state = _RobotState(moving=moving)  # it never answers a stop
    hs.robot.set_status_provider(state.fields)
    await hs.robot.publish_status()

    # The CLI asks to disconnect. Answer with success or, in the last case, with an error.
    disc = await cloud.expect(DisconnectRobot)
    answer: Message = Disconnected(req_id=disc.req_id, session_id=disc.session_id)
    if refused:
        answer = Error(code=ErrorCode.SESSION_NOT_FOUND.value, message="gone", req_id=disc.req_id)
    await cloud.send(answer)
    # The CLI exits with the stop unconfirmed code, warns the operator and has sent a stop command.
    assert await task == EXIT_STOP_UNCONFIRMED
    assert any(line.startswith("STOP NOT CONFIRMED") for line in console.lines)
    assert any(c == {"command": "stop"} for c in hs.inbox[Role.ROBOT].payloads(Topic.COMMAND))
    await harness.close()


async def test_a_cloud_that_stops_answering_and_a_broken_reply_have_exit_codes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cloud service that does not answer a request in time, and one that answers with the wrong
    kind of reply, each end ``run`` with the cloud error exit code.
    """
    # Use a short request timeout, so that the first case ends quickly.
    monkeypatch.setenv("MESH_REQUEST_TIMEOUT", "0.1")
    args = build_parser().parse_args(["list"])

    # No answer to the request.
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user, then never answer the list request.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    # ``run`` gives up with the cloud error exit code and says that the cloud service did not
    # answer.
    assert await task == EXIT_CLOUD_ERROR
    assert "did not answer list_robots" in console.lines[-1]
    await harness.close()

    # A reply of the wrong kind.
    harness = MemberHarness(Role.USER)
    console = _RecordingConsole()
    task = asyncio.create_task(
        run(args, transport=harness.transport, connect=harness.connect, console=console)
    )
    # Welcome the user, then answer the list request with a message of another kind.
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    req = await cloud.expect(ListRobots)
    await cloud.send(Disconnected(req_id=req.req_id, session_id="unrelated"))
    # ``run`` reports a protocol error and returns the cloud error exit code.
    assert await task == EXIT_CLOUD_ERROR
    assert console.lines[-1].startswith("Protocol error:")
    await harness.close()


def test_main_reports_configuration_problems_instead_of_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """``main`` prints a configuration problem as a short message and returns the configuration
    error exit code. No traceback is shown.
    """
    # Remove every ``MESH_`` variable first, so the environment cannot disturb the cases.
    for name in list(os.environ):
        if name.startswith("MESH_"):
            monkeypatch.delenv(name)

    # A malformed environment variable is found before any connection is tried.
    monkeypatch.setenv("MESH_REQUEST_TIMEOUT", "soon")
    assert main(["list"]) == EXIT_CONFIG_ERROR
    assert "MESH_REQUEST_TIMEOUT" in capsys.readouterr().out
    monkeypatch.delenv("MESH_REQUEST_TIMEOUT")

    # A CA bundle that cannot be read is found before any connection is tried.
    missing = str(tmp_path / "no-such-ca.pem")
    assert main(["--cloud-url", "wss://127.0.0.1:1", "--tls-ca", missing, "list"]) == (
        EXIT_CONFIG_ERROR
    )
    assert "Configuration error" in capsys.readouterr().out

    # A token would travel in clear text to another machine.
    monkeypatch.setenv("MESH_TOKEN", "operator-token")
    assert main(["--cloud-url", "ws://cloud.example:8765", "list"]) == EXIT_CONFIG_ERROR
    assert "without TLS" in capsys.readouterr().out


class _FlakyStream(io.StringIO):
    """Text input in which some lines are not valid text, as a pasted binary would be."""

    def __init__(self, lines: list[str | None]) -> None:
        """Hold the lines to serve. ``None`` stands for a line that is not valid text."""
        super().__init__()
        self._lines = list(lines)

    def readline(self, size: int = -1) -> str:
        """Return the next line, raise ``UnicodeDecodeError`` for a ``None`` entry, and return an
        empty string at the end.
        """
        if not self._lines:
            return ""
        line = self._lines.pop(0)
        if line is None:
            raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")
        return line


async def _read_all(stream: io.StringIO) -> list[str]:
    """Read every line of ``stream`` through the line source and return them stripped."""
    source = _StdinLineSource(stream)
    try:
        return [line.strip() async for line in source.lines()]
    finally:
        source.close()


async def test_one_undecodable_input_line_is_skipped() -> None:
    """One input line that is not valid text is skipped, and the lines around it are still read."""
    newline = chr(10)
    lines: list[str | None] = ["forward" + newline, None, "stop" + newline]
    assert await asyncio.wait_for(_read_all(_FlakyStream(lines)), 2.0) == ["forward", "stop"]


async def test_input_that_stays_undecodable_ends_like_end_of_file() -> None:
    """Three undecodable lines in a row end the input like the end of the file, and the line after
    them is never read.
    """
    newline = chr(10)
    lines: list[str | None] = ["forward" + newline, None, None, None, "never read" + newline]
    assert await asyncio.wait_for(_read_all(_FlakyStream(lines)), 2.0) == ["forward"]


@pytest.mark.parametrize("command", [[], ["list"], ["connect"]], ids=["top", "list", "connect"])
def test_the_help_of_each_command_names_every_setting_that_has_no_flag(
    command: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """The help of the top level command, of ``list`` and of ``connect`` each names the variable of
    the token, the heartbeat setting and all five timings.
    """
    with pytest.raises(SystemExit) as exc_info:
        build_parser().parse_args([*command, "--help"])
    assert exc_info.value.code == 0
    text = capsys.readouterr().out
    timings = [f.name for f in fields(UserConfig) if f.name.endswith(("_timeout", "_interval"))]
    assert len(timings) == 5
    for name in ("token", "quiet_heartbeats", *timings):
        assert f"MESH_{name.upper()}" in text
