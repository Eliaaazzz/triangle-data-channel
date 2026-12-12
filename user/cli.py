"""Operator CLI for listing robots and driving a robot over the pub/sub mesh.

Entry points:
- ``python -m user list [--json]``
- ``python -m user connect <robot_id> [--script "<commands>"] [--quiet]``

Reference: docs/DESIGN.md sections 4, 5, 7 and 13.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import dataclasses
import json
import logging
import math
import sys
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import TextIO

from common import event_loop
from common.config import (
    ENV_PREFIX,
    QUIET_HEARTBEATS,
    Switch,
    environment_help,
    resolve_environment,
)
from common.control import Connector, websocket_connector
from common.errors import (
    ChannelClosed,
    CloudError,
    ConfigError,
    ControlConnectError,
    MeshError,
    ProtocolError,
)
from common.logging_utils import setup_logging
from common.protocol import RobotInfo
from common.pubsub.base import Transport
from common.pubsub.zmq_node import ZmqTransport
from common.signals import interrupt_on_break
from common.teleop import (
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    EVENT_SAFETY_STOP,
    MOTION_COMMANDS,
)
from common.text import single_line
from common.topics import validate_id
from user.client import UserClient
from user.config import ENVIRONMENT_ONLY, UserConfig, add_user_arguments
from user.session import (
    EVENT_CLOSED,
    EVENT_MOTION_CANCELLED,
    EVENT_PEER_LOST,
    EVENT_PEER_RECOVERED,
    SessionEvent,
    UserSession,
)

EXIT_OK = 0
EXIT_CLOUD_ERROR = 1
EXIT_CONFIG_ERROR = 2
EXIT_CONNECTION_LOST = 3
# The session ended while the robot had not confirmed a stop.
EXIT_STOP_UNCONFIRMED = 4
EXIT_INTERRUPTED = 130

SCRIPT_SEPARATOR = ";"
# Undecodable input lines tolerated in a row before the input counts as broken.
MAX_BAD_INPUT_LINES = 3

_LOG = logging.getLogger("user.cli")
# Called by ``sleep``: returns once the operator typed a new line.
InputPending = Callable[[], Awaitable[object]]

_HELP_LINES = (
    "Commands:",
    "  forward|backward|left|right [speed]  Drive robot (speed in (0, 1])",
    "  stop                                 Stop robot and wait for idle. Extra words are ignored",
    "  say <text>                           Publish a status note",
    "  status                               Show robot state, intent, and links",
    "  sleep <seconds>                      Wait. In a terminal, new input ends the wait",
    "  help                                 Show this command list",
    "  quit | exit                          Disconnect and exit",
)


class Console:
    """Operator facing output sink. Writes lines to stdout separately from stderr logs."""

    def __init__(self, stream: TextIO | None = None) -> None:
        """Keep ``stream`` for the output.

        Without one, each write goes to whatever ``sys.stdout`` is at that moment.
        """
        self._stream = stream

    def write(self, text: str) -> None:
        """Write ``text`` as one line and flush it.

        Characters that are not printable appear as escape sequences.
        """
        stream = self._stream if self._stream is not None else sys.stdout
        # Robots and the cloud service choose parts of this text. A control character in it
        # must never reach the operator's terminal.
        stream.write(f"{single_line(text)}\n")
        stream.flush()


STOP_UNCONFIRMED = "STOP NOT CONFIRMED: the robot did not report a stop as executed."


def stop_unconfirmed_text(session: UserSession) -> str:
    """What the operator must know when the robot did not report a stop as executed."""
    return (
        f"{STOP_UNCONFIRMED} Without renewals its motion lease ends within "
        f"{session.command_ttl:g} s."
    )


@dataclasses.dataclass
class Outcome:
    """What a run learned that its exit code must report, also when it was interrupted.

    ``run`` fills it in while it ends, so ``main`` can read it after the event loop raised.
    """

    stop_unconfirmed: bool = False


def format_robot_row(robot: RobotInfo) -> str:
    """Format one robot directory entry for human readable CLI output."""
    availability = "busy" if robot.busy else "idle"
    operator = robot.operator if robot.operator is not None else "-"
    return (
        f"{robot.robot_id}  {robot.status}  {availability}  "
        f"operator={operator}  last_seen={robot.last_seen_age:.1f}s"
    )


def format_links(links: Mapping[str, bool]) -> str:
    """Format the six directed mesh link states on one line."""
    entries = ", ".join(f"{name}={'ok' if up else 'down'}" for name, up in links.items())
    return f"Links: {entries}"


def format_event(event: SessionEvent) -> str:
    """Render one ``SessionEvent`` as an operator facing line."""
    # An executed or rejected command shows its number, when the event carries one. A rejection also
    # shows its reason.
    if event.kind == EVENT_COMMAND_EXECUTED:
        seq = f" (seq {event.command_seq})" if event.command_seq is not None else ""
        return f"[robot] command_executed{seq}"
    if event.kind == EVENT_COMMAND_REJECTED:
        reason = f": {event.reason}" if event.reason else ""
        seq = f" (seq {event.command_seq})" if event.command_seq is not None else ""
        return f"[robot] command_rejected{reason}{seq}"
    # A safety stop shows its reason and the epoch the robot moved to.
    if event.kind == EVENT_SAFETY_STOP:
        parts: list[str] = []
        if event.reason:
            parts.append(event.reason)
        if event.epoch is not None:
            parts.append(f"epoch {event.epoch}")
        suffix = f": {', '.join(parts)}" if parts else ""
        return f"[robot] SAFETY STOP{suffix}"
    # Events of the session itself: a cancelled motion, a lost or recovered peer, and the end of the
    # session.
    if event.kind == EVENT_MOTION_CANCELLED:
        reason = f": {event.reason}" if event.reason else ""
        detail = f" ({event.detail})" if event.detail else ""
        return f"[session] motion_cancelled{reason}{detail}"
    if event.kind in (EVENT_PEER_LOST, EVENT_PEER_RECOVERED):
        return f"[session] {event.kind}: {event.detail}"
    if event.kind == EVENT_CLOSED:
        reason = event.reason or "unknown"
        detail = f" ({event.detail})" if event.detail else ""
        return f"[session] closed: {reason}{detail}"
    # Any other kind shows by name.
    return f"[session] {event.kind}"


class CommandInterpreter:
    """Parses and executes operator commands against one ``UserSession``."""

    def __init__(
        self,
        session: UserSession,
        console: Console,
        *,
        input_pending: InputPending | None = None,
    ) -> None:
        """Keep the session the commands run on and the console for the answers.

        With ``input_pending``, a ``sleep`` ends early when the operator types a line.
        """
        self._session = session
        self._console = console
        self._input_pending = input_pending

    async def execute(self, line: str) -> bool:
        """Run one command line. Return False when the operator requests exit."""
        # A blank line does nothing. Otherwise split it into the command word, matched in any case,
        # and the rest.
        stripped = line.strip()
        if not stripped:
            return True
        parts = stripped.split(None, 1)
        cmd = parts[0].lower()
        rest = parts[1].strip() if len(parts) > 1 else ""

        # Dispatch on the command word. Quit and exit return False, and the CLI disconnects.
        if cmd in ("quit", "exit"):
            self._console.write("Disconnecting.")
            return False
        if cmd == "help":
            for help_line in _HELP_LINES:
                self._console.write(help_line)
            return True
        if cmd in MOTION_COMMANDS:
            await self._run_drive(cmd, rest)
            return True
        if cmd == "stop":
            await self._run_stop(rest)
            return True
        if cmd == "say":
            await self._run_say(rest)
            return True
        if cmd == "status":
            self._run_status()
            return True
        if cmd == "sleep":
            await self._run_sleep(rest)
            return True
        # An unknown word is reported, and the session goes on.
        self._console.write(f"Unknown command: {cmd}. Type 'help' for available commands.")
        return True

    async def _run_drive(self, name: str, arg: str) -> None:
        """Parse the optional speed and drive the robot.

        Usage errors and refusals of the session are written to the console.
        """
        # The speed is optional. A malformed one is reported, and nothing is sent.
        speed: float | None = None
        if arg:
            tokens = arg.split()
            if len(tokens) != 1:
                self._console.write(f"Usage: {name} [speed]")
                return
            try:
                speed = float(tokens[0])
            except ValueError:
                self._console.write(f"Invalid speed: {tokens[0]!r}")
                return
        # A bad speed or a refusal, such as a robot that never reported armed, ends as a message.
        try:
            await self._session.drive(name, speed)
        except MeshError as exc:
            self._console.write(f"Drive error: {exc}")
            return
        # The command left. The robot's answer arrives as an event.
        if speed is not None:
            self._console.write(f"Sent {name} (speed {speed}).")
        else:
            self._console.write(f"Sent {name}.")

    async def _run_stop(self, arg: str) -> None:
        """Stop the robot and report whether it confirmed the stop.

        Words after ``stop`` are ignored with a note.
        """
        if arg:
            # A stop is never refused for the way it was typed: "stop now" stops.
            self._console.write(f"Stopping. Ignored {arg!r}: stop takes no argument.")
        confirmed = await self._session.stop()
        if confirmed:
            self._console.write("Stopped (confirmed idle).")
        elif self._session.closed:
            self._console.write("Stop not sent: the session is closed.")
        else:
            self._console.write(stop_unconfirmed_text(self._session))

    async def _run_say(self, text: str) -> None:
        """Publish ``text`` as a note and echo it, or write why the session refused it."""
        try:
            await self._session.say(text)
        except (ValueError, MeshError) as exc:
            self._console.write(f"Say error: {exc}")
            return
        self._console.write(f"Said: {text.strip()}")

    def _run_status(self) -> None:
        """Write the robot's latest status, the motion intent and the state of the six links."""
        # The robot's state, from a status no older than the peer timeout.
        robot = self._session.robot
        if robot is None:
            self._console.write("Robot: unknown (waiting for its next status)")
        else:
            fault = f" fault={robot.fault}" if robot.fault else ""
            self._console.write(
                f"Robot: state={robot.state} armed={robot.armed} epoch={robot.epoch} "
                f"motors=({robot.left:.2f}, {robot.right:.2f}){fault}"
            )
        # The motion intent, with its speed when one was given.
        intent = self._session.intent
        if intent is None:
            self._console.write("Intent: none")
        elif intent.speed is not None:
            self._console.write(
                f"Intent: {intent.name} (speed={intent.speed}, epoch={intent.epoch})"
            )
        else:
            self._console.write(f"Intent: {intent.name} (epoch={intent.epoch})")
        # The six directed links of the mesh.
        self._console.write(format_links(self._session.links()))

    async def _run_sleep(self, arg: str) -> None:
        """Wait ``arg`` seconds.

        A closed session, or a line typed in a terminal, ends the wait early.
        """
        # One argument: a finite number of seconds, zero or more.
        tokens = arg.split()
        if len(tokens) != 1:
            self._console.write("Usage: sleep <seconds>")
            return
        try:
            seconds = float(tokens[0])
        except ValueError:
            self._console.write(f"Invalid duration: {tokens[0]!r}")
            return
        if not math.isfinite(seconds) or seconds < 0:
            self._console.write(f"Invalid duration: {tokens[0]!r}")
            return
        # The wait ends early when the session closes, and when the operator types: a
        # "stop" entered during a long sleep must not wait for the sleep to finish.
        waits = [asyncio.ensure_future(self._session.wait_closed())]
        typed: asyncio.Future[object] | None = None
        if self._input_pending is not None:
            typed = asyncio.ensure_future(self._input_pending())
            waits.append(typed)
        # Stop at the timeout, the end of the session or new input, whichever comes first.
        try:
            done, _ = await asyncio.wait(
                waits, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for waiter in waits:
                waiter.cancel()
            await asyncio.gather(*waits, return_exceptions=True)
        # Say so when new input ended the sleep.
        if typed is not None and typed in done:
            self._console.write("Sleep ended early: new input.")


async def _script_lines(script: str) -> AsyncIterator[str]:
    """Yield the commands of a ``--script`` text one by one, split at each semicolon."""
    for part in script.split(SCRIPT_SEPARATOR):
        yield part


class _StdinLineSource:
    """Daemon thread reader that feeds stdin lines into an asyncio queue."""

    def __init__(self, stream: TextIO | None = None) -> None:
        """Start a daemon thread that feeds the lines of ``stream`` to the running event loop.

        ``stream`` defaults to ``sys.stdin``.
        """
        self._stream = stream if stream is not None else sys.stdin
        self._loop = asyncio.get_running_loop()
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._pending = asyncio.Event()
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._read_loop, name="user-stdin", daemon=True)
        self._thread.start()

    @property
    def interactive(self) -> bool:
        """True if a person types the input. Piped input arrives all at once."""
        try:
            return self._stream.isatty()
        except ValueError:  # the stream is closed
            return False

    def _read_line(self) -> str:
        """The next line, or an empty string at the end of the input."""
        for _ in range(MAX_BAD_INPUT_LINES):
            try:
                return self._stream.readline()
            except UnicodeDecodeError:
                # One line that is no valid text does not end the session.
                _LOG.warning("ignored an input line that is not valid text")
            except (OSError, ValueError):  # the stream was closed under the reader
                return ""
        return ""

    def _read_loop(self) -> None:
        """Pass each line to the event loop, and None at the end of the input.

        This runs on the reader thread and stops quietly once ``close`` was called.
        """
        while True:
            line = self._read_line()
            if self._stopped.is_set():
                return  # close() came while the line was read, and nobody reads it now
            self._enqueue(line if line else None)
            if not line:
                return

    def _enqueue(self, item: str | None) -> None:
        """Hand ``item`` to the event loop from the reader thread.

        Nothing happens once the loop is closed.
        """
        if self._loop.is_closed():
            return
        with contextlib.suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._put, item)

    def _put(self, item: str | None) -> None:
        """Queue ``item`` on the event loop and flag that input is waiting."""
        self._queue.put_nowait(item)
        self._pending.set()

    async def lines(self) -> AsyncIterator[str]:
        """Yield each input line until the input ends.

        The pending flag clears once the queue is empty.
        """
        while True:
            item = await self._queue.get()
            if self._queue.empty():
                self._pending.clear()
            if item is None:
                return
            yield item

    async def wait_pending(self) -> None:
        """Return once a line is waiting to be read."""
        await self._pending.wait()

    def close(self) -> None:
        """Stop the reader thread after its current read.

        That read may wait for input, and the daemon thread never holds up the exit of the program.
        """
        self._stopped.set()


def build_parser() -> argparse.ArgumentParser:
    """Create the argument parser for ``python -m user``."""
    # The help of each command ends with the settings that exist only as variables.
    epilog = environment_help(ENVIRONMENT_ONLY)
    # connect has a flag for the heartbeat setting: --quiet.
    quiet = f"{ENV_PREFIX}QUIET_HEARTBEATS"
    connect_epilog = environment_help(
        {name: text for name, text in ENVIRONMENT_ONLY.items() if name != quiet}
    )
    # The root parser takes the user and network flags before the subcommand.
    raw = argparse.RawDescriptionHelpFormatter
    parser = argparse.ArgumentParser(
        prog="python -m user",
        description="Operator CLI for robot teleop.",
        epilog=epilog,
        formatter_class=raw,
    )
    add_user_arguments(parser)
    subparsers = parser.add_subparsers(dest="command", required=True)

    # ``list`` takes the same flags again after its name, and ``--json``.
    list_parser = subparsers.add_parser(
        "list", help="List robots registered with the cloud.", epilog=epilog, formatter_class=raw
    )
    add_user_arguments(list_parser, suppress_defaults=True)
    list_parser.add_argument("--json", action="store_true", help="Print the robot list as JSON.")

    # ``connect`` takes the same flags, the robot id, an optional script and ``--quiet``.
    connect_parser = subparsers.add_parser(
        "connect",
        help="Connect to one robot session.",
        epilog=connect_epilog,
        formatter_class=raw,
    )
    add_user_arguments(connect_parser, suppress_defaults=True)
    connect_parser.add_argument("robot_id", help="Target robot identifier.")
    connect_parser.add_argument(
        "--script",
        default=None,
        help="Semicolon separated commands to execute without reading stdin. "
        "A note for 'say' cannot contain a semicolon.",
    )
    connect_parser.add_argument(
        "--quiet",
        action=Switch,
        default=QUIET_HEARTBEATS,
        help="Move periodic status heartbeats to DEBUG logs "
        f"(env {ENV_PREFIX}QUIET_HEARTBEATS, default off).",
    )
    return parser


async def run(
    args: argparse.Namespace,
    *,
    transport: Transport,
    connect: Connector,
    console: Console,
    lines: AsyncIterator[str] | None = None,
    outcome: Outcome | None = None,
) -> int:
    """Run the parsed command. ``outcome`` learns of a stop left unconfirmed, also on Ctrl+C."""
    # Settings come first: a bad setting or robot id exits with code 2 before anything connects.
    try:
        config = UserConfig.from_args(args)
        if args.command == "connect":
            validate_id(args.robot_id, "robot id")
    except (ConfigError, ProtocolError) as exc:
        console.write(f"Configuration error: {exc}")
        return EXIT_CONFIG_ERROR

    # Start the client, then run the subcommand.
    client = UserClient(config, transport=transport, connect=connect)
    try:
        await client.start()
        if args.command == "list":
            return await _run_list(client, console, as_json=bool(args.json))
        if args.command == "connect":
            return await _run_connect(
                client,
                args.robot_id,
                console,
                script=args.script,
                lines=lines,
            )
        console.write(f"Unknown subcommand: {args.command!r}")
        return EXIT_CONFIG_ERROR
    # Exit codes: 1 for an error of the cloud service or the protocol, 3 for a lost connection.
    except CloudError as exc:
        console.write(f"{exc.code}: {exc.message}")
        return EXIT_CLOUD_ERROR
    except (ControlConnectError, ChannelClosed) as exc:
        console.write(f"Connection lost: {exc}")
        return EXIT_CONNECTION_LOST
    except asyncio.TimeoutError:
        console.write("Connection lost: the cloud service did not answer in time")
        return EXIT_CONNECTION_LOST
    except ProtocolError as exc:
        console.write(f"Protocol error: {exc}")
        return EXIT_CLOUD_ERROR
    # The client always closes, and ``outcome`` learns of any stop left unconfirmed.
    finally:
        await client.close()
        if outcome is not None and client.stop_unconfirmed:
            outcome.stop_unconfirmed = True


async def _run_list(client: UserClient, console: Console, *, as_json: bool) -> int:
    """Print the robot directory: one row per robot, or one JSON array with ``--json``.

    A note counts the robots that did not fit the reply.
    """
    reply = await client.robot_list()
    robots = reply.robots
    # The cloud service cuts a list that does not fit one message and counts what it left out.
    note = _omitted_note(reply.omitted) if reply.omitted else None
    # With ``--json``, stdout carries only the JSON array, and the note goes to the log.
    if as_json:
        console.write(json.dumps([dataclasses.asdict(robot) for robot in robots]))
        if note:
            _LOG.warning("%s", note)  # stdout stays one JSON document
        return EXIT_OK
    # An empty list says so in words.
    if not robots and not note:
        console.write("No robots connected.")
        return EXIT_OK
    # One line per robot, then the note on the robots left out.
    for robot in robots:
        console.write(format_robot_row(robot))
    if note:
        console.write(note)
    return EXIT_OK


def _omitted_note(count: int) -> str:
    """The sentence that tells how many robots the cloud service left out of the list."""
    noun = "robot is" if count == 1 else "robots are"
    return f"{count} more {noun} not shown: the list fits one 64 KiB message."


async def _run_connect(
    client: UserClient,
    robot_id: str,
    console: Console,
    *,
    script: str | None,
    lines: AsyncIterator[str] | None,
) -> int:
    """Connect to ``robot_id``, run the operator's lines and end the session.

    Return the exit code.
    """
    # Connect, print the session and its links, and print every session event from here on.
    session = await client.connect_robot(robot_id)
    session.add_listener(lambda event: console.write(format_event(event)))
    console.write(f"Connected to {session.robot_id} (session {session.session_id}).")
    console.write(format_links(session.links()))
    if session.closed:
        # The end overtook the reply to connect_robot, so the listener came too late for it.
        reason, detail = session.close_reason, session.close_detail
        console.write(format_event(SessionEvent(kind=EVENT_CLOSED, detail=detail, reason=reason)))

    # Lines come from the caller, ``--script`` or stdin. Typing in a terminal ends a ``sleep``.
    stdin_source: _StdinLineSource | None = None
    input_pending: InputPending | None = None
    if lines is not None:
        line_iter = lines
    elif script is not None:
        line_iter = _script_lines(script)
    else:
        stdin_source = _StdinLineSource()
        line_iter = stdin_source.lines()
        if stdin_source.interactive:
            input_pending = stdin_source.wait_pending
    # Run the lines. The stdin reader stops whatever happens.
    try:
        code = await _process_session_lines(session, console, line_iter, input_pending)
    finally:
        if stdin_source is not None:
            stdin_source.close()
    # A lost session ends the run at once. Otherwise ``_leave`` ends the session, and the exit code
    # says whether the robot confirmed a stop that was due.
    if code != EXIT_OK:
        return code
    return await _leave(client, session, console)


async def _leave(client: UserClient, session: UserSession, console: Console) -> int:
    """End the session after the operator's last line and return the exit code.

    A robot that was moving must confirm the stop first, and a script that drives it learns
    from the exit code when it did not. A session that ended by itself a moment ago counts
    too: nobody asked its robot to stop.
    """
    confirmed = await client.disconnect()
    if confirmed and not session.stop_owed:
        return EXIT_OK
    console.write(stop_unconfirmed_text(session))
    return EXIT_STOP_UNCONFIRMED


async def _next_line(line_iter: AsyncIterator[str]) -> str:
    """Await the next line of ``line_iter`` inside a coroutine, which ``asyncio.create_task`` needs.

    Raise ``StopAsyncIteration`` at the end.
    """
    return await line_iter.__anext__()


async def _process_session_lines(
    session: UserSession,
    console: Console,
    line_iter: AsyncIterator[str],
    input_pending: InputPending | None = None,
) -> int:
    """Run the operator's lines until the input ends or the operator quits, and return ``EXIT_OK``.

    Return ``EXIT_CONNECTION_LOST`` as soon as the session closes.
    """
    # The interpreter, and one task that waits for the end of the session during the whole run. Each
    # line gets a task of its own.
    interpreter = CommandInterpreter(session, console, input_pending=input_pending)
    closed_task = asyncio.create_task(session.wait_closed(), name="cli-wait-closed")
    next_task: asyncio.Task[str] | None = None
    try:
        while True:
            # A session that has ended stops the loop before the next line is read.
            if session.closed:
                return EXIT_CONNECTION_LOST
            # Wait for the next line or the end of the session, whichever comes first.
            next_task = asyncio.create_task(_next_line(line_iter), name="cli-next-line")
            done, _ = await asyncio.wait(
                {next_task, closed_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if closed_task in done:
                return EXIT_CONNECTION_LOST
            # The session can end in the turn of the loop in which a line arrives. The
            # check comes first on every path, so the last line never hides that end.
            try:
                line = next_task.result()
            except StopAsyncIteration:
                return EXIT_CONNECTION_LOST if session.closed else EXIT_OK
            # Run the line. A session that ended meanwhile, or a quit, ends the loop.
            keep_going = await interpreter.execute(line)
            if session.closed:
                return EXIT_CONNECTION_LOST
            if not keep_going:
                return EXIT_OK
    finally:
        # Every way out ends both waits. A cancel, from Ctrl+C for example, can come while a
        # line is awaited. That wait keeps the line source busy, so it has to end here too.
        waits = [task for task in (closed_task, next_task) if task is not None]
        for task in waits:
            task.cancel()
        await asyncio.gather(*waits, return_exceptions=True)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point that wires ZeroMQ, WebSocket control, and logging."""
    console = Console()
    # Parse the flags, and read each absent one from its environment variable. Bad input exits with
    # code 2, and ``--help`` with 0.
    try:
        args = resolve_environment(build_parser().parse_args(argv))
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else EXIT_CONFIG_ERROR
    except ConfigError as exc:  # a malformed MESH_* environment variable
        console.write(f"Configuration error: {exc}")
        return EXIT_CONFIG_ERROR
    # Logs go to stderr, the operator's lines to stdout. Ctrl+Break on Windows acts like Ctrl+C.
    setup_logging(args.log_level)
    interrupt_on_break()
    outcome = Outcome()
    # Run the command on a new event loop. ``outcome`` outlives that loop, so after a Ctrl+C it
    # still tells of an unconfirmed stop.
    try:
        return event_loop.run(_start(args, console=console, outcome=outcome))
    except KeyboardInterrupt:
        # The robot's program gives the same rule: a stop in doubt outranks the interrupt.
        if outcome.stop_unconfirmed:
            console.write(f"{STOP_UNCONFIRMED} Its motion lease ends by itself.")
            return EXIT_STOP_UNCONFIRMED
        return EXIT_INTERRUPTED


async def _start(args: argparse.Namespace, *, console: Console, outcome: Outcome) -> int:
    """Wire the transports on the running loop and run the command.

    On Windows the ZeroMQ transport checks the event loop it will run on. Before the loop
    runs, it could only assume asyncio's default, which needs the ``tornado`` package.
    """
    try:
        transport = ZmqTransport.for_hosts(args.bind_host, args.advertise_host)
        connect = websocket_connector(args.cloud_url, tls_ca=args.tls_ca)
    except ConfigError as exc:
        console.write(f"Configuration error: {exc}")
        return EXIT_CONFIG_ERROR
    return await run(args, transport=transport, connect=connect, console=console, outcome=outcome)
