"""The operator's terminal: what ``user.cli`` reads from standard input and the lines it shows."""

from __future__ import annotations

import asyncio
import io
import queue
import sys
import threading

import pytest

from common.protocol import Disconnected, DisconnectRobot
from common.teleop import EVENT_SAFETY_STOP
from tests.helpers import ROBOT_ID, eventually
from tests.unit.test_user_cli import _start_cli_connect
from user.cli import EXIT_OK, _StdinLineSource, format_event
from user.session import SessionEvent

PATIENT = 10.0
ENDED_EARLY = "Sleep ended early: new input."


@pytest.mark.parametrize(
    ("event", "shown"),
    [
        (SessionEvent(kind=EVENT_SAFETY_STOP), "[robot] SAFETY STOP"),
        (SessionEvent(kind=EVENT_SAFETY_STOP, epoch=5), "[robot] SAFETY STOP: epoch 5"),
        (SessionEvent(kind="robot_rebooted"), "[session] robot_rebooted"),
    ],
    ids=["safety stop without details", "safety stop without a reason", "a kind it does not know"],
)
def test_an_event_without_details_or_of_an_unknown_kind_still_shows_as_one_line(
    event: SessionEvent, shown: str
) -> None:
    """An event with no details, or of a kind that the client does not know, still shows as one
    line.
    """
    assert format_event(event) == shown


class _Terminal(io.StringIO):
    """Lines typed at a terminal, all of them typed ahead."""

    def isatty(self) -> bool:
        """Report a real terminal, so that a typed line can cut a sleep short."""
        return True


async def _leave_cleanly(argv: list[str]) -> list[str]:
    """Run ``connect`` on the current standard input. Return what it printed.

    The run must end the session with ``disconnect_robot`` and exit 0.
    """
    harness, console, running, cloud, hello, request = await _start_cli_connect(argv)
    await harness.open_session(cloud, public_key=hello.public_key, req_id=request.req_id)
    leaving = await cloud.expect(DisconnectRobot)
    await cloud.send(Disconnected(req_id=leaving.req_id, session_id=leaving.session_id))
    assert await asyncio.wait_for(running, PATIENT) == EXIT_OK
    await harness.close()
    return console.lines


async def test_a_line_typed_at_the_terminal_during_a_sleep_ends_the_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A line typed at the terminal during a sleep ends the sleep early."""
    # The operator typed "quit" while a long sleep runs: it must not wait 30 s.
    monkeypatch.setattr(sys, "stdin", _Terminal("sleep 30\nquit\n"))
    lines = await _leave_cleanly(["connect", ROBOT_ID, "--quiet"])
    assert lines.index(ENDED_EARLY) < lines.index("Disconnecting.")


async def test_a_closed_standard_input_ends_the_session_like_the_end_of_the_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A closed standard input ends the session like the end of the input does: its text never runs
    as commands, and the client leaves cleanly.
    """
    closed = io.StringIO("forward\n")
    closed.close()
    monkeypatch.setattr(sys, "stdin", closed)
    lines = await _leave_cleanly(["connect", ROBOT_ID, "--quiet"])
    assert not any(line.startswith(("Driving", "Disconnecting")) for line in lines)


class _TypedLines:
    """A terminal whose lines arrive when the test types them. An empty line is the end."""

    def __init__(self) -> None:
        """Start with no lines typed."""
        self._lines: queue.Queue[str] = queue.Queue()

    def type(self, line: str) -> None:
        """Type one line. An empty line is the end of the input."""
        self._lines.put(line)

    def readline(self) -> str:
        """Wait for the next typed line, as reading a terminal does."""
        return self._lines.get()

    def isatty(self) -> bool:
        """Report a terminal."""
        return True


def _new_reader_thread(before: set[threading.Thread]) -> threading.Thread:
    """The reader thread named ``user-stdin`` that started after the threads in ``before``."""
    started = set(threading.enumerate()) - before
    (reader,) = [thread for thread in started if thread.name == "user-stdin"]
    return reader


async def test_a_line_typed_after_the_input_closed_is_dropped_and_its_reader_ends() -> None:
    """A line typed after the line source was closed is dropped, and its reader thread ends."""
    terminal = _TypedLines()
    before = set(threading.enumerate())
    source = _StdinLineSource(terminal)  # type: ignore[arg-type]
    reader = _new_reader_thread(before)
    lines = source.lines()
    terminal.type("forward\n")
    assert await asyncio.wait_for(lines.__anext__(), PATIENT) == "forward\n"
    source.close()  # the session is over while the reader waits for the next line
    terminal.type("stop\n")
    await eventually(lambda: not reader.is_alive(), what="the end of the reader thread")
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(lines.__anext__(), 0.05)  # nothing reached the session


def test_a_line_read_after_the_event_loop_closed_is_dropped_without_an_error() -> None:
    """A line read after the event loop closed is dropped without an error."""
    # The program's event loop has ended while its reader still waits for a line, as when
    # the operator presses Enter as the program exits.
    # A terminal, and an event loop that the test closes itself.
    terminal = _TypedLines()
    loop = asyncio.new_event_loop()
    before = set(threading.enumerate())

    async def open_source() -> None:
        """Open a line source in the loop, which starts its reader thread."""
        _StdinLineSource(terminal)  # type: ignore[arg-type]

    # Run the loop only long enough to start the line source, then close it while the reader thread
    # still waits for a line.
    loop.run_until_complete(open_source())
    reader = _new_reader_thread(before)
    loop.close()
    # Type a line and then the end of the input. The reader reads the line, finds the loop closed
    # and ends.
    terminal.type("stop\n")
    terminal.type("")
    reader.join(PATIENT)
    # An error in the thread would fail the test: pytest turns it into an error.
    assert not reader.is_alive()
