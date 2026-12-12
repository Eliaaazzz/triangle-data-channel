"""One command demo: a cloud service, a robot and a scripted operator on this machine.

    python demo.py
    python demo.py --all                      # also print the periodic status heartbeats
    python demo.py --script "forward; sleep 2; stop; quit"
    python demo.py --kill-operator            # kill the operator while the robot drives

Every entity is a real, separate program, started the same way the README starts them by
hand. Their output is relayed here with a prefix, so one terminal shows what each entity
receives. The Player is spawned by the cloud service when the operator connects. Before
that, ``python -m user list`` shows the robots the cloud service knows.

Each entity receives a status heartbeat from each of its two peers once a second. The demo
shows the first status message on each of these six links and hides the later heartbeats.
Every other message an entity receives is shown. ``--all`` shows the heartbeats too.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from common.config import is_loopback
from common.teleop import STATE_OFFLINE, STOP_LEASE_EXPIRED, STOP_SESSION_CLOSED, STOP_USER_LOST

ROOT = Path(__file__).resolve().parent
DEFAULT_HOST = "127.0.0.1"
DEFAULT_ROBOT_ID = "jetbot-01"
DEFAULT_SCRIPT = (
    "say hello from the operator; sleep 2.5; forward; sleep 2.5; "
    "left 0.3; sleep 1.5; stop; sleep 1; status; quit"
)
START_TIMEOUT = 20.0
STOP_TIMEOUT = 5.0
# How often a wait for a line looks at the processes it watches.
WATCH_INTERVAL = 0.1
DEFAULT_TIME_LIMIT = 300.0
# Every program prints every heartbeat it receives. The demo hides the repeated ones itself.
QUIET_ENV = "MESH_QUIET_HEARTBEATS"
PLAYER_MARK = "[player"
# The demo runs the cloud service in dev mode, which refuses to start next to a secret.
AUTH_ENV = ("MESH_AUTH_SECRET", "MESH_TOKEN", "MESH_DEV")
WINDOWS = os.name == "nt"
# Windows: each program gets its own process group, so it can be sent Ctrl+Break alone.
NEW_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
# What the robot logs when its motors start to drive forward, and when they stop.
DRIVING_FORWARD = "forward(speed="
MOTORS_STOPPED = "stop() -> motors left=+0.00 right=+0.00"
SAFETY_STOP = "safety stop reason="
# How ``robot.safety`` logs a stop: "safety stop reason=<reason> epoch=<n> was_moving=<bool>".
SAFETY_STOP_LINE = re.compile(
    r"safety stop reason=(?P<reason>\S+) epoch=\d+ was_moving=(?P<moving>True|False)"
)
# The ways a robot stops by itself when its operator dies: the cloud service closes the
# session, the robot stops hearing the operator, or the motion lease runs out.
SELF_STOP_REASONS = frozenset({STOP_SESSION_CLOSED, STOP_USER_LOST, STOP_LEASE_EXPIRED})
# What the cloud service logs when it closes a session, and when the session's Player exits.
SESSION_CLOSED = ": closed ("
PLAYER_EXITED = "exited with code"
# A robot must stop by itself this soon after its operator dies. The session close stops it
# within milliseconds. Without it, the motion lease ends within 3 s, the default command_ttl.
SELF_STOP_LIMIT = 5.0
# How an entity logs a status message it received (``common.mesh.MeshSession``):
# "<time> <level> [<entity>] RECV robot/<robot id>/status from=<peer> seq=<n> <json body>".
RECEIVED_STATUS = re.compile(
    r"^\S+ +\S+ +\[(?P<receiver>[^\]]+)\] RECV \S+/status from=(?P<sender>\S+) seq=\d+ "
    r"(?P<body>.*)$"
)

# Decides whether a line of output is echoed. Every line is kept for ``wait_for_line``.
LineFilter = Callable[[str], bool]


class DemoFailed(RuntimeError):
    """The demo could not show what it set out to show."""


class ProcessExited(DemoFailed):
    """A process the demo started has exited while the demo still needed it."""


def free_port(host: str = DEFAULT_HOST) -> int:
    """A TCP port that is free right now."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind((host, 0))
        return int(probe.getsockname()[1])


def print_line(label: str, text: str) -> None:
    """Print one line of output under ``label``, in the column of the relayed output.

    A character the terminal cannot encode prints as ``?``.
    """
    encoding = getattr(sys.stdout, "encoding", None) or "utf-8"
    sys.stdout.write(f"{label:>6} | {text}\n".encode(encoding, "replace").decode(encoding))
    sys.stdout.flush()


def is_heartbeat(body: str) -> bool:
    """True for a status body without news, by the rule of ``common.mesh.MeshSession``.

    A note, an event and the offline goodbye are news. A body that is no JSON object counts
    as news too, so that it is shown.
    """
    try:
        status = json.loads(body)
    except (ValueError, RecursionError):
        return False
    return (
        isinstance(status, dict)
        and "event" not in status
        and "note" not in status
        and status.get("state") != STATE_OFFLINE
    )


class HeartbeatFilter:
    """Shows the first status message on each link and hides the later heartbeats.

    A link is a receiving entity and the peer that sent the message. The first status
    message on a link shows that the link works, and the heartbeats after it repeat that
    once a second. Every line that is no received status message is shown.
    """

    def __init__(self) -> None:
        """Start with no link seen, so the first status message on every link is shown."""
        self._links: set[tuple[str, str]] = set()

    def __call__(self, line: str) -> bool:
        """Return True to show ``line``.

        Only a heartbeat on a link that has already shown a status message is hidden.
        """
        match = RECEIVED_STATUS.match(line)
        if match is None:
            return True
        link = (match["receiver"], match["sender"])
        if link not in self._links:
            self._links.add(link)
            return True
        return not is_heartbeat(match["body"])


class ManagedProcess:
    """A child Python module whose output is relayed line by line with a prefix.

    ``spawns_player`` marks the cloud service: the Players it spawns write to its output, so
    their lines are relayed under the label ``player``. ``show`` picks the lines to echo.
    """

    def __init__(
        self,
        label: str,
        module: str,
        arguments: Sequence[str],
        *,
        env: Mapping[str, str] | None = None,
        echo: bool = True,
        spawns_player: bool = False,
        show: LineFilter | None = None,
    ) -> None:
        """Start ``python -m module`` with ``arguments`` and a thread that relays its output.

        The child runs in the repository root, with ``env`` added to this process's environment.
        """
        # Keep the label and the echo settings. ``lines`` holds the output read so far, ``_changed``
        # wakes whoever waits on it, and ``_finished`` marks the end of the output.
        self.label = label
        self.lines: list[str] = []
        self._echo = echo
        self._spawns_player = spawns_player
        self._show = show
        self._changed = threading.Condition()
        self._finished = False
        # Run the module unbuffered (-u), so each line shows at once. Its stderr shares the pipe,
        # and on Windows the child gets a process group of its own (``NEW_GROUP``).
        self._process = subprocess.Popen(
            [sys.executable, "-u", "-m", module, *arguments],
            cwd=ROOT,
            env={**os.environ, **(env or {})},
            creationflags=NEW_GROUP,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        # A daemon thread reads the output, so the pipe never fills and blocks the child.
        self._reader = threading.Thread(target=self._relay, name=f"relay-{label}", daemon=True)
        self._reader.start()

    @property
    def pid(self) -> int:
        """The operating system's id of the child process. The kill test prints it."""
        return self._process.pid

    @property
    def returncode(self) -> int | None:
        """The exit code of the child, or None while it runs. Reading it never blocks."""
        return self._process.poll()

    @property
    def output_closed(self) -> bool:
        """True once every process that held this output stream has exited."""
        return self._finished

    @property
    def line_count(self) -> int:
        """The number of output lines read so far. ``wait_for_line`` can skip them."""
        with self._changed:
            return len(self.lines)

    def _relay(self) -> None:
        """Read the output line by line: echo each line the filter shows, keep every line in
        ``lines`` and wake the waiters. This runs on the reader thread and marks the output closed
        when the pipe ends.
        """
        assert self._process.stdout is not None
        for raw in self._process.stdout:
            line = raw.rstrip("\n")
            self._echo_line(line)  # first: whoever waits for this line prints after it
            with self._changed:
                self.lines.append(line)
                self._changed.notify_all()
        with self._changed:
            self._finished = True
            self._changed.notify_all()

    def _echo_line(self, line: str) -> None:
        """Print ``line`` unless the filter hides it. A terminal that fails ends the echo."""
        if not self._echo or (self._show is not None and not self._show(line)):
            return
        label = "player" if self._spawns_player and PLAYER_MARK in line else self.label
        try:
            print_line(label, line)
        except (OSError, ValueError):
            # Nobody reads the demo's output any more. The relay reads on, so the program never
            # blocks on a full pipe and every wait still sees its lines.
            self._echo = False

    def wait_for_line(
        self,
        fragment: str,
        timeout: float = START_TIMEOUT,
        *,
        watch: Sequence[ManagedProcess] = (),
        since: int = 0,
    ) -> str:
        """Return the first output line that contains ``fragment``, skipping ``since`` lines.

        Raise ``TimeoutError`` on timeout or when this process ends. Raise ``ProcessExited``
        as soon as a process in ``watch`` has exited: the line may never come then.
        """
        # One deadline for the whole wait. ``seen`` counts the lines already searched.
        deadline = time.monotonic() + timeout
        seen = since
        with self._changed:
            while True:
                # Search only the lines that arrived since the last look.
                for line in self.lines[seen:]:
                    if fragment in line:
                        return line
                seen = len(self.lines)
                # A watched process that has exited ends the wait with ``ProcessExited``: it may be
                # why the line never comes.
                for other in watch:
                    if other.returncode is not None:
                        raise ProcessExited(
                            f"{other.label} exited with code {other.returncode} "
                            f"while waiting for {fragment!r} from {self.label}"
                        )
                # Give up at the deadline, or when the output has ended and no line can come.
                remaining = deadline - time.monotonic()
                if self._finished or remaining <= 0:
                    how = self._how_it_ended() if self._finished else "timeout"
                    raise TimeoutError(f"{self.label}: no output containing {fragment!r} ({how})")
                # Wait for a new line at most ``WATCH_INTERVAL``, then look at the watch list again.
                self._changed.wait(min(remaining, WATCH_INTERVAL))

    def _how_it_ended(self) -> str:
        """The exit code of a process whose output has closed. The exit may still be under way."""
        try:
            return f"exited with code {self._process.wait(STOP_TIMEOUT)}"
        except subprocess.TimeoutExpired:
            return "output ended"

    def wait_for_output_end(self, timeout: float) -> bool:
        """Wait until the output stream closes: the process and its children are gone."""
        deadline = time.monotonic() + timeout
        with self._changed:
            while not self._finished:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._changed.wait(remaining)
        return True

    def wait(self, timeout: float | None = None) -> int:
        """Wait for the child to exit, then give the relay up to ``STOP_TIMEOUT`` seconds to finish.

        Return the exit code, or raise ``subprocess.TimeoutExpired`` after ``timeout`` seconds.
        """
        code = self._process.wait(timeout)
        self._reader.join(STOP_TIMEOUT)
        return code

    def interrupt(self) -> None:
        """Ask the process to shut down in order, the way Ctrl+C in its terminal would."""
        if WINDOWS:
            # Windows cannot deliver Ctrl+C to one child of a shared console. Ctrl+Break
            # reaches one process group, and the programs treat it like Ctrl+C.
            try:
                self._process.send_signal(signal.CTRL_BREAK_EVENT)
            except OSError:  # no console to send it through
                self._process.terminate()
        else:
            self._process.send_signal(signal.SIGINT)

    def stop(self, timeout: float = STOP_TIMEOUT) -> int:
        """Ask the process to stop, then make sure it did."""
        if self._process.poll() is None:
            self.interrupt()
            try:
                self._process.wait(timeout)
            except subprocess.TimeoutExpired:
                self._process.kill()
        return self.wait(timeout)

    def kill(self) -> None:
        """Die at once, without any cleanup."""
        with contextlib.suppress(OSError):
            self._process.kill()
        self._process.wait()


def host_problem(host: str) -> str | None:
    """Why the demo cannot run its programs on ``host``, or None if it can."""
    if ":" in host:
        return (
            f"--host {host!r} looks like an IPv6 address. The data plane uses IPv4 addresses "
            "and host names only: use 127.0.0.1 or localhost"
        )
    if not is_loopback(host):  # the rule the cloud service applies to --dev
        return (
            f"--host {host!r} is not a loopback address. The demo runs the cloud service with "
            "--dev, which turns authentication off and so accepts a loopback address only: "
            "use 127.0.0.1 or localhost"
        )
    return None


def parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    """Parse the demo's flags.

    A ``--host`` the demo cannot use exits with code 2, like any other bad flag.
    """
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    # Where the cloud service listens, which robot to start, and the operator's commands.
    parser.add_argument(
        "--host",
        default=DEFAULT_HOST,
        help="loopback interface of the cloud service: an IPv4 address or a host name",
    )
    parser.add_argument("--port", type=int, default=0, help="cloud port, 0 picks a free one")
    parser.add_argument("--robot-id", default=DEFAULT_ROBOT_ID)
    parser.add_argument("--script", default=DEFAULT_SCRIPT, help="operator commands, ';' separated")
    # How much output to show, and how long to wait for the operator.
    parser.add_argument(
        "--all",
        action="store_true",
        help="print every status heartbeat (by default each of the six links shows its first)",
    )
    parser.add_argument(
        "--time-limit",
        type=float,
        default=DEFAULT_TIME_LIMIT,
        help="give up when the operator script has not finished after this many seconds",
    )
    # The kill test, which shows that the robot stops by itself when its operator dies.
    parser.add_argument(
        "--kill-operator",
        action="store_true",
        help="kill the operator without a goodbye once the robot drives forward, and show "
        f"that the robot stops by itself. Exit code 0 means it stopped within "
        f"{SELF_STOP_LIMIT:g} s",
    )
    args = parser.parse_args(argv)
    # Refuse a host that the data plane or dev mode cannot use.
    problem = host_problem(args.host)
    if problem is not None:
        parser.error(problem)  # exits with code 2, like any other bad argument
    return args


def stop_all(started: Sequence[ManagedProcess]) -> None:
    """Stop the processes, the last one started first. A failure to stop one is reported."""
    for process in reversed(started):
        try:
            process.stop()
        except Exception as exc:  # whatever goes wrong here must not spare the other processes
            sys.stderr.write(f"demo: could not stop {process.label}: {exc!r}\n")


class Launcher:
    """Starts the programs of the demo with the same settings, and keeps them for ``stop_all``."""

    def __init__(self, *, show_all: bool) -> None:
        """Remember ``show_all``, and blank ``AUTH_ENV`` and ``QUIET_ENV`` for every child."""
        self.started: list[ManagedProcess] = []
        self._show_all = show_all
        # An empty value counts as unset: no secret next to dev mode, and no quiet heartbeats.
        self._env = dict.fromkeys((*AUTH_ENV, QUIET_ENV), "")

    def start(
        self, label: str, module: str, arguments: Sequence[str], *, spawns_player: bool = False
    ) -> ManagedProcess:
        """Start ``python -m module`` in the demo's environment and keep it for ``stop_all``.

        Unless every heartbeat is shown, its output passes a ``HeartbeatFilter`` of its own.
        """
        process = ManagedProcess(
            label,
            module,
            arguments,
            env=self._env,
            spawns_player=spawns_player,
            show=None if self._show_all else HeartbeatFilter(),
        )
        self.started.append(process)
        return process


def list_robots(launcher: Launcher, operator: Sequence[str]) -> None:
    """Run ``python -m user list`` with the operator's settings and wait for it to end."""
    listing = launcher.start("user", "user", [*operator, "list"])
    try:
        code = listing.wait(START_TIMEOUT)
    except subprocess.TimeoutExpired:
        raise TimeoutError(f"python -m user list ran longer than {START_TIMEOUT:g} s") from None
    if code != 0:
        raise DemoFailed(f"python -m user list exited with code {code}")


def self_stop_reason(line: str) -> str:
    """The reason in a safety stop line that shows a driving robot stopping by itself.

    Raise ``DemoFailed`` for a robot that was not driving, or that stopped for another reason.
    """
    match = SAFETY_STOP_LINE.search(line)
    if match is None:
        raise DemoFailed(f"the robot logged a safety stop the demo cannot read: {line}")
    if match["moving"] != "True":
        raise DemoFailed("the robot was not driving when its operator died")
    reason = match["reason"]
    if reason not in SELF_STOP_REASONS:
        raise DemoFailed(f"the robot stopped for another reason: {reason}")
    return reason


def kill_operator(
    cloud: ManagedProcess, robot: ManagedProcess, user: ManagedProcess, time_limit: float
) -> int:
    """Kill the operator while the robot drives, and show that the robot stops by itself.

    The kill is ``Popen.kill``: the operator sends no stop and no goodbye. Return 0 once the
    robot has stopped within ``SELF_STOP_LIMIT`` seconds, for one of ``SELF_STOP_REASONS``,
    and the session has closed. Raise ``DemoFailed`` or ``TimeoutError`` when that does not
    happen.
    """
    # Wait until the motors drive forward. Later waits skip the output printed up to here.
    robot.wait_for_line(DRIVING_FORWARD, time_limit, watch=[user, cloud])
    robot_seen, cloud_seen = robot.line_count, cloud.line_count
    # Announce the kill, start the clock, and kill the operator at once, with no stop and no
    # goodbye.
    news = f"the robot drives forward: killing the operator, pid {user.pid}, with no goodbye"
    print_line("demo", news)
    killed = time.monotonic()
    user.kill()
    # The robot must stop its motors by itself within ``SELF_STOP_LIMIT`` seconds of the kill.
    try:
        robot.wait_for_line(MOTORS_STOPPED, SELF_STOP_LIMIT, since=robot_seen)
    except TimeoutError as exc:
        raise DemoFailed(
            f"the robot did not stop within {SELF_STOP_LIMIT:g} s after its operator died ({exc})"
        ) from None
    stopped = time.monotonic() - killed
    # The safety stop must show a driving robot and an expected reason. The session must close.
    reason = self_stop_reason(robot.wait_for_line(SAFETY_STOP, STOP_TIMEOUT, since=robot_seen))
    cloud.wait_for_line(SESSION_CLOSED, START_TIMEOUT, since=cloud_seen)
    # The Player of the session exits next. The wait only keeps that line before the verdict.
    with contextlib.suppress(TimeoutError):
        cloud.wait_for_line(PLAYER_EXITED, STOP_TIMEOUT, since=cloud_seen)
    # Print how long the robot took to stop, and why it stopped.
    verdict = f"the robot stopped by itself {stopped * 1000:.0f} ms after the kill ({reason})"
    print_line("demo", verdict)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Run the demo: start the cloud service and a robot, list the robots and run the operator's
    script. Return the operator's exit code, 0 for a passed kill test, 1 when the demo fails, or 130
    for Ctrl+C.
    """
    args = parse_arguments(argv)
    # Pick a free port when none was given. Every program uses this one cloud URL.
    port = args.port or free_port(args.host)
    url = f"ws://{args.host}:{port}"
    launcher = Launcher(show_all=args.all)
    try:
        # Start the cloud service, which spawns the Players, and wait until it listens.
        cloud = launcher.start(
            "cloud",
            "cloud_service",
            ["--dev", "--host", args.host, "--port", str(port)],
            spawns_player=True,
        )
        cloud.wait_for_line("cloud service listening")
        # Start the robot and wait until the cloud service registers it.
        robot = launcher.start("robot", "robot", ["--robot-id", args.robot_id, "--cloud-url", url])
        cloud.wait_for_line(f"robot {args.robot_id} registered", watch=[robot])
        # List the robots the way an operator would, then connect the operator with the script.
        operator = ["--cloud-url", url]  # every operator command runs with these settings
        list_robots(launcher, operator)
        user = launcher.start(
            "user", "user", [*operator, "connect", args.robot_id, "--script", args.script]
        )
        # Kill the operator while the robot drives, or wait for the script to end.
        if args.kill_operator:
            return kill_operator(cloud, robot, user, args.time_limit)
        return user.wait(args.time_limit)
    # A script past ``--time-limit`` or a failed step of the demo exits with 1. Ctrl+C exits with
    # 130.
    except subprocess.TimeoutExpired:
        sys.stderr.write(f"demo failed: the operator script ran longer than {args.time_limit} s\n")
        return 1
    except (TimeoutError, DemoFailed) as exc:
        sys.stderr.write(f"demo failed: {exc}\n")
        return 1
    except KeyboardInterrupt:
        return 130
    # Whatever happened, stop every program, the last one started first.
    finally:
        stop_all(launcher.started)


if __name__ == "__main__":
    sys.exit(main())
