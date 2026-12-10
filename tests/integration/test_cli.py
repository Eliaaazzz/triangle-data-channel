"""Everything as real programs: the three entry points, the demo script and a cloud crash.

These tests start ``python -m cloud_service``, ``python -m robot`` and ``python -m user``
exactly as a person would, and read their output.
"""

from __future__ import annotations

import io
import itertools
import json
import os
import re
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterator, Sequence

import pytest

import demo
from demo import ROOT, ManagedProcess, free_port

HOST = "127.0.0.1"
ROBOT_ID = "jetbot-01"
WAIT = 30.0
SECRET = "cli-test-secret-0123456789abcdefg"
QUIET = {"MESH_QUIET_HEARTBEATS": "1"}
ROLES = ("robot", "user", "player")
# The six directed links of the triangle, as (receiver, sender).
LINKS = frozenset(itertools.permutations(ROLES, 2))
# How an entity logs a status message it received.
RECEIVED_STATUS = re.compile(
    r"\[(?P<receiver>robot|user|player):[^\]]*\] RECV robot/[^/]+/status "
    r"from=(?P<sender>\w+) seq=\d+ (?P<body>\{.*\})$"
)


class Stage:
    """Starts programs and stops whatever is still running when the test ends."""

    def __init__(self) -> None:
        self.port = free_port(HOST)
        self.url = f"ws://{HOST}:{self.port}"
        self._started: list[ManagedProcess] = []

    def start(
        self, label: str, module: str, *arguments: str, env: dict[str, str] | None = None
    ) -> ManagedProcess:
        process = ManagedProcess(label, module, arguments, env={**QUIET, **(env or {})}, echo=False)
        self._started.append(process)
        return process

    def cloud(self, *extra: str, env: dict[str, str] | None = None) -> ManagedProcess:
        flags = extra or ("--dev",)
        cloud = self.start(
            "cloud", "cloud_service", "--host", HOST, "--port", str(self.port), *flags, env=env
        )
        cloud.wait_for_line("cloud service listening", WAIT)
        return cloud

    def robot(self, cloud: ManagedProcess, env: dict[str, str] | None = None) -> ManagedProcess:
        robot = self.start(
            "robot", "robot", "--robot-id", ROBOT_ID, "--cloud-url", self.url, env=env
        )
        cloud.wait_for_line(f"robot {ROBOT_ID} registered", WAIT)
        return robot

    def user(self, *arguments: str, env: dict[str, str] | None = None) -> ManagedProcess:
        return self.start("user", "user", "--cloud-url", self.url, *arguments, env=env)

    def close(self) -> None:
        for process in reversed(self._started):
            process.kill()


@pytest.fixture
def stage() -> Iterator[Stage]:
    stage = Stage()
    try:
        yield stage
    finally:
        stage.close()


def text(process: ManagedProcess) -> str:
    return "\n".join(process.lines)


def run_demo(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "demo.py", *arguments],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )


class NoProgram:
    """Stands in for ``demo.ManagedProcess`` where the demo must start no program at all."""

    def __init__(self, label: str, *_: object, **__: object) -> None:
        raise AssertionError(f"the demo started the {label} program")


class FakeProgram:
    """Stands in for ``demo.ManagedProcess`` in tests of the demo's own steps. Nothing runs.

    Every line a step waits for is there at once, and every program ends with code 0.
    """

    def __init__(self, label: str, module: str, arguments: Sequence[str], **_: object) -> None:
        self.label = label
        self.pid = 4242
        self.line_count = 0

    def wait_for_line(self, fragment: str, timeout: float = 0.0, **_: object) -> str:
        return fragment

    def wait(self, timeout: float | None = None) -> int:
        return 0

    def stop(self) -> int:
        return 0

    def kill(self) -> None:
        pass


def heartbeats_shown(output: str) -> dict[tuple[str, str], int]:
    """How many heartbeats each receiver shows per sender. A note, an event, a goodbye is news."""
    shown: Counter[tuple[str, str]] = Counter()
    for line in output.splitlines():
        match = RECEIVED_STATUS.search(line)
        if match is None:
            continue
        body = json.loads(match["body"])
        if not {"event", "note"} & body.keys() and body.get("state") != "offline":
            shown[(match["receiver"], match["sender"])] += 1
    return dict(shown)


def has_line(lines: Sequence[str], *fragments: str) -> bool:
    """True if a line contains every fragment."""
    return any(all(fragment in line for fragment in fragments) for line in lines)


def first_line(lines: Sequence[str], *fragments: str) -> int:
    """The index of the first line that contains every fragment."""
    for index, line in enumerate(lines):
        if all(fragment in line for fragment in fragments):
            return index
    raise AssertionError(f"no line contains all of {fragments}")


def received(receiver: str, sender: str, body: str, topic: str = "status") -> str:
    """A line as an entity logs a message it received."""
    message = f"RECV robot/{ROBOT_ID}/{topic} from={sender} seq=7 {body}"
    return f"12:00:00.000 INFO    [{receiver}] {message}"


@pytest.fixture(scope="module")
def demo_run() -> subprocess.CompletedProcess[str]:
    """One run of the demo with a short operator script, for the tests that read its output."""
    return run_demo("--script", "say hi player; sleep 1.2; forward; sleep 0.5; stop; quit")


def test_the_demo_script_shows_every_step_of_the_brief(
    demo_run: subprocess.CompletedProcess[str],
) -> None:
    output = demo_run.stdout
    assert demo_run.returncode == 0, output + demo_run.stderr
    # Robot -> Player and User: the sensor sample of the brief.
    assert "player | " in output
    assert f'RECV robot/{ROBOT_ID}/sensor from=robot seq=1 {{"state": 25.5}}' in output
    # Player -> User: the processed sample of the brief.
    assert f"RECV robot/{ROBOT_ID}/processed from=player seq=1" in output
    assert '{"state": 25.5, "status": "normal"}' in output
    # User -> Player: data published by the user reaches the Player.
    player_lines = [line for line in output.splitlines() if line.startswith("player |")]
    assert any('"note": "hi player"' in line for line in player_lines)
    # User -> Robot: commands, executed through the JetBot style API.
    assert f'RECV robot/{ROBOT_ID}/command from=user seq=1 {{"command": "forward"' in output
    assert "forward(speed=0.50) -> motors left=+0.50 right=+0.50" in output
    assert '{"command": "stop"}' in output
    assert "stop() -> motors left=+0.00 right=+0.00" in output
    assert "Stopped (confirmed idle)." in output
    assert "exited with code 0" in output  # the Player left in order


def test_the_demo_lists_the_connected_robots_before_the_operator_connects(
    demo_run: subprocess.CompletedProcess[str],
) -> None:
    assert demo_run.returncode == 0, demo_run.stdout + demo_run.stderr
    lines = demo_run.stdout.splitlines()
    listing = first_line(lines, f"  user | {ROBOT_ID}  online  idle  operator=-")
    assert listing < first_line(lines, " cloud | ", "setup started")


def test_each_entity_shows_the_first_status_from_each_peer_and_no_later_heartbeat(
    demo_run: subprocess.CompletedProcess[str],
) -> None:
    assert demo_run.returncode == 0, demo_run.stdout + demo_run.stderr
    # Six lines: the robot among them shows what it receives from the Player.
    assert heartbeats_shown(demo_run.stdout) == dict.fromkeys(LINKS, 1)


def test_all_shows_every_status_heartbeat() -> None:
    # A status repeats every 0.1 s until the mesh is ready, then every second. The session
    # outlasts one second, so every link carries several heartbeats either way.
    result = run_demo("--all", "--script", "sleep 1.5; quit")
    assert result.returncode == 0, result.stdout + result.stderr
    shown = heartbeats_shown(result.stdout)
    assert set(shown) == LINKS
    assert all(count > 1 for count in shown.values()), shown


def test_the_demo_hides_a_heartbeat_once_its_link_has_shown_a_status() -> None:
    show = demo.HeartbeatFilter()
    beat = '{"entity": "player", "state": "online", "hears": ["robot"]}'
    assert show(received("robot:jetbot-01", "player", beat))
    assert not show(received("robot:jetbot-01", "player", beat))
    # Each link counts on its own: another sender, another receiver, the Player of a new session.
    assert show(received("robot:jetbot-01", "user", beat))
    assert show(received("user:operator", "player", beat))
    assert show(received("player:0123456789abcdef", "robot", beat))
    assert show(received("player:fedcba9876543210", "robot", beat))
    # News is always shown: a note, an event, a goodbye, and a body that is no JSON object.
    for body in (
        '{"entity": "user", "state": "online", "note": "hello"}',
        '{"entity": "robot", "state": "moving", "event": "command_executed"}',
        '{"entity": "player", "state": "offline"}',
        "[1, 2]",
        "{broken",
    ):
        assert show(received("robot:jetbot-01", "player", body)), body
    # So is every line that is no received status.
    assert show(received("user:operator", "robot", '{"state": 25.5}', topic="sensor"))
    assert show(received("user:operator", "robot", '{"state": 25.5}', topic="sensor"))
    assert show("Stopped (confirmed idle).")


def test_list_connect_errors_and_exit_codes(stage: Stage) -> None:
    unreachable = stage.user("list")
    assert unreachable.wait(WAIT) == 3  # no cloud service yet

    cloud = stage.cloud()
    empty = stage.user("list")
    assert empty.wait(WAIT) == 0

    stage.robot(cloud)
    listing = stage.user("list")
    assert listing.wait(WAIT) == 0
    assert ROBOT_ID in text(listing)
    assert "online" in text(listing)

    missing = stage.user("connect", "no-such-robot", "--script", "quit")
    assert missing.wait(WAIT) == 1
    assert "ROBOT_NOT_FOUND" in text(missing)

    session = stage.user("connect", ROBOT_ID, "--script", "forward 0.8; sleep 0.3; stop; quit")
    assert session.wait(WAIT) == 0
    assert "Stopped (confirmed idle)." in text(session)


def test_tokens_gate_the_command_line_programs(stage: Stage) -> None:
    secret = {"MESH_AUTH_SECRET": SECRET}

    def token(role: str, identity: str) -> str:
        result = subprocess.run(
            [sys.executable, "-m", "cloud_service.tokens", role, identity],
            cwd=ROOT,
            env={**os.environ, **secret},
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        return result.stdout.strip()

    refused = stage.start("cloud", "cloud_service", "--host", HOST, "--port", str(stage.port))
    assert refused.wait(WAIT) == 2  # no secret and no --dev: the server refuses to start
    assert "MESH_AUTH_SECRET" in text(refused)

    cloud = stage.cloud("--log-level", "INFO", env=secret)
    stage.robot(cloud, env={"MESH_TOKEN": token("robot", ROBOT_ID)})

    anonymous = stage.user("list")
    assert anonymous.wait(WAIT) == 1
    assert "UNAUTHORIZED" in text(anonymous)

    operator = {"MESH_TOKEN": token("user", "operator")}
    listing = stage.user("list", env=operator)
    assert listing.wait(WAIT) == 0
    assert ROBOT_ID in text(listing)

    session = stage.user("connect", ROBOT_ID, "--script", "forward; stop; quit", env=operator)
    assert session.wait(WAIT) == 0
    # No program ever prints a secret or a token.
    for process in (cloud, listing, session):
        assert SECRET not in text(process)
        assert operator["MESH_TOKEN"] not in text(process)


def test_a_cloud_crash_takes_its_player_down_and_the_robot_recovers(stage: Stage) -> None:
    cloud = stage.cloud()
    robot = stage.robot(cloud)
    user = stage.user("connect", ROBOT_ID, "--script", "forward; sleep 60; quit")
    robot.wait_for_line("forward(speed=0.50)", WAIT)

    cloud.kill()  # no goodbye of any kind

    # The Player notices through its lifeline and exits. The output stream it shares with
    # the cloud service only closes once both processes are gone.
    assert cloud.wait_for_output_end(WAIT), "the Player outlived the cloud service"
    assert "lifeline closed" in text(cloud)
    # The robot stops its motors at once and starts reconnecting.
    robot.wait_for_line("safety stop reason=control_lost", WAIT)
    robot.wait_for_line("stop() -> motors left=+0.00 right=+0.00", WAIT)
    assert robot.returncode is None
    # The operator is told and gets a distinct exit code.
    assert user.wait(WAIT) == 3

    again = stage.cloud()
    again.wait_for_line(f"robot {ROBOT_ID} registered", WAIT)  # the same robot process is back
    retry = stage.user("connect", ROBOT_ID, "--script", "forward; stop; quit")
    assert retry.wait(WAIT) == 0


def test_the_demo_asks_every_process_to_stop_even_when_one_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stops: list[str] = []

    class FakeProcess(FakeProgram):
        def stop(self) -> int:
            stops.append(self.label)
            if self.label in ("robot", "user"):
                raise ProcessLookupError(f"{self.label} exited before the signal")
            return 0

    monkeypatch.setattr(demo, "ManagedProcess", FakeProcess)
    assert demo.main(["--script", "quit"]) == 0
    # The last one started goes first, and none is skipped: the operator, the robot listing,
    # the robot and the cloud service.
    assert stops == ["user", "user", "robot", "cloud"]
    error = capsys.readouterr().err
    assert "could not stop user" in error
    assert "could not stop robot" in error
    assert "cloud" not in error


@pytest.mark.parametrize(
    ("listing", "error"),
    [
        (3, "python -m user list exited with code 3"),
        (None, "python -m user list ran longer than"),
    ],
)
def test_the_operator_does_not_connect_when_the_robot_listing_fails(
    listing: int | None,
    error: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    connects: list[str] = []

    class Listing(FakeProgram):
        """The listing ends with code ``listing``, or runs on when that is None."""

        def __init__(self, label: str, module: str, arguments: Sequence[str], **_: object) -> None:
            super().__init__(label, module, arguments)
            self.lists = "list" in arguments
            if "connect" in arguments:
                connects.append(label)

        def wait(self, timeout: float | None = None) -> int:
            if not self.lists:
                return 0
            if listing is None:
                raise subprocess.TimeoutExpired("python -m user list", timeout or 0.0)
            return listing

    monkeypatch.setattr(demo, "ManagedProcess", Listing)
    assert demo.main(["--script", "quit"]) == 1
    assert error in capsys.readouterr().err
    assert connects == []


def test_killing_the_operator_while_the_robot_drives_makes_the_robot_stop_by_itself() -> None:
    result = run_demo("--kill-operator")
    assert result.returncode == 0, result.stdout + result.stderr
    lines = result.stdout.splitlines()
    killed = first_line(lines, "  demo | ", "killing the operator")
    assert first_line(lines, " robot | ", "forward(speed=0.50)") < killed
    after = lines[killed + 1 :]
    # The robot stops its motors through the JetBot style API and says why.
    assert has_line(after, " robot | ", "stop() -> motors left=+0.00 right=+0.00")
    assert has_line(after, " robot | ", "safety stop reason=", "was_moving=True")
    # The cloud service closes the session because the operator's connection dropped.
    assert has_line(after, " cloud | ", ": closed (user_disconnected")
    assert has_line(after, "  demo | ", "the robot stopped by itself")
    # The operator died before its script could disconnect in order.
    assert not has_line(lines, "  user | ", "Disconnecting.")


def test_the_kill_scenario_fails_when_the_robot_does_not_stop_by_itself(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    kills: list[str] = []

    class RobotThatDrivesOn(FakeProgram):
        def wait_for_line(self, fragment: str, timeout: float = 0.0, **_: object) -> str:
            if self.label == "robot" and "stop" in fragment:
                raise TimeoutError(f"robot: no output containing {fragment!r} (timeout)")
            return fragment

        def kill(self) -> None:
            kills.append(self.label)

    monkeypatch.setattr(demo, "ManagedProcess", RobotThatDrivesOn)
    assert demo.main(["--kill-operator"]) == 1
    assert kills == ["user"]
    error = capsys.readouterr().err
    assert f"the robot did not stop within {demo.SELF_STOP_LIMIT:g} s" in error
    assert "robot: no output containing" in error  # and why the wait ended


def robot_with_safety_stop(reason: str, *, was_moving: bool) -> type[FakeProgram]:
    """A fake program whose robot logs one safety stop line, as ``robot.safety`` logs it."""
    stop = f"safety stop reason={reason} epoch=1 was_moving={was_moving}"

    class RobotWithSafetyStop(FakeProgram):
        def wait_for_line(self, fragment: str, timeout: float = 0.0, **_: object) -> str:
            if self.label == "robot" and "safety stop" in fragment:
                return f"12:00:00.000 WARNING [robot.safety] {stop}"
            return fragment

    return RobotWithSafetyStop


@pytest.mark.parametrize(
    ("reason", "was_moving", "error"),
    [
        ("session_closed", False, "the robot was not driving when its operator died"),
        ("shutdown", True, "the robot stopped for another reason: shutdown"),
        ("control_lost", True, "the robot stopped for another reason: control_lost"),
    ],
)
def test_the_kill_scenario_fails_when_the_robot_was_not_driving_or_stopped_for_another_reason(
    reason: str,
    was_moving: bool,
    error: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = robot_with_safety_stop(reason, was_moving=was_moving)
    monkeypatch.setattr(demo, "ManagedProcess", fake)
    assert demo.main(["--kill-operator"]) == 1
    assert error in capsys.readouterr().err


@pytest.mark.parametrize("reason", ["session_closed", "user_lost", "lease_expired"])
def test_the_kill_scenario_names_the_reason_the_robot_stopped_by_itself(
    reason: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(demo, "ManagedProcess", robot_with_safety_stop(reason, was_moving=True))
    assert demo.main(["--kill-operator"]) == 0
    assert f"after the kill ({reason})" in capsys.readouterr().out


def test_the_demo_does_not_wait_for_a_cloud_line_when_the_robot_exits(
    capsys: pytest.CaptureFixture[str],
) -> None:
    begun = time.monotonic()
    code = demo.main(["--robot-id", "bad/id", "--script", "quit"])
    elapsed = time.monotonic() - begun
    assert code == 1
    # Two interpreters start in that time, which takes seconds on a slow machine. The bound
    # only has to tell this exit from one that waited for the line until the timeout.
    assert elapsed < demo.START_TIMEOUT, f"waited {elapsed:.1f} s for a line that cannot come"
    error = capsys.readouterr().err
    assert "demo failed" in error
    assert "robot exited with code 2" in error


def test_only_the_cloud_service_relays_lines_under_the_player_label(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The robot quotes the id it refuses. Only a Player line may carry the Player label.
    assert demo.main(["--robot-id", "[player:x]", "--script", "quit"]) == 1
    lines = capsys.readouterr().out.splitlines()
    refusal = [line for line in lines if "invalid robot id '[player:x]'" in line]
    assert refusal, lines
    assert all(line.startswith(" robot | ") for line in refusal)
    assert not any(line.startswith("player | ") for line in lines)


@pytest.mark.parametrize(
    "arguments",
    [["--host", "::1"], ["--host", "::1", "--port", "8765"], ["--host", "[::1]"]],
)
def test_the_demo_refuses_an_ipv6_host_before_it_starts_a_program(
    arguments: list[str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(demo, "ManagedProcess", NoProgram)
    with pytest.raises(SystemExit) as refused:
        demo.main(arguments)
    assert refused.value.code == 2
    error = capsys.readouterr().err
    assert repr(arguments[1]) in error
    assert "IPv4" in error


@pytest.mark.parametrize("host", ["0.0.0.0", "192.0.2.10", "robots.example"])
def test_the_demo_refuses_a_host_beyond_loopback_because_dev_mode_has_no_authentication(
    host: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(demo, "ManagedProcess", NoProgram)
    with pytest.raises(SystemExit) as refused:
        demo.main(["--host", host])
    assert refused.value.code == 2
    error = capsys.readouterr().err
    assert repr(host) in error
    assert "loopback" in error


def test_the_demo_runs_on_a_loopback_host_name() -> None:
    result = run_demo("--host", "localhost", "--script", "quit")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "cloud service listening on ws://localhost:" in result.stdout


def test_a_wait_for_a_line_can_skip_the_lines_read_before() -> None:
    process = ManagedProcess("robot", "robot", ["--robot-id", "bad/id"], echo=False)
    try:
        process.wait_for_line("invalid robot id", WAIT)
        with pytest.raises(TimeoutError, match=r"robot: .*exited with code 2"):
            process.wait_for_line("invalid robot id", WAIT, since=process.line_count)
    finally:
        process.kill()


def test_the_relay_keeps_reading_when_the_terminal_breaks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BrokenTerminal(io.StringIO):
        def write(self, text: str) -> int:
            raise BrokenPipeError(32, "the reader of the demo's output has gone")

    # A relay that stopped reading would leave the program on a full pipe and every wait hanging.
    monkeypatch.setattr(sys, "stdout", BrokenTerminal())
    process = ManagedProcess("robot", "robot", ["--robot-id", "bad/id"])
    try:
        assert "invalid robot id" in process.wait_for_line("invalid robot id", WAIT)
        assert process.wait_for_output_end(WAIT)
    finally:
        process.kill()


def test_a_character_the_terminal_cannot_encode_prints_as_a_question_mark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    terminal = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", newline="\n")
    monkeypatch.setattr(sys, "stdout", terminal)
    demo.print_line("user", "Said: turn → left")
    assert terminal.buffer.getvalue() == b"  user | Said: turn ? left\n"


def test_a_process_that_exits_before_its_line_is_reported_with_its_exit_code() -> None:
    process = ManagedProcess("broken", "module_that_does_not_exist_for_this_test", [], echo=False)
    try:
        with pytest.raises(TimeoutError, match=r"broken: .*exited with code 1"):
            process.wait_for_line("cloud service listening", 30.0)
    finally:
        process.kill()
