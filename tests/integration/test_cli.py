"""Everything as real programs: the three entry points, the demo script and a cloud crash.

These tests start ``python -m cloud_service``, ``python -m robot`` and ``python -m user``
exactly as a person would, and read their output.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Iterator, Sequence

import pytest

import demo
from demo import ROOT, ManagedProcess, free_port

HOST = "127.0.0.1"
ROBOT_ID = "jetbot-01"
WAIT = 30.0
SECRET = "cli-test-secret-0123456789abcdefg"
QUIET = {"MESH_QUIET_HEARTBEATS": "1"}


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


def test_the_demo_script_shows_every_step_of_the_brief() -> None:
    result = run_demo("--script", "say hi player; sleep 1.2; forward; sleep 0.5; stop; quit")
    output = result.stdout
    assert result.returncode == 0, output + result.stderr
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

    class FakeProcess:
        def __init__(self, label: str, module: str, arguments: Sequence[str], **_: object) -> None:
            self.label = label

        def wait_for_line(self, fragment: str, timeout: float = 0.0, **_: object) -> str:
            return fragment

        def wait(self, timeout: float | None = None) -> int:
            return 0

        def stop(self) -> int:
            stops.append(self.label)
            if self.label in ("robot", "user"):
                raise ProcessLookupError(f"{self.label} exited before the signal")
            return 0

    monkeypatch.setattr(demo, "ManagedProcess", FakeProcess)
    assert demo.main(["--script", "quit"]) == 0
    assert stops == ["user", "robot", "cloud"]  # the last one started goes first, none is skipped
    error = capsys.readouterr().err
    assert "could not stop user" in error
    assert "could not stop robot" in error
    assert "cloud" not in error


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


def test_a_process_that_exits_before_its_line_is_reported_with_its_exit_code() -> None:
    process = ManagedProcess("broken", "module_that_does_not_exist_for_this_test", [], echo=False)
    try:
        with pytest.raises(TimeoutError, match=r"broken: .*exited with code 1"):
            process.wait_for_line("cloud service listening", 30.0)
    finally:
        process.kill()
