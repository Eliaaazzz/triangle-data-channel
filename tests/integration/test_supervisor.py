"""Player process lifecycle with real subprocesses: spawn, watch, lifeline, terminate."""

from __future__ import annotations

import asyncio
import contextlib
import os
import subprocess
import sys
import time

import pytest

from cloud_service.supervisor import (
    PROJECT_ROOT,
    PlayerProcessOptions,
    PlayerSpawnError,
    PlayerSpec,
    SubprocessPlayerHandle,
    SubprocessPlayerLauncher,
)
from common import event_loop
from tests.helpers import eventually

SPEC = PlayerSpec(session_id="session-1", robot_id="jetbot-01", token="one-time-token")
STOP_TIMEOUT = 1.0
WAIT = 15.0

EXIT_WITH_7 = "import sys; sys.exit(7)"
# Exits when stdin reaches end of file, like a healthy Player does.
WAIT_FOR_LIFELINE = "import os, sys; os.read(sys.stdin.fileno(), 1); sys.exit(0)"
IGNORE_LIFELINE = "import time; time.sleep(120)"
CHECK_ENVIRONMENT = """
import os, sys
e = os.environ
ok = (
    e.get("MESH_PLAYER_TOKEN") == "one-time-token"
    and e.get("MESH_PLAYER_SESSION") == "session-1"
    and e.get("MESH_CLOUD_URL") == "ws://127.0.0.1:1"
    and e.get("MESH_BIND_HOST") == "127.0.0.1"
    and e.get("MESH_PLAYER_WARNING_THRESHOLD") == "31.5"
    and "MESH_AUTH_SECRET" not in e
    and "MESH_TOKEN" not in e
    and "MESH_ADVERTISE_HOST" not in e
    and "MESH_DEV" not in e
    and "MESH_ALLOW_INSECURE" not in e
    and "MESH_SOMETHING_NEW" not in e
    and e.get("UNRELATED_SETTING") == "kept"
)
sys.exit(0 if ok else 9)
"""


async def launch(code: str) -> SubprocessPlayerHandle:
    options = PlayerProcessOptions(
        cloud_url="ws://127.0.0.1:1",
        bind_host="127.0.0.1",
        stop_timeout=STOP_TIMEOUT,
        command=(sys.executable, "-c", code),
    )
    handle = await SubprocessPlayerLauncher(options).launch(SPEC)
    assert isinstance(handle, SubprocessPlayerHandle)
    return handle


async def test_the_exit_code_of_a_player_is_reported() -> None:
    handle = await launch(EXIT_WITH_7)
    assert await asyncio.wait_for(handle.wait(), WAIT) == 7
    assert handle.description == f"pid {handle.pid}"
    await handle.stop()  # stopping a process that is gone is harmless


def test_a_player_starts_from_a_selector_loop() -> None:
    # asyncio starts subprocesses on Windows only from its Proactor loop. The tests run the
    # Cloud Service on a selector loop there (common/event_loop.py).
    async def exit_code() -> int:
        handle = await launch(EXIT_WITH_7)
        return await asyncio.wait_for(handle.wait(), WAIT)

    assert event_loop.run(exit_code()) == 7


async def test_a_command_that_cannot_start_raises_a_spawn_error() -> None:
    options = PlayerProcessOptions(
        cloud_url="ws://127.0.0.1:1",
        bind_host="127.0.0.1",
        command=("no-such-player-executable",),
    )
    with pytest.raises(PlayerSpawnError, match="no-such-player-executable"):
        await SubprocessPlayerLauncher(options).launch(SPEC)


async def test_closing_the_lifeline_stops_a_healthy_player() -> None:
    handle = await launch(WAIT_FOR_LIFELINE)
    await asyncio.sleep(0.3)  # let the interpreter start and block on stdin
    started = time.monotonic()
    await handle.stop()
    assert await handle.wait() == 0  # it left by itself, nobody had to terminate it
    assert time.monotonic() - started < STOP_TIMEOUT


async def test_a_player_that_ignores_the_lifeline_is_terminated() -> None:
    handle = await launch(IGNORE_LIFELINE)
    started = time.monotonic()
    await handle.stop()
    assert await asyncio.wait_for(handle.wait(), WAIT) != 0
    assert time.monotonic() - started >= STOP_TIMEOUT


async def test_concurrent_and_repeated_stops_share_one_shutdown() -> None:
    handle = await launch(WAIT_FOR_LIFELINE)
    await asyncio.gather(handle.stop(), handle.stop(), handle.stop())
    await handle.stop()
    assert await handle.wait() == 0


async def test_a_cancelled_stop_still_stops_the_player() -> None:
    handle = await launch(WAIT_FOR_LIFELINE)
    await asyncio.sleep(0.3)
    stopping = asyncio.create_task(handle.stop())
    await asyncio.sleep(0)
    stopping.cancel()
    await asyncio.gather(stopping, return_exceptions=True)
    assert await asyncio.wait_for(handle.wait(), WAIT) == 0


async def test_a_stop_that_is_itself_cancelled_still_kills_the_player() -> None:
    # asyncio cancels every task when the interpreter is interrupted, the task that runs the
    # stop included. A Player that ignores the closed lifeline must not outlive that.
    handle = await launch(IGNORE_LIFELINE)
    try:
        stopping = asyncio.create_task(handle.stop())
        await eventually(
            lambda: any(task.get_name() == "player-stop" for task in asyncio.all_tasks()),
            what="stop running",
        )
        [teardown] = [task for task in asyncio.all_tasks() if task.get_name() == "player-stop"]
        teardown.cancel()
        await asyncio.gather(teardown, stopping, return_exceptions=True)
        assert await asyncio.wait_for(handle.wait(), 5.0) != 0
    finally:
        with contextlib.suppress(ProcessLookupError):
            handle._process.kill()  # leave no process behind, whatever the test found
        await asyncio.wait_for(handle.wait(), WAIT)


async def test_the_player_gets_its_own_secrets_and_none_of_the_servers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MESH_AUTH_SECRET", "the-server-secret")
    monkeypatch.setenv("MESH_TOKEN", "an-operator-token")
    monkeypatch.setenv("MESH_ADVERTISE_HOST", "stale.example")
    # Everything with the project's prefix stays with the server, except the settings that
    # are meant for the Player. A variable that a later version adds is covered already.
    monkeypatch.setenv("MESH_DEV", "1")
    monkeypatch.setenv("MESH_ALLOW_INSECURE", "1")
    monkeypatch.setenv("MESH_SOMETHING_NEW", "secret-of-a-later-version")
    monkeypatch.setenv("MESH_PLAYER_WARNING_THRESHOLD", "31.5")
    monkeypatch.setenv("UNRELATED_SETTING", "kept")
    handle = await launch(CHECK_ENVIRONMENT)
    assert await asyncio.wait_for(handle.wait(), WAIT) == 0


async def test_the_insecure_override_reaches_the_player_only_when_the_server_has_it() -> None:
    code = "import os, sys; sys.exit(0 if os.environ.get('MESH_ALLOW_INSECURE') == '1' else 9)"
    options = PlayerProcessOptions(
        cloud_url="ws://10.0.0.5:8765",
        bind_host="127.0.0.1",
        stop_timeout=STOP_TIMEOUT,
        allow_insecure=True,
        command=(sys.executable, "-c", code),
    )
    handle = await SubprocessPlayerLauncher(options).launch(SPEC)
    assert await asyncio.wait_for(handle.wait(), WAIT) == 0


async def test_the_advertise_host_of_the_server_reaches_the_player(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The value the server was configured with, not the server's own variable.
    monkeypatch.setenv("MESH_ADVERTISE_HOST", "stale.example")
    code = (
        "import os, sys; "
        "sys.exit(0 if os.environ.get('MESH_ADVERTISE_HOST') == 'cloud.example' else 9)"
    )
    options = PlayerProcessOptions(
        cloud_url="ws://127.0.0.1:1",
        bind_host="0.0.0.0",
        advertise_host="cloud.example",
        stop_timeout=STOP_TIMEOUT,
        command=(sys.executable, "-c", code),
    )
    handle = await SubprocessPlayerLauncher(options).launch(SPEC)
    assert await asyncio.wait_for(handle.wait(), WAIT) == 0


def test_the_one_time_token_never_shows_up_in_a_repr() -> None:
    assert SPEC.token not in repr(SPEC)


def run_player_by_hand(**settings: str) -> subprocess.CompletedProcess[str]:
    """Start the real Player program with ``settings`` as its only ``MESH_`` variables."""
    inherited = {k: v for k, v in os.environ.items() if not k.upper().startswith("MESH_")}
    return subprocess.run(
        [sys.executable, "-m", "cloud_service.player"],
        cwd=PROJECT_ROOT,
        env={**inherited, **settings},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


SESSION = {"MESH_PLAYER_SESSION": "session-1", "MESH_PLAYER_TOKEN": "one-time-token"}


@pytest.mark.parametrize(
    ("settings", "explanation"),
    [
        ({}, "a Player is started by the Cloud Service"),
        ({**SESSION, "MESH_CLOUD_URL": "ws://cloud.example:8765"}, "without TLS"),
        (
            {**SESSION, "MESH_CLOUD_URL": "wss://127.0.0.1:1", "MESH_TLS_CA": "no-such-ca.pem"},
            "cannot load the CA bundle",
        ),
        ({**SESSION, "MESH_PLAYER_WARNING_THRESHOLD": "warm"}, "must be a number"),
    ],
    ids=["nothing set", "clear text to another machine", "unreadable CA", "bad threshold"],
)
def test_a_player_with_a_broken_configuration_says_why_and_exits(
    settings: dict[str, str], explanation: str
) -> None:
    done = run_player_by_hand(**settings)
    output = done.stdout + done.stderr
    assert done.returncode == 2, output
    assert explanation in output
    assert "Traceback" not in output
    assert "one-time-token" not in output
