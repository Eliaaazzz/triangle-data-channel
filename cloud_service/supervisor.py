"""Player process lifecycle: spawn, watch, stop. Nothing else.

``PlayerLauncher`` is the seam between session logic and process management. The session
manager only knows this interface, so tests swap in an in process launcher and a real
deployment could swap in "start a container".

Reference: docs/DESIGN.md sections 3.2, 9 and 12.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import subprocess
import sys
import threading
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from cloud_service.player import PLAYER_SESSION_ENV, PLAYER_SETTINGS_ENV
from common.auth import PLAYER_TOKEN_ENV
from common.config import ENV_PREFIX
from common.errors import MeshError
from common.tasks import Teardown, wait_for

PLAYER_MODULE = "cloud_service.player"
# The Player imports this project, so it starts in the directory that holds the packages.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
# After the lifeline closes and terminate() was sent, how long to wait before kill().
TERMINATE_GRACE = 1.0

_logger = logging.getLogger("cloud.supervisor")


class PlayerSpawnError(MeshError):
    """The Player process could not be started."""


@dataclass(frozen=True)
class PlayerSpec:
    """What a new Player needs to know. The token is valid once, for this session only."""

    session_id: str
    robot_id: str
    token: str = field(repr=False)


class PlayerHandle(ABC):
    """A running (or finished) Player."""

    @property
    @abstractmethod
    def description(self) -> str:
        """Short text for logs, for example ``pid 4242``."""

    @abstractmethod
    async def wait(self) -> int:
        """Return the exit code once the Player has exited."""

    @abstractmethod
    async def stop(self) -> None:
        """Stop the Player and release everything it holds. Idempotent, never raises."""


class PlayerLauncher(ABC):
    """The interface that starts Players. The session manager starts every Player through it."""

    @abstractmethod
    async def launch(self, spec: PlayerSpec) -> PlayerHandle:
        """Start a Player for ``spec``. Raise ``PlayerSpawnError`` if it cannot start."""


@dataclass(frozen=True)
class PlayerProcessOptions:
    """Settings of the Player subprocesses."""

    cloud_url: str
    bind_host: str
    advertise_host: str | None = None
    tls_ca: str | None = None
    log_level: str = "INFO"
    stop_timeout: float = 3.0
    # The operator accepted a dial back URL that carries the Player token without TLS.
    allow_insecure: bool = False
    # Replaces ``python -m cloud_service.player``. Tests use it to simulate broken Players.
    command: Sequence[str] | None = None


class SubprocessPlayerLauncher(PlayerLauncher):
    """Runs each Player as ``python -m cloud_service.player`` in its own process."""

    def __init__(self, options: PlayerProcessOptions) -> None:
        """Use ``options`` for every Player this launcher starts."""
        self._options = options

    async def launch(self, spec: PlayerSpec) -> PlayerHandle:
        """Start the Player process for ``spec`` and return its handle once the process exists.

        Raise ``PlayerSpawnError`` when it cannot start.
        """
        process = self._start(spec)
        _logger.info(
            "session %s: started player pid %d for robot %s",
            spec.session_id,
            process.pid,
            spec.robot_id,
        )
        return SubprocessPlayerHandle(process, spec.session_id, self._options.stop_timeout)

    def _start(self, spec: PlayerSpec) -> subprocess.Popen[bytes]:
        """Start the Player process with stdin as its lifeline pipe.

        Raise ``PlayerSpawnError`` when ``Popen`` fails.
        """
        # Plain subprocess and a thread that waits: asyncio starts processes on Windows only
        # from its Proactor loop, and the tests run this service on a selector loop
        # (common/event_loop.py). Popen returns once the process exists, as it does inside
        # asyncio's own subprocess support.
        command = list(self._options.command or (sys.executable, "-m", PLAYER_MODULE))
        try:
            return subprocess.Popen(
                command,
                # The lifeline: a pipe that carries no data. The Player exits when it closes,
                # which also happens if this process dies (docs/DESIGN.md section 9).
                stdin=subprocess.PIPE,
                # stdout and stderr are inherited: the Player logs to this terminal, and no
                # pipe exists that could fill up and block it.
                env=self._environment(spec),
                cwd=str(PROJECT_ROOT),
            )
        # ``Popen`` raises ``OSError`` when the operating system refuses, and ``ValueError`` for a
        # bad argument. Either fails the spawn.
        except (OSError, ValueError) as exc:
            raise PlayerSpawnError(f"cannot start {command[0]!r}: {exc}") from exc

    def _environment(self, spec: PlayerSpec) -> dict[str, str]:
        """Build the environment of a new Player.

        Of this process's ``MESH_*`` variables only the Player settings pass, and the Player's own
        settings and token are added.
        """
        options = self._options
        # The Player gets its own one time token and the settings meant for it. Every other
        # MESH_* variable stays here: the server secret, a user token, and whatever a later
        # version adds. Variables of other programs pass through. Keeping those away from
        # a Player needs a separate account or container (docs/DESIGN.md section 10).
        env = {
            name: value
            for name, value in os.environ.items()
            if not name.upper().startswith(ENV_PREFIX) or name.upper() in PLAYER_SETTINGS_ENV
        }
        # Then what this Player needs: its token, its session, where to dial back and bind, and its
        # log level.
        env[PLAYER_TOKEN_ENV] = spec.token
        env[PLAYER_SESSION_ENV] = spec.session_id
        env[f"{ENV_PREFIX}CLOUD_URL"] = options.cloud_url
        env[f"{ENV_PREFIX}BIND_HOST"] = options.bind_host
        env[f"{ENV_PREFIX}LOG_LEVEL"] = options.log_level
        # Optional settings go in only when set, so the Player keeps its defaults otherwise.
        if options.advertise_host:
            env[f"{ENV_PREFIX}ADVERTISE_HOST"] = options.advertise_host
        if options.tls_ca:
            env[f"{ENV_PREFIX}TLS_CA"] = options.tls_ca
        if options.allow_insecure:
            env[f"{ENV_PREFIX}ALLOW_INSECURE"] = "1"
        return env


def _exit_code_of(process: subprocess.Popen[bytes]) -> asyncio.Future[int]:
    """A future of the exit code of ``process``, set by a thread that waits for it.

    The thread sets the future once, and nobody cancels it: callers await it through
    ``asyncio.shield``.
    """
    loop = asyncio.get_running_loop()
    exit_code: asyncio.Future[int] = loop.create_future()

    def wait() -> None:
        """Block until the process exits, then set the exit code on the loop.

        Runs on its own thread. A loop that has closed gets nothing.
        """
        code = process.wait()
        with contextlib.suppress(RuntimeError):  # the loop is closed: nobody waits any more
            loop.call_soon_threadsafe(exit_code.set_result, code)

    threading.Thread(target=wait, name=f"player-{process.pid}-wait", daemon=True).start()
    return exit_code


class SubprocessPlayerHandle(PlayerHandle):
    """A Player running as a subprocess.

    Stopping it closes its lifeline, terminates it if it lingers, and kills it as a last resort.
    """

    def __init__(
        self, process: subprocess.Popen[bytes], session_id: str, stop_timeout: float
    ) -> None:
        """Track ``process`` and start the thread that waits for its exit."""
        self._process = process
        self._session_id = session_id
        self._stop_timeout = stop_timeout
        self._exit_code = _exit_code_of(process)
        # A caller that is cancelled must not leave a Player half stopped.
        self._stopping = Teardown(self._stop, name="player-stop")

    @property
    def description(self) -> str:
        """The process id as ``pid 4242``, for logs."""
        return f"pid {self._process.pid}"

    @property
    def pid(self) -> int:
        """The operating system's id of the Player process."""
        return self._process.pid

    async def wait(self) -> int:
        """Return the exit code once the Player process has exited."""
        # A waiter that is cancelled leaves the exit code to the other waiters.
        return await asyncio.shield(self._exit_code)

    async def stop(self) -> None:
        """Stop the process once, through the shared ``Teardown``.

        The first call starts the stop, and every call waits for it.
        """
        await self._stopping()

    async def _stop(self) -> None:
        """Close the lifeline, terminate the process if it lingers, and kill it as a last resort.

        The Player gets ``stop_timeout`` after the lifeline closes and ``TERMINATE_GRACE`` after the
        terminate. One still alive at the end is killed, also when this task is cancelled.
        """
        process = self._process
        try:
            # Ask first: close the lifeline and give the Player ``stop_timeout`` to leave.
            self._close_lifeline()
            if await self._exited_within(self._stop_timeout):
                _logger.info(
                    "session %s: player %s exited with code %s",
                    self._session_id,
                    self.description,
                    process.returncode,
                )
                return
            # It did not leave: terminate it, and give it ``TERMINATE_GRACE`` more.
            _logger.warning(
                "session %s: player %s ignored the lifeline, terminating it",
                self._session_id,
                self.description,
            )
            with contextlib.suppress(ProcessLookupError):
                process.terminate()
            await self._exited_within(TERMINATE_GRACE)
        finally:
            # Whatever ended the steps above, a Player that is still alive is killed. The
            # task that runs this stop is cancelled too when the interpreter is interrupted.
            if process.returncode is None:
                _logger.error("session %s: killing player %s", self._session_id, self.description)
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
                await self.wait()

    def _close_lifeline(self) -> None:
        """Close the Player's stdin pipe, which tells it to stop.

        A pipe that broke already is ignored.
        """
        # The launcher opens stdin as a pipe. The teardown runs this once, and closing a
        # closed file does nothing.
        stdin = self._process.stdin
        assert stdin is not None
        # The pipe may already be broken if the Player died first.
        with contextlib.suppress(OSError):
            stdin.close()

    async def _exited_within(self, timeout: float) -> bool:
        """True if the process exits within ``timeout`` seconds."""
        try:
            await wait_for(self.wait(), timeout)
        except asyncio.TimeoutError:
            return False
        return True
