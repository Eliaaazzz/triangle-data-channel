"""The real thing: WebSocket control plane, ZeroMQ CURVE mesh, one Player process per session.

Robot and User run inside the test process so their state can be inspected. The cloud
service listens on a real port and spawns real ``python -m cloud_service.player`` processes.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections import Counter
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path

import pytest
import trustme
import websockets

from cloud_service.app import RunningCloud, serve
from cloud_service.config import CloudConfig
from cloud_service.supervisor import (
    PlayerProcessOptions,
    SubprocessPlayerHandle,
    SubprocessPlayerLauncher,
)
from common import teleop
from common.auth import derive_token
from common.config import ClientNetworkConfig
from common.control import websocket_connector
from common.errors import CloudError, ErrorCode
from common.pubsub.zmq_node import ZmqTransport
from common.topics import Role
from robot.agent import RobotAgent
from robot.config import BackoffPolicy, RobotConfig
from robot.jetbot import FakeJetBot
from tests.helpers import ROBOT_ID, eventually, worker_threads
from user.client import UserClient
from user.config import UserConfig
from user.session import UserSession

HOST = "127.0.0.1"
WAIT = 20.0
SECRET = "integration-test-secret-0123456789"

CONFIG = CloudConfig(
    dev=True,
    host=HOST,
    port=0,
    heartbeat_interval=0.2,
    heartbeat_timeout=2.0,
    status_interval=0.2,
    handshake_interval=0.02,
    peer_timeout=2.0,
    command_ttl=1.0,
    player_stop_timeout=3.0,
    log_level="INFO",
)


class Site:
    """Robots and users that talk to one running cloud service over real sockets."""

    def __init__(self, url: str, *, tls_ca: str | None = None, secret: str | None = None) -> None:
        """Point every client at ``url``.

        ``tls_ca`` verifies the server, and ``secret`` derives the tokens.
        """
        self.url = url
        self.tls_ca = tls_ca
        self.secret = secret
        self.robots: dict[str, RobotAgent] = {}
        self.drivers: dict[str, FakeJetBot] = {}
        self.users: list[UserClient] = []
        self._runs: list[asyncio.Task[None]] = []

    def _token(self, role: Role, identity: str) -> str | None:
        """The token for ``identity`` in ``role`` from the site's secret, or None without one."""
        return derive_token(self.secret, role, identity) if self.secret else None

    async def robot(self, robot_id: str = ROBOT_ID) -> RobotAgent:
        """Start a robot with a fake JetBot driver, and return it once it has registered."""
        # The robot samples its sensor every 0.2 s and reconnects quickly, with the site's TLS and
        # token settings.
        config = RobotConfig(
            robot_id,
            network=ClientNetworkConfig(cloud_url=self.url, tls_ca=self.tls_ca),
            token=self._token(Role.ROBOT, robot_id),
            sensor_interval=0.2,
            backoff=BackoffPolicy(initial=0.1, maximum=0.5, jitter=0),
        )
        # A fake driver records every motor call, and the robot uses real ZeroMQ and WebSocket
        # connections.
        driver = FakeJetBot()
        agent = RobotAgent(
            config,
            transport=ZmqTransport.for_hosts(HOST),
            connect=websocket_connector(self.url, tls_ca=self.tls_ca),
            driver=driver,
        )
        # Keep the agent and its driver, run the agent in the background, and wait for its
        # registration.
        self.robots[robot_id], self.drivers[robot_id] = agent, driver
        self._runs.append(asyncio.create_task(agent.run(), name=f"robot-{robot_id}"))
        await agent.wait_registered(WAIT)
        return agent

    async def user(self, user_id: str = "alice", *, token: str | None = None) -> UserClient:
        """Start a user client, and return it once the cloud service has welcomed it."""
        # The user takes ``token`` when the test gives one. Otherwise it takes the token that the
        # site's secret derives.
        config = UserConfig(
            user_id=user_id,
            network=ClientNetworkConfig(cloud_url=self.url, tls_ca=self.tls_ca),
            token=token or self._token(Role.USER, user_id),
            connect_timeout=WAIT,
        )
        # ZeroMQ carries the user's data, and a WebSocket connects it to the cloud service.
        client = UserClient(
            config,
            transport=ZmqTransport.for_hosts(HOST),
            connect=websocket_connector(self.url, tls_ca=self.tls_ca),
        )
        # Keep the client for ``close``, then connect it and say hello.
        self.users.append(client)
        await client.start()
        return client

    async def close(self) -> None:
        """Close the users, then the robots, wait for the robots' runs, and close the drivers."""
        for client in self.users:
            await client.close()
        for agent in self.robots.values():
            await agent.close()
        await asyncio.gather(*self._runs, return_exceptions=True)
        for driver in self.drivers.values():
            driver.close()


@contextlib.asynccontextmanager
async def deployment(
    config: CloudConfig = CONFIG, **site: str
) -> AsyncIterator[tuple[RunningCloud, Site]]:
    """Run a cloud service with ``config`` on a real port, and a ``Site`` of clients for it.

    ``site`` holds the options of the ``Site``, and its clients close before the service.
    """
    async with serve(config) as cloud:
        place = Site(cloud.url, **site)
        try:
            yield cloud, place
        finally:
            await place.close()


def last(driver: FakeJetBot) -> str | None:
    """The name of the last motor call the fake driver received, or None before any call."""
    return driver.history[-1][0] if driver.history else None


def player_of(cloud: RunningCloud, session: UserSession) -> SubprocessPlayerHandle:
    """The subprocess handle of the Player that serves ``session``."""
    record = cloud.server.sessions.get(session.session_id)
    assert record is not None
    assert isinstance(record.player, SubprocessPlayerHandle)
    return record.player


def received(caplog: pytest.LogCaptureFixture, entity: str, fragment: str) -> list[str]:
    """The ``RECV`` log lines of ``entity`` that contain ``fragment``, oldest first."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name.startswith(entity)
        and record.getMessage().startswith("RECV")
        and fragment in record.getMessage()
    ]


async def test_the_demo_scenario_over_real_sockets_and_a_real_player_process(
    caplog: pytest.LogCaptureFixture, capfd: pytest.CaptureFixture[str]
) -> None:
    """The demo's scenario works over real sockets with a real Player process.

    The robot lists as online, all six links come up, data and a note flow, a drive and a confirmed
    stop work, and the Player exits with 0 when the user leaves.
    """
    # Capture INFO records, the level at which every entity logs what it receives.
    caplog.set_level(logging.INFO)
    async with deployment() as (cloud, site):
        # A robot registers, and the user lists it as online.
        await site.robot()
        user = await site.user()
        assert [(r.robot_id, r.status) for r in await user.list_robots()] == [(ROBOT_ID, "online")]

        # Connecting starts a Player in another process, and all six links come up.
        session = await user.connect_robot(ROBOT_ID)
        player = player_of(cloud, session)
        assert player.pid != os.getpid()  # the Player really is another process
        await eventually(lambda: all(session.links().values()), timeout=WAIT, what="six links")

        # The user receives the Player's processed sample and the robot's raw one.
        processed = f"robot/{ROBOT_ID}/processed from=player"
        await eventually(
            lambda: bool(received(caplog, "user:alice", processed)), timeout=WAIT, what="processed"
        )
        assert received(caplog, "user:alice", processed)[0].endswith(
            '{"state": 25.5, "status": "normal"}'
        )
        assert received(caplog, "user:alice", f"robot/{ROBOT_ID}/sensor from=robot")

        # The user sends the Player a note, then drives forward and stops with confirmation.
        await session.say("hello player")
        driver = site.drivers[ROBOT_ID]
        await session.drive(teleop.FORWARD)
        await eventually(lambda: last(driver) == teleop.FORWARD, timeout=WAIT, what="forward")
        assert await session.stop()
        assert last(driver) == teleop.STOP

        # Disconnecting lets the Player exit with code 0 and frees the robot.
        await user.disconnect()
        assert await asyncio.wait_for(player.wait(), WAIT) == 0  # the Player left in order
        assert [r.busy for r in await user.list_robots()] == [False]

    # The Player shares this process's stderr. Its log shows what it received.
    player_log = capfd.readouterr().err
    assert f"RECV robot/{ROBOT_ID}/sensor from=robot" in player_log
    assert '"note": "hello player"' in player_log


async def test_a_killed_player_ends_the_session_and_stops_the_robot() -> None:
    """A killed Player ends the session as ``player_exited``, and the robot stops and disarms.

    The next connect gets a fresh Player.
    """
    async with deployment() as (cloud, site):
        # Start a session, and wait until the robot drives forward.
        agent = await site.robot()
        user = await site.user()
        session = await user.connect_robot(ROBOT_ID)
        driver = site.drivers[ROBOT_ID]
        await session.drive(teleop.FORWARD)
        await eventually(lambda: last(driver) == teleop.FORWARD, timeout=WAIT, what="forward")

        # Terminate the Player process from outside.
        os.kill(player_of(cloud, session).pid, signal.SIGTERM)

        # The session closes as ``player_exited``, and the robot stops and disarms.
        assert await asyncio.wait_for(session.wait_closed(), WAIT) == "player_exited"
        await eventually(lambda: last(driver) == teleop.STOP, timeout=WAIT, what="stopped")
        assert not agent.guard.snapshot().armed
        again = await user.connect_robot(ROBOT_ID)  # a fresh Player serves the next session
        assert again.active


async def test_a_player_that_cannot_start_is_reported_as_a_spawn_failure() -> None:
    """A Player that exits at once fails the connect with ``PLAYER_SPAWN_FAILED``.

    The error names the exit code, and the robot stays online and free.
    """
    # Every Player of this launcher is a program that exits at once with code 3.
    broken = SubprocessPlayerLauncher(
        PlayerProcessOptions(
            cloud_url="ws://127.0.0.1:9",
            bind_host=HOST,
            command=(sys.executable, "-c", "import sys; sys.exit(3)"),
        )
    )
    # A cloud service with that launcher gets a robot and a user.
    async with serve(CONFIG, broken) as cloud:
        site = Site(cloud.url)
        try:
            await site.robot()
            user = await site.user()
            # The connect fails as a spawn failure that names the exit code, and the robot stays
            # online and free.
            with pytest.raises(CloudError) as error:
                await user.connect_robot(ROBOT_ID)
            assert error.value.code == ErrorCode.PLAYER_SPAWN_FAILED.value
            assert "exited with code 3" in error.value.message
            assert [(r.status, r.busy) for r in await user.list_robots()] == [("online", False)]
        finally:
            await site.close()


async def test_a_player_that_cannot_reach_the_cloud_is_reported_as_a_spawn_failure() -> None:
    """A Player that cannot dial back fails the connect with ``PLAYER_SPAWN_FAILED``."""
    config = replace(CONFIG, player_cloud_url="ws://127.0.0.1:9")  # nothing listens there
    async with deployment(config) as (_, site):
        await site.robot()
        user = await site.user()
        with pytest.raises(CloudError) as error:
            await user.connect_robot(ROBOT_ID)
        assert error.value.code == ErrorCode.PLAYER_SPAWN_FAILED.value


async def test_stopping_the_cloud_leaves_no_player_process_behind() -> None:
    """Closing the cloud service stops the Player before the close returns.

    The session ends as ``server_shutdown``, and the robot stops and disarms.
    """
    async with deployment() as (cloud, site):
        # Start a session, and wait until the robot drives forward.
        agent = await site.robot()
        user = await site.user()
        session = await user.connect_robot(ROBOT_ID)
        driver = site.drivers[ROBOT_ID]
        await session.drive(teleop.FORWARD)
        await eventually(lambda: last(driver) == teleop.FORWARD, timeout=WAIT, what="forward")
        player = player_of(cloud, session)

        # Close the server in the middle of the session.
        await cloud.server.close()

        # The Player is gone already. The session closes as ``server_shutdown``, and the robot stops
        # and disarms.
        assert await asyncio.wait_for(player.wait(), 1.0) == 0  # already gone when close returns
        assert await asyncio.wait_for(session.wait_closed(), WAIT) == "server_shutdown"
        await eventually(lambda: last(driver) == teleop.STOP, timeout=WAIT, what="stopped")
        assert not agent.guard.snapshot().armed


async def test_sessions_can_be_opened_and_closed_repeatedly_without_leaks() -> None:
    """Four sessions in a row leave no thread or session behind, and each Player exits with 0."""
    async with deployment() as (cloud, site):
        await site.robot()
        user = await site.user()
        # Open and close four sessions, one after the other.
        players = []
        baseline: Counter[str] = Counter()
        for cycle in range(4):
            session = await user.connect_robot(ROBOT_ID)
            players.append(player_of(cloud, session))
            await eventually(lambda s=session: all(s.links().values()), timeout=WAIT, what="links")
            await user.disconnect()
            # After the first cycle and a short pause, the threads alive become the baseline.
            if cycle == 0:
                await asyncio.sleep(0.3)
                baseline = worker_threads()
        # Every Player exited with 0, and after a short pause no thread or session is left over.
        for player in players:
            assert await asyncio.wait_for(player.wait(), WAIT) == 0
        await asyncio.sleep(0.3)
        assert worker_threads() <= baseline  # no socket or authenticator thread piles up
        assert len(cloud.server.sessions) == 0


async def test_two_sessions_at_once_use_two_players() -> None:
    """Two sessions set up at the same time get one Player process each.

    The commands of one session never reach the other's robot.
    """
    async with deployment() as (cloud, site):
        # Two users connect to two robots at the same time.
        await site.robot("jetbot-01")
        await site.robot("jetbot-02")
        alice, bob = await site.user("alice"), await site.user("bob")
        first, second = await asyncio.gather(
            alice.connect_robot("jetbot-01"), bob.connect_robot("jetbot-02")
        )
        # Each session has its own Player process.
        assert player_of(cloud, first).pid != player_of(cloud, second).pid
        # Each operator drives its own robot, and neither robot receives the other's command.
        await first.drive(teleop.FORWARD)
        await second.drive(teleop.LEFT)
        one, two = site.drivers["jetbot-01"], site.drivers["jetbot-02"]
        await eventually(lambda: last(one) == teleop.FORWARD, timeout=WAIT, what="robot 1")
        await eventually(lambda: last(two) == teleop.LEFT, timeout=WAIT, what="robot 2")
        assert all(entry[0] != teleop.LEFT for entry in one.history)
        assert all(entry[0] != teleop.FORWARD for entry in two.history)


async def test_a_robot_registers_again_after_the_cloud_restarts() -> None:
    """A robot registers again with a cloud service that restarts on the same port.

    It first notices that the old one went away.
    """
    async with serve(CONFIG) as first:
        port = first.port
        site = Site(first.url)
        agent = await site.robot()
    try:
        await eventually(lambda: not agent.registered, timeout=WAIT, what="robot noticed")
        async with serve(replace(CONFIG, port=port)) as second:
            await eventually(lambda: agent.registered, timeout=WAIT, what="robot is back")
            record = second.server.registry.get(ROBOT_ID)
            assert record is not None
            assert record.online
    finally:
        await site.close()


# ------------------------------------------------------------------------- TLS and tokens


@pytest.fixture(scope="module")
def authority() -> trustme.CA:
    """A test certificate authority, shared by the tests of this module."""
    return trustme.CA()


@pytest.fixture
def secured(authority: trustme.CA, tmp_path: Path) -> tuple[CloudConfig, str]:
    """A cloud configuration with TLS and token authentication, plus the CA file."""
    # Write the authority's certificate, and a certificate and key it issued for ``HOST``, to files.
    ca, cert, key = tmp_path / "ca.pem", tmp_path / "server.pem", tmp_path / "server.key"
    authority.cert_pem.write_to_path(str(ca))
    issued = authority.issue_cert(HOST)
    issued.cert_chain_pems[0].write_to_path(str(cert))
    issued.private_key_pem.write_to_path(str(key))
    # Turn authentication on, and serve TLS from those files.
    config = replace(
        CONFIG,
        dev=False,
        auth_secret=SECRET,
        tls_cert=str(cert),
        tls_key=str(key),
        tls_ca=str(ca),
    )
    return config, str(ca)


async def test_a_session_works_with_tls_and_tokens(secured: tuple[CloudConfig, str]) -> None:
    """With TLS and tokens on, a session forms all six links, drives and stops."""
    config, ca = secured
    async with deployment(config, tls_ca=ca, secret=SECRET) as (cloud, site):
        assert cloud.url.startswith("wss://")
        await site.robot()
        user = await site.user()
        # The Player dialed back over TLS and proved itself with its one time token.
        session = await user.connect_robot(ROBOT_ID)
        await eventually(lambda: all(session.links().values()), timeout=WAIT, what="six links")
        await session.drive(teleop.FORWARD)
        driver = site.drivers[ROBOT_ID]
        await eventually(lambda: last(driver) == teleop.FORWARD, timeout=WAIT, what="forward")
        assert await session.stop()


async def test_a_wrong_token_is_refused_over_tls(secured: tuple[CloudConfig, str]) -> None:
    """A user that presents a wrong token over TLS is refused with ``UNAUTHORIZED``."""
    config, ca = secured
    async with deployment(config, tls_ca=ca, secret=SECRET) as (_, site):
        with pytest.raises(CloudError) as error:
            await site.user("mallory", token="not-a-valid-token")
        assert error.value.code == ErrorCode.UNAUTHORIZED.value


async def test_a_web_page_cannot_open_the_control_channel() -> None:
    """A WebSocket request with an ``Origin`` header is refused with 403.

    A program that sends no such header is served.
    """
    # A page in the browser of somebody inside the network can try to connect to ws://.
    # Browsers always send an Origin header. The robot, the CLI and the Player never do.
    async with deployment() as (cloud, site):
        with pytest.raises(websockets.exceptions.InvalidStatus) as refused:
            await websockets.connect(cloud.url, origin="https://evil.example")
        assert refused.value.response.status_code == 403
        assert cloud.server.connection_count == 0
        robot = await site.robot()  # a program without the header is served as before
        assert robot.registered


async def test_a_client_that_never_answers_the_close_does_not_hold_up_the_shutdown() -> None:
    """The service closes each connection with a short close timeout (``DEFAULT_CLOSE_TIMEOUT``).

    A service manager gives the whole process about 10 s, the default of the library.
    """
    # A long ``auth_timeout`` keeps the server from dropping the silent client before the shutdown.
    config = replace(CONFIG, auth_timeout=30.0)
    clients: list[asyncio.StreamWriter] = []
    try:
        async with serve(config) as running:
            # Open a raw TCP connection, and send a WebSocket opening request by hand.
            reader, writer = await asyncio.open_connection(HOST, running.port)
            clients.append(writer)
            writer.write(
                f"GET / HTTP/1.1\r\nHost: {HOST}:{running.port}\r\nUpgrade: websocket\r\n"
                "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n".encode()
            )
            await writer.drain()
            # Wait for the server's answer to the opening request.
            await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), WAIT)
            # From here on the client neither reads nor answers the closing handshake.
            started = asyncio.get_running_loop().time()
        # Leaving the block shut the service down, with the silent client still connected.
        ended = asyncio.get_running_loop().time()
    finally:
        for writer in clients:
            writer.close()
    # The shutdown took under 3 s, well below the library's default close timeout of 10 s.
    assert ended - started < 3.0
