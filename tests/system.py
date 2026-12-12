"""The whole system in one process, for tests: no sockets and no subprocesses.

A real ``CloudServer`` serves ``MemoryChannel`` control links. Players run as tasks on the in
memory pub/sub transport. Robots and users can be the real ``RobotAgent`` and ``UserClient``
(system tests) or scripted peers that speak the protocol by hand (cloud service unit tests).

    async with InProcessCloud() as cloud:
        robot = await cloud.scripted()                # a raw control connection
        await robot.send(Register(...))
        agent = RobotAgent(config, transport=cloud.network.transport(), connect=cloud.connect)
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import replace

from cloud_service.config import CloudConfig
from cloud_service.player.runtime import PlayerConfig, PlayerRuntime
from cloud_service.server import CloudServer
from cloud_service.supervisor import PlayerHandle, PlayerLauncher, PlayerSpawnError, PlayerSpec
from common.control import Connector, ControlChannel, MemoryChannel
from common.errors import ChannelClosed, CloseReason, ControlConnectError, ErrorCode
from common.protocol import (
    ConnectRobot,
    Error,
    Hello,
    MeshReady,
    Message,
    PlayerHello,
    Register,
    Registered,
    SessionActive,
    SessionClosed,
    SessionOffer,
    SessionPeers,
    SessionReady,
    Welcome,
)
from common.pubsub.memory import MemoryNetwork
from common.tasks import TaskSet
from tests.harness import CloudEnd
from tests.helpers import GENEROUS, ROBOT_ID, eventually

# The scripted end of a control connection. The class is shared with the entity harness.
ScriptedPeer = CloudEnd

STOP_TIMEOUT = 1.0

_logger = logging.getLogger("tests.system")


def fast_cloud_config(**overrides: object) -> CloudConfig:
    """Cloud settings with short intervals and generous timeouts.

    Intervals are short, so a test runs fast. A timeout is generous, so a busy machine that
    pauses the process for a moment does not trip it. A test that wants a timeout to expire
    passes a short value as an override.
    """
    # Dev mode turns authentication off, so no test needs a token.
    base = CloudConfig(
        dev=True,
        heartbeat_interval=0.05,
        heartbeat_timeout=GENEROUS,
        offline_retention=0.4,
        auth_timeout=GENEROUS,
        member_send_timeout=GENEROUS,
        player_start_timeout=GENEROUS,
        session_setup_timeout=GENEROUS,
        player_stop_timeout=GENEROUS,
        status_interval=0.05,
        handshake_interval=0.01,
        peer_timeout=GENEROUS,
        command_ttl=0.6,
    )
    # ``replace`` builds a new ``CloudConfig``, so the overrides pass the same checks.
    return replace(base, **overrides)  # type: ignore[arg-type]


class InProcessPlayerHandle(PlayerHandle):
    """A ``PlayerHandle`` for a Player that runs as a task in the test's event loop."""

    def __init__(self, task: asyncio.Task[int], request_stop: Callable[[], None]) -> None:
        """Wrap the Player's task. ``request_stop`` asks the Player to leave in order."""
        self._task = task
        self._request_stop = request_stop
        self.stop_calls = 0

    @property
    def description(self) -> str:
        """Text for the logs: ``task`` and the name of the Player's task, where a process handle
        gives its pid.
        """
        return f"task {self._task.get_name()}"

    @property
    def running(self) -> bool:
        """True until the Player's task ends."""
        return not self._task.done()

    async def wait(self) -> int:
        """Return the exit code, or -1 if the task was cancelled, as for a killed process."""
        try:
            return await asyncio.shield(self._task)
        except asyncio.CancelledError:
            if self._task.cancelled():
                return -1  # stopped by force, like a killed process
            raise

    async def stop(self) -> None:
        """Ask the Player to leave, and cancel its task if it still runs after ``STOP_TIMEOUT``.

        ``stop_calls`` counts the calls, and a Player that failed is logged.
        """
        self.stop_calls += 1
        self._request_stop()
        try:
            await asyncio.wait_for(asyncio.shield(self._task), STOP_TIMEOUT)
        except asyncio.TimeoutError:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        except Exception:
            _logger.exception("in process player failed")

    def kill(self) -> None:
        """Die without any cleanup, like ``kill -9``."""
        self._task.cancel()


class InProcessPlayerLauncher(PlayerLauncher):
    """Runs each Player as a task. Flags simulate the ways a real Player process can fail."""

    def __init__(self, network: MemoryNetwork, connect: Connector) -> None:
        """Start with every failure flag off, so that each launch runs a real ``PlayerRuntime``."""
        # What every Player gets, and a record of each launch for the test to inspect.
        self._network = network
        self._connect = connect
        self.specs: list[PlayerSpec] = []
        self.handles: list[InProcessPlayerHandle] = []
        self.runtimes: list[PlayerRuntime] = []
        # launch() raises, as when the executable is missing.
        self.fail_to_start = False
        # The process starts and exits at once with this code, as on an import error.
        self.exit_code: int | None = None
        # The process starts and never contacts the cloud service.
        self.silent = False
        # Replaces the token the Player presents.
        self.token_override: str | None = None
        # launch() does not return before this is set, like a process that is slow to start.
        self.start_gate: asyncio.Event | None = None
        # Launches that were cancelled while they waited at ``start_gate``.
        self.abandoned_launches = 0

    async def launch(self, spec: PlayerSpec) -> PlayerHandle:
        """Record ``spec`` and start a Player for it, or fail the way the flags say."""
        # A test finds the session and the token of each launch here.
        self.specs.append(spec)
        # Fail like a launch whose executable is missing.
        if self.fail_to_start:
            raise PlayerSpawnError("simulated spawn failure")
        # Hold the launch until the test opens the gate, and count a launch given up while it waits.
        if self.start_gate is not None:
            try:
                await self.start_gate.wait()
            except asyncio.CancelledError:
                self.abandoned_launches += 1
                raise
        # The Player exits at once with the chosen code.
        if self.exit_code is not None:
            handle = self._handle(self._exit(self.exit_code), lambda: None, spec)
        # A silent Player never contacts the cloud service, and ends only when it is stopped.
        elif self.silent:
            hang = asyncio.Event()
            handle = self._handle(self._hang(hang), hang.set, spec)
        # A real Player runtime, with the launch's token or the test's override, joins over the in
        # memory network.
        else:
            config = PlayerConfig(
                session_id=spec.session_id, token=self.token_override or spec.token
            )
            runtime = PlayerRuntime(
                config, transport=self._network.transport(), connect=self._connect
            )
            self.runtimes.append(runtime)
            handle = self._handle(runtime.run(), runtime.stop, spec)
        # Keep the handle, so that ``running`` counts the live Players.
        self.handles.append(handle)
        return handle

    def _handle(
        self, coroutine: object, request_stop: Callable[[], None], spec: PlayerSpec
    ) -> InProcessPlayerHandle:
        """Run ``coroutine`` as a task named after the session, and wrap it in a handle."""
        task: asyncio.Task[int] = asyncio.ensure_future(coroutine)  # type: ignore[arg-type]
        task.set_name(f"player-{spec.session_id}")
        return InProcessPlayerHandle(task, request_stop)

    @staticmethod
    async def _exit(code: int) -> int:
        """A Player body that ends at once with ``code``."""
        return code

    @staticmethod
    async def _hang(released: asyncio.Event) -> int:
        """A Player body that waits until ``released`` is set, then ends with code 0."""
        await released.wait()
        return 0

    @property
    def running(self) -> int:
        """How many Players are alive right now."""
        return sum(1 for handle in self.handles if handle.running)


class _RemoteChannel(MemoryChannel):
    """A memory channel that claims its peer is on another machine."""

    @property
    def remote_is_local(self) -> bool:
        """Always False, so the cloud service sees a member on another machine."""
        return False


class StallingChannel(MemoryChannel):
    """A channel that fails, or holds back, the sending of one type of message.

    Both ends of a pair have this class. Set the attributes on the end the cloud service holds.
    """

    def __init__(self, name: str) -> None:
        """Create one end named ``name``.

        It fails and holds no message type until a test sets ``fail_on`` or ``hold_on``.
        """
        super().__init__(name)
        self.fail_on: type[Message] | None = None
        self.hold_on: type[Message] | None = None
        self.holding = asyncio.Event()  # a send is held back
        self.release = asyncio.Event()  # lets the held sends go
        self.abandoned = 0  # held sends that were cancelled

    async def send(self, message: Message) -> None:
        """Raise ``ChannelClosed``, as a dropped link does, for a message of type ``fail_on``.

        Hold a message of type ``hold_on`` until ``release`` is set, and count a held send that is
        cancelled in ``abandoned``. Any other message goes through.
        """
        if self.fail_on is not None and isinstance(message, self.fail_on):
            raise ChannelClosed("the link dropped")
        if self.hold_on is not None and isinstance(message, self.hold_on):
            self.holding.set()
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.abandoned += 1
                raise
        await super().send(message)


class InProcessCloud:
    """A ``CloudServer`` on in memory channels. ``connect`` is the ``Connector`` clients use."""

    def __init__(
        self,
        config: CloudConfig | None = None,
        *,
        network: MemoryNetwork | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Build a ``CloudServer`` whose Players run as tasks in this process."""
        # Use fast settings and a fresh network, unless the test brings its own.
        self.config = config or fast_cloud_config()
        self.network = network or MemoryNetwork()
        # Players run as tasks and dial in through ``connect``, as a Player process dials the real
        # service.
        self.launcher = InProcessPlayerLauncher(self.network, self.connect)
        # The server reads ``time.monotonic`` unless the test passes a clock.
        if clock is None:
            self.server = CloudServer(self.config, self.launcher)
        else:
            self.server = CloudServer(self.config, self.launcher, clock=clock)
        # While this is set, ``connect`` refuses new connections.
        self.refuse_connections = False
        # How many launches a test already answered with ``scripted_player``.
        self.claimed_players = 0
        # Keep the tasks that serve connections, the scripted peers to close, and a counter for
        # connection names.
        self._tasks = TaskSet(_logger)
        self._scripted: list[ScriptedPeer] = []
        self._count = 0

    async def connect(self, *, remote: bool = False) -> ControlChannel:
        """Open a control connection to the server, as ``websocket_connector`` would.

        With ``remote`` the server sees a peer on another machine.
        """
        if self.refuse_connections:
            raise ControlConnectError("in process cloud refuses connections")
        kind = _RemoteChannel if remote else MemoryChannel
        client, server_end = kind.pair(f"client-{self._count + 1}", "cloud")
        self.serve(server_end)
        return client

    def serve(self, server_end: ControlChannel) -> None:
        """Serve the cloud's end of a channel pair the test built, such as one that fails a send."""
        self._count += 1
        self._tasks.spawn(
            self.server.handle_connection(server_end), name=f"connection-{self._count}"
        )

    async def scripted(self, *, remote: bool = False) -> ScriptedPeer:
        """A raw control connection driven message by message from the test."""
        channel = await self.connect(remote=remote)
        assert isinstance(channel, MemoryChannel)
        peer = ScriptedPeer(channel)
        self._scripted.append(peer)
        return peer

    async def scripted_on(self, client: MemoryChannel, server_end: MemoryChannel) -> ScriptedPeer:
        """Like ``scripted``, on a channel pair the test built, such as one that fails a send."""
        self.serve(server_end)
        peer = ScriptedPeer(client)
        self._scripted.append(peer)
        return peer

    async def start(self) -> None:
        """Start the server, which begins its sweep for robots that stopped sending heartbeats."""
        await self.server.start()

    async def close(self) -> None:
        """Close the server, then every scripted peer, then the tasks that served the connections.

        A peer that fails to close is ignored.
        """
        await self.server.close()
        for peer in self._scripted:
            with contextlib.suppress(Exception):
                await peer.close()
        await self._tasks.close()

    async def __aenter__(self) -> InProcessCloud:
        """Start the cloud and return it."""
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """Close the cloud, however the block ended."""
        await self.close()


# ------------------------------------------------------------------------- scripted peers

ROBOT_KEY = "robot-public-key"
USER_KEY = "user-public-key"
PLAYER_KEY = "player-public-key"
ROBOT_ENDPOINT = "tcp://10.0.0.1:5001"
USER_ENDPOINT = "tcp://10.0.0.2:5002"
PLAYER_ENDPOINT = "tcp://10.0.0.3:5003"


async def scripted_robot(
    cloud: InProcessCloud,
    robot_id: str = ROBOT_ID,
    *,
    instance: str = "instance-1",
    key: str = ROBOT_KEY,
    token: str | None = None,
    remote: bool = False,
) -> ScriptedPeer:
    """A robot that registered and from then on only does what the test tells it."""
    peer = await cloud.scripted(remote=remote)
    await peer.send(Register(robot_id=robot_id, instance_id=instance, public_key=key, token=token))
    await peer.expect(Registered)
    return peer


async def scripted_user(
    cloud: InProcessCloud,
    user_id: str = "alice",
    *,
    key: str = USER_KEY,
    token: str | None = None,
    remote: bool = False,
) -> ScriptedPeer:
    """A user that was welcomed and from then on only does what the test tells it."""
    peer = await cloud.scripted(remote=remote)
    await peer.send(Hello(user_id=user_id, public_key=key, token=token))
    await peer.expect(Welcome)
    return peer


async def stalling_robot(cloud: InProcessCloud) -> tuple[ScriptedPeer, StallingChannel]:
    """A registered robot whose link to the cloud service is a ``StallingChannel``."""
    client, server_end = StallingChannel.pair("client", "cloud")
    peer = await cloud.scripted_on(client, server_end)
    await peer.send(Register(robot_id=ROBOT_ID, instance_id="instance-1", public_key=ROBOT_KEY))
    await peer.expect(Registered)
    return peer, server_end


async def stalling_user(cloud: InProcessCloud) -> tuple[ScriptedPeer, StallingChannel]:
    """An introduced user whose link to the cloud service is a ``StallingChannel``."""
    client, server_end = StallingChannel.pair("client", "cloud")
    peer = await cloud.scripted_on(client, server_end)
    await peer.send(Hello(user_id="alice", public_key=USER_KEY))
    await peer.expect(Welcome)
    return peer, server_end


async def scripted_player(
    cloud: InProcessCloud,
    *,
    key: str = PLAYER_KEY,
    token: str | None = None,
    remote: bool = False,
) -> tuple[ScriptedPeer, PlayerSpec]:
    """Play the Player by hand for the session the launcher was asked to serve last.

    Needs ``cloud.launcher.silent = True``, so that no real Player answers as well.
    """
    # Wait for the next launch that no earlier call has answered.
    index = cloud.claimed_players
    await eventually(lambda: len(cloud.launcher.specs) > index, what="player launch")
    # Claim it, so that the next call answers the launch after it.
    cloud.claimed_players += 1
    spec = cloud.launcher.specs[index]
    # Dial in and introduce the Player with the session of that launch and its one time token, or
    # the token the test passes.
    peer = await cloud.scripted(remote=remote)
    hello = PlayerHello(session_id=spec.session_id, token=token or spec.token, public_key=key)
    await peer.send(hello)
    return peer, spec


async def scripted_session(
    cloud: InProcessCloud,
    robot: ScriptedPeer,
    user: ScriptedPeer,
    *,
    robot_id: str = ROBOT_ID,
    req_id: str = "connect-1",
) -> tuple[ScriptedPeer, str]:
    """Walk three scripted members through the whole handshake. Return Player and session id."""
    player, session_id = await scripted_mesh(cloud, robot, user, robot_id=robot_id, req_id=req_id)
    for member in (player, robot, user):
        await member.expect(SessionActive)
    return player, session_id


async def scripted_mesh(
    cloud: InProcessCloud,
    robot: ScriptedPeer,
    user: ScriptedPeer,
    *,
    robot_id: str = ROBOT_ID,
    req_id: str = "connect-1",
) -> tuple[ScriptedPeer, str]:
    """Walk three scripted members up to their ``mesh_ready`` reports. Return Player and id.

    The cloud service is left to declare the session active.
    """
    # No real Player may answer, since the test plays it.
    cloud.launcher.silent = True
    # The user asks for the robot, and the cloud service launches a Player.
    await user.send(ConnectRobot(req_id=req_id, robot_id=robot_id))
    # The scripted Player dials in, takes its offer and reports its endpoint first.
    player, spec = await scripted_player(cloud)
    session_id = spec.session_id
    await player.expect(SessionOffer)
    await player.send(SessionReady(session_id=session_id, endpoint=PLAYER_ENDPOINT))
    # Then the robot and the user take their offers and report their endpoints.
    await robot.expect(SessionOffer)
    await user.expect(SessionOffer)
    await robot.send(SessionReady(session_id=session_id, endpoint=ROBOT_ENDPOINT))
    await user.send(SessionReady(session_id=session_id, endpoint=USER_ENDPOINT))
    # Each member learns its peers' endpoints and reports a verified mesh.
    for member in (player, robot, user):
        await member.expect(SessionPeers)
        await member.send(MeshReady(session_id=session_id))
    return player, session_id


# ----------------------------------------------------------------------- what a test expects


async def closed_with(peer: ScriptedPeer, reason: CloseReason) -> SessionClosed:
    """The next message to ``peer`` is the closure of its session, for ``reason``."""
    notice = await peer.expect(SessionClosed)
    assert notice.reason == reason.value, notice
    return notice


async def failed_with(user: ScriptedPeer, code: ErrorCode, req_id: str = "connect-1") -> Error:
    """The next message to ``user`` is the failure of its connect request, with ``code``."""
    error = await user.expect(Error)
    assert (error.code, error.req_id) == (code.value, req_id), error
    return error


async def nothing_left_behind(cloud: InProcessCloud) -> None:
    """No Player runs, no session exists and the robot is free again."""
    await eventually(lambda: cloud.launcher.running == 0, what="players stopped")
    assert len(cloud.server.sessions) == 0
    record = cloud.server.registry.get(ROBOT_ID)
    assert record is None or record.session_id is None
