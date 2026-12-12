"""Sessions: setup, supervision and teardown of one Robot, User, Player triangle.

``SessionManager`` owns every session. Setup runs as its own task per session, so a slow
setup never blocks the connection that asked for it. External events (a member reports a
failure, a connection drops, the Player exits, the server shuts down) reach a session in one
of two ways, depending on its state:

- during setup they resolve ``Session.failure``, which the setup task is always waiting on,
- afterwards they call ``_close`` directly.

Either way teardown runs through ``_close``, once.

Assumption: the Player is spawned when a user asks to connect, and lives exactly as long as
the session. The brief can be read two ways here: its overview spawns the cloud component
when the robot turns on, its functional requirements spawn it on the user's request. This
code follows the functional requirements (docs/DESIGN.md section 4.5).

Assumption: one operator per robot at a time. A second ``connect_robot`` for a robot that is
in a session gets ``ROBOT_BUSY``, because two sources of motion commands are a hazard.

Reference: docs/DESIGN.md sections 4, 5 and 8.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
import time
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from cloud_service.config import CloudConfig
from cloud_service.connection import Connection
from cloud_service.registry import RobotRegistry
from cloud_service.supervisor import PlayerHandle, PlayerLauncher, PlayerSpawnError, PlayerSpec
from common.auth import new_one_time_token, tokens_match
from common.errors import CloseReason, CloudError, ErrorCode, ProtocolError
from common.protocol import (
    Error,
    MeshReady,
    Message,
    PeerDescriptor,
    PlayerHello,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
    SessionPeers,
    SessionReady,
    _shown,
    validate_tcp_endpoint,
)
from common.text import remote_text
from common.topics import Role

SESSION_ID_BYTES = 8

_logger = logging.getLogger("cloud.sessions")


class SessionState(str, Enum):
    """The four states of a session.

    A session only moves forward through them, and a failed setup skips ``ACTIVE``.
    """

    SETUP = "setup"
    ACTIVE = "active"
    CLOSING = "closing"
    CLOSED = "closed"


@dataclass(eq=False)
class Member:
    """One corner of the triangle, as the cloud service tracks it."""

    role: Role
    connection: Connection
    public_key: str
    offered: bool = False
    endpoint: str | None = None
    told_endpoints: set[Role] = field(default_factory=set)
    ready: asyncio.Event = field(default_factory=asyncio.Event)  # session_ready received
    meshed: asyncio.Event = field(default_factory=asyncio.Event)  # mesh_ready received


@dataclass(eq=False)
class Session:
    """One session as the cloud service tracks it: its members, its Player and its state.

    ``failure`` holds the first error of the setup, and ``closed`` is set once the teardown has
    finished.
    """

    session_id: str
    robot_id: str
    user_id: str
    player_token: str = field(repr=False)
    created_at: float
    failure: asyncio.Future[CloudError]
    state: SessionState = SessionState.SETUP
    members: dict[Role, Member] = field(default_factory=dict)
    player: PlayerHandle | None = None
    player_joined: asyncio.Event = field(default_factory=asyncio.Event)
    closed: asyncio.Event = field(default_factory=asyncio.Event)
    close_reason: str | None = None
    # The task that runs the setup, and tears the session down if the setup fails.
    setup: asyncio.Task[None] | None = None

    def fail(self, code: ErrorCode, message: str) -> None:
        """Make the running setup fail with this error. The first failure wins."""
        if not self.failure.done():
            self.failure.set_result(CloudError(code, message))

    def raise_if_failed(self) -> None:
        """Raise the first failure of the setup, if there is one."""
        if self.failure.done():
            raise self.failure.result()

    def member_for(self, connection: Connection) -> Member | None:
        """The member whose control connection is ``connection``, or None."""
        for member in self.members.values():
            if member.connection is connection:
                return member
        return None


# Which error a setup fails with when a member's connection closes meanwhile.
_LOST_DURING_SETUP: dict[CloseReason, ErrorCode] = {
    CloseReason.ROBOT_DISCONNECTED: ErrorCode.ROBOT_OFFLINE,
    CloseReason.ROBOT_HEARTBEAT_TIMEOUT: ErrorCode.ROBOT_OFFLINE,
    CloseReason.PLAYER_EXITED: ErrorCode.PLAYER_SPAWN_FAILED,
    CloseReason.SERVER_SHUTDOWN: ErrorCode.SERVER_SHUTDOWN,
}


async def _finish_all(*steps: Awaitable[None]) -> None:
    """Run the steps side by side. Raise the first error once every step has ended.

    ``asyncio.gather`` raises at the first error and leaves the other steps running, so one
    could still send a message after the setup answered the user with its failure. A
    cancellation of the caller reaches every step, and ``gather`` returns once they all ended.
    Every further error is dropped with one debug log line.
    """
    results = await asyncio.gather(*steps, return_exceptions=True)
    failures = [result for result in results if isinstance(result, BaseException)]
    for dropped in failures[1:]:
        _logger.debug("a parallel step failed as well, dropping its error: %r", dropped)
    if failures:
        raise failures[0]


def _is_local_only(endpoint: str) -> bool:
    """True for a loopback or link local endpoint. Only the host that advertised it can dial it."""
    try:
        validate_tcp_endpoint(endpoint, allow_loopback=False)
    except ProtocolError:
        return True
    return False


class SessionManager:
    """See the module docstring."""

    def __init__(
        self,
        config: CloudConfig,
        registry: RobotRegistry,
        launcher: PlayerLauncher,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Start with no sessions.

        ``launcher`` starts the Players, and ``registry`` holds the robot reservations.
        """
        self._config = config
        self._registry = registry
        self._launcher = launcher
        self._clock = clock
        # Open sessions by id. A session leaves this table as soon as its teardown begins.
        self._sessions: dict[str, Session] = {}
        # Tasks that must be awaited at shutdown and never cancelled: setup tasks, Player
        # watchers, Player stops and the closes of dropped members.
        self._background: set[asyncio.Task[None]] = set()
        # How many Players of closed sessions have not exited yet. They still count against
        # ``max_sessions``.
        self._players_stopping = 0
        # Set by ``shutdown``. ``start`` refuses from then on.
        self._stopping = False

    def __len__(self) -> int:
        """The number of sessions in setup or active."""
        return len(self._sessions)

    @property
    def capacity_in_use(self) -> int:
        """What counts against ``max_sessions``: open sessions, and closed ones whose Player
        process has not exited yet."""
        return len(self._sessions) + self._players_stopping

    def get(self, session_id: str) -> Session | None:
        """The session with this id while it is in setup or active, else None."""
        return self._sessions.get(session_id)

    # ------------------------------------------------------------------ requests

    def start(self, user: Connection, req_id: str, robot_id: str) -> Session:
        """Begin setup of a session between ``user`` and ``robot_id``.

        Every check and the reservation of the robot happen here with no ``await``, so two
        concurrent requests for one robot cannot both pass. Raise ``CloudError`` on refusal.
        The outcome of the setup is sent to ``user`` later, carrying ``req_id``.
        """
        # Refuse when the server is stopping, this user already has a session, or the session limit
        # is reached.
        if self._stopping:
            raise CloudError(ErrorCode.SERVER_SHUTDOWN, "the server is stopping")
        if user.session_id is not None:
            raise CloudError(ErrorCode.USER_BUSY, "this connection already has a session")
        if self.capacity_in_use >= self._config.max_sessions:
            raise CloudError(
                ErrorCode.CAPACITY_EXCEEDED,
                f"the limit of {self._config.max_sessions} concurrent sessions is reached",
            )
        # Reserve the robot under a new random session id. The registry raises if the robot is
        # unknown, offline or busy.
        session_id = secrets.token_hex(SESSION_ID_BYTES)
        record = self._registry.reserve(robot_id, session_id, operator=user.identity)
        robot = record.connection
        assert isinstance(robot, Connection)  # reserve() only returns robots that are online
        # The session, with a new one time token for its Player.
        session = Session(
            session_id=session_id,
            robot_id=robot_id,
            user_id=user.identity,
            player_token=new_one_time_token(),
            created_at=self._clock(),
            failure=asyncio.get_running_loop().create_future(),
        )
        # Robot and user are members from the start. The Player joins when it dials back.
        session.members[Role.ROBOT] = Member(Role.ROBOT, robot, record.public_key)
        session.members[Role.USER] = Member(Role.USER, user, user.public_key)
        # Both connections and the session table point to the session before any other task runs.
        robot.session_id = user.session_id = session_id
        self._sessions[session_id] = session
        _logger.info(
            "session %s: setup started, robot=%s user=%s", session_id, robot_id, user.identity
        )
        # The setup runs as a task of its own, so the user's connection keeps reading.
        session.setup = self._spawn(self._setup(session, req_id), f"setup-{session_id}")
        return session

    async def disconnect(self, user: Connection, session_id: str) -> None:
        """End a session at its owner's request, or raise ``CloudError``."""
        session = self._sessions.get(session_id)
        owner = session.members[Role.USER].connection if session else None
        if session is None or owner is not user:
            # Same answer for "no such session" and "somebody else's session".
            raise CloudError(
                ErrorCode.SESSION_NOT_FOUND, f"this connection has no session {_shown(session_id)}"
            )
        if session.state is SessionState.SETUP:
            raise CloudError(ErrorCode.BAD_REQUEST, "the session is still being set up")
        await self._close(session, CloseReason.USER_REQUESTED)

    def admit_player(self, connection: Connection, hello: PlayerHello) -> Session:
        """Attach a Player's control connection to its session, or raise ``CloudError``."""
        session = self._sessions.get(hello.session_id)
        if (
            session is None
            or session.state is not SessionState.SETUP
            or Role.PLAYER in session.members  # the token is valid once
            or not tokens_match(session.player_token, hello.token)
        ):
            raise CloudError(ErrorCode.UNAUTHORIZED, "unknown session or invalid player token")
        connection.session_id = session.session_id
        session.members[Role.PLAYER] = Member(Role.PLAYER, connection, hello.public_key)
        session.player_joined.set()
        return session

    def on_member_message(
        self, connection: Connection, message: SessionReady | MeshReady | SessionFailed
    ) -> None:
        """Handle ``session_ready``, ``mesh_ready`` or ``session_failed`` from a member.

        A report counts for the session it names, and only if its sender is a member of it.
        """
        # A report about a session that is not open, or from a connection that is not one of its
        # members, is stale.
        session = self._sessions.get(message.session_id)
        member = session.member_for(connection) if session else None
        if session is None or member is None:
            _logger.debug("%s: ignoring stale %s", connection.label, message.TYPE)
            return
        role = member.role.value
        if isinstance(message, SessionReady):
            self._on_session_ready(session, member, message)
        elif isinstance(message, MeshReady):
            self._on_mesh_ready(session, member)
        # A ``session_failed`` report fails a setup. After activation it is only logged.
        else:
            # The member chose this text, and it travels on to the user and into the log.
            reason = remote_text(message.reason)
            # A Player that fails before it reported its endpoint counts as a failed spawn. Any
            # other failure is ``PEER_SETUP_FAILED``.
            if session.state is SessionState.SETUP:
                early_player = member.role is Role.PLAYER and not member.ready.is_set()
                code = (
                    ErrorCode.PLAYER_SPAWN_FAILED if early_player else ErrorCode.PEER_SETUP_FAILED
                )
                session.fail(code, f"the {role} could not join the mesh: {reason}")
            else:
                # After activation the mesh watches its own links (docs/DESIGN.md section 8).
                _logger.warning(
                    "session %s: late failure report from the %s: %s",
                    session.session_id,
                    role,
                    reason,
                )

    def _on_session_ready(self, session: Session, member: Member, message: SessionReady) -> None:
        """Take the endpoint of a member that was offered the session. Warn otherwise."""
        if session.state is not SessionState.SETUP:
            reason = "the session is not in setup"
        elif member.ready.is_set():
            reason = "it has already reported its endpoint"
        elif not member.offered:
            reason = "it was not sent an offer yet"
        else:
            self._accept_endpoint(session, member, message.endpoint)
            return
        self._ignore(session, member, message.TYPE, reason)

    def _accept_endpoint(self, session: Session, member: Member, advertised: str) -> None:
        """Record the endpoint of ``member``, or fail the setup if its peers cannot use it."""
        role = member.role.value
        # The endpoint must be ``tcp://host:port`` with a concrete host, or the setup fails.
        try:
            endpoint = validate_tcp_endpoint(advertised)
        except ProtocolError as exc:
            session.fail(
                ErrorCode.PEER_SETUP_FAILED, f"the {role} advertised an invalid endpoint: {exc}"
            )
            return
        # A loopback or link local endpoint makes every peer dial its own host, so it needs a
        # session whose members all connect from this host. A member is offered the session
        # only after robot, user and Player are all members (``_bring_up``), so this is the
        # whole triangle.
        remote = [
            m.role.value
            for m in session.members.values()
            if not m.connection.channel.remote_is_local
        ]
        if remote and _is_local_only(endpoint):
            session.fail(
                ErrorCode.PEER_SETUP_FAILED,
                f"the {role} advertised {_shown(endpoint)}, which is reachable only on the "
                f"{role}'s own host. Members on another machine: {', '.join(remote)}",
            )
            return
        # Record it and wake the setup, which waits for ``ready``.
        member.endpoint = endpoint
        member.ready.set()

    def _on_mesh_ready(self, session: Session, member: Member) -> None:
        """Count a verified mesh from a member that could have verified one. Warn otherwise."""
        others = {m.role for m in session.members.values() if m is not member}
        if session.state is not SessionState.SETUP:
            reason = "the session is not in setup"
        elif not member.ready.is_set():
            reason = "it has not reported its endpoint"
        elif not others <= member.told_endpoints:
            reason = "it has not been told the endpoints of both peers"
        else:
            member.meshed.set()
            return
        self._ignore(session, member, MeshReady.TYPE, reason)

    def _ignore(self, session: Session, member: Member, report: str, reason: str) -> None:
        """Log and drop a report that the order of the handshake does not allow."""
        _logger.warning(
            "session %s: ignoring %s from the %s: %s",
            session.session_id,
            report,
            member.role.value,
            reason,
        )

    # ------------------------------------------------------------------ external events

    async def connection_lost(
        self, connection: Connection, reason: CloseReason, detail: str = ""
    ) -> None:
        """A member's control connection closed. End its session, if it has one."""
        session = self._sessions.get(connection.session_id or "")
        if session is not None and session.member_for(connection) is not None:
            await self.end(session.session_id, reason, detail)

    async def end(self, session_id: str, reason: CloseReason, detail: str = "") -> None:
        """End a session in whatever state it is. Returns once members were notified."""
        # A session that has left the table is closing or closed already.
        session = self._sessions.get(session_id)
        if session is None:
            return
        # A session in setup is failed, and its setup task does the teardown.
        if session.state is SessionState.SETUP:
            code = _LOST_DURING_SETUP.get(reason, ErrorCode.PEER_SETUP_FAILED)
            session.fail(code, detail or reason.value)
            # start() sets the task before it lets go of the event loop, so no session is
            # ever found without one.
            assert session.setup is not None
            # The setup task tears the session down and answers the user. asyncio.wait
            # returns however that task ends, a cancellation included.
            await asyncio.wait({session.setup})
        # Does nothing for a session that is closed by now. It is the safety net for a setup
        # task that was cancelled before it could tear its session down.
        await self._close(session, reason, detail)

    async def shutdown(self) -> None:
        """End every session, stop every Player, and wait until nothing is left running.

        From here on ``start`` refuses: a session that began during the shutdown would
        launch a Player that nobody stops.
        """
        self._stopping = True
        # End every session at once. A stalled member of one session does not delay the end of the
        # others.
        sessions = list(self._sessions.values())
        await asyncio.gather(
            *(
                self.end(s.session_id, CloseReason.SERVER_SHUTDOWN, "the cloud service is stopping")
                for s in sessions
            )
        )
        # Then wait for every background task, also the ones these teardowns started.
        while self._background:
            batch = list(self._background)
            await asyncio.gather(*batch, return_exceptions=True)
            # Remove them here, without waiting for the done callbacks: since Python 3.12
            # gather() finishes without yielding to the loop when every task is already
            # done, so the callbacks would never get to run and this loop would spin.
            self._background.difference_update(batch)

    # ------------------------------------------------------------------ setup

    async def _setup(self, session: Session, req_id: str) -> None:
        """Run the setup of one session: bring the triangle up, then activate it.

        On failure, tear the session down, then answer the user with an ``error`` that carries
        ``req_id``.
        """
        user = session.members[Role.USER].connection
        timeout = self._config.member_send_timeout
        # Bring the mesh up and activate it. The user's ``session_active`` is the reply.
        try:
            await self._bring_up(session)
            await self._activate(session, req_id)
        # Tear down first: by the time the user reads the error, the robot is free again, and a user
        # that got an offer was sent ``session_closed`` before it.
        except CloudError as exc:
            _logger.warning("session %s: setup failed: %s", session.session_id, exc)
            await self._close(session, CloseReason.SETUP_FAILED, exc.message)
            await user.try_send(Error(code=exc.code, message=exc.message, req_id=req_id), timeout)
        # A bug: tear down the same way and answer with ``INTERNAL_ERROR``.
        except Exception:
            _logger.exception("session %s: setup crashed", session.session_id)
            await self._close(session, CloseReason.SETUP_FAILED, "internal error")
            error = Error(
                code=ErrorCode.INTERNAL_ERROR.value, message="setup failed", req_id=req_id
            )
            await user.try_send(error, timeout)
        except asyncio.CancelledError:
            # Nobody cancels a setup on purpose. asyncio.run does when the interpreter is
            # interrupted (Python 3.10 cancels every task at the first Ctrl+C). Whoever
            # waits for this session must still see it close.
            await self._close(session, CloseReason.SERVER_SHUTDOWN, "the setup was cancelled")
            raise

    async def _bring_up(self, session: Session) -> None:
        """Run the handshake of docs/DESIGN.md section 4.2. Raise ``CloudError`` on failure."""
        config = self._config
        loop = asyncio.get_running_loop()

        # Step 1: the cloud side pub/sub server. It must be up before anyone else is asked.
        deadline = loop.time() + config.player_start_timeout
        await self._launch_player(session)
        await self._wait_for(
            session,
            [session.player_joined],
            deadline,
            ErrorCode.PLAYER_SPAWN_FAILED,
            f"the player did not connect within {config.player_start_timeout} s",
        )
        # Offer the session to the Player with the keys of Robot and User, then wait for its
        # endpoint. The offer names no endpoint: none is known yet.
        player = session.members[Role.PLAYER]
        await self._offer(session, player)
        await self._wait_for(
            session,
            [player.ready],
            deadline,
            ErrorCode.PLAYER_SPAWN_FAILED,
            f"the player did not start its pub/sub server within {config.player_start_timeout} s",
        )

        # Step 2: Robot and User start theirs, knowing the Player's endpoint and key.
        deadline = loop.time() + config.session_setup_timeout
        robot, user = session.members[Role.ROBOT], session.members[Role.USER]
        await _finish_all(self._offer(session, robot), self._offer(session, user))
        await self._wait_for_members(session, [robot, user], "ready", deadline, "start a node")

        # Step 3: exchange the remaining endpoints, which closes the triangle.
        everyone = [player, robot, user]
        await _finish_all(*(self._send_peers(session, member) for member in everyone))

        # Step 4: every member proves its links end to end.
        await self._wait_for_members(session, everyone, "meshed", deadline, "verify the mesh")

    async def _activate(self, session: Session, req_id: str) -> None:
        """Tell every member that the session is active. Raise ``CloudError`` on failure.

        The Robot arms at its copy (docs/DESIGN.md section 4.4). The User's copy carries the
        req_id: it is the terminal reply to connect_robot, so it is sent only once the copies
        for the Robot and the Player went out. A copy that does not go out fails the setup,
        which closes the session and answers the user with an error.
        """
        # Robot and Player first, side by side. The Robot arms when its copy arrives.
        robot, player = session.members[Role.ROBOT], session.members[Role.PLAYER]
        notice = SessionActive(session_id=session.session_id)
        await _finish_all(self._send(robot, notice), self._send(player, notice))
        # No await between this check and the state change: an external failure either lands
        # before (and is raised here) or finds the session ACTIVE and closes it.
        session.raise_if_failed()
        session.state = SessionState.ACTIVE
        _logger.info(
            "session %s: active after %.3f s",
            session.session_id,
            self._clock() - session.created_at,
        )
        # The User's copy goes last: it answers ``connect_robot``.
        reply = SessionActive(session_id=session.session_id, req_id=req_id)
        await self._send(session.members[Role.USER], reply)

    async def _launch_player(self, session: Session) -> None:
        """Start the session's Player and the watcher of its exit.

        Raise ``CloudError(PLAYER_SPAWN_FAILED)`` when the launch fails or outlasts
        ``player_start_timeout``. A session that fails first raises its own failure.
        """
        # Launch with the session's one time token.
        spec = PlayerSpec(session.session_id, session.robot_id, session.player_token)
        launch = asyncio.ensure_future(self._launcher.launch(spec))
        try:
            # A session that fails meanwhile (its robot went away, the server is stopping)
            # does not wait for the process to come up.
            await asyncio.wait(
                {launch, session.failure},
                timeout=self._config.player_start_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            if not launch.done():
                launch.cancel()  # the launcher stops a process it was still starting
                await asyncio.gather(launch, return_exceptions=True)
            # A launch that finished is recorded on every path, a cancellation of this task
            # included, even if the session failed meanwhile. The teardown finds the
            # process through the session and stops it.
            if not launch.cancelled() and launch.exception() is None:
                session.player = launch.result()
        # A launch cut short lost the race to the session's failure, or timed out.
        if launch.cancelled():
            session.raise_if_failed()
            raise CloudError(ErrorCode.PLAYER_SPAWN_FAILED, "starting the player process timed out")
        # A launcher that cannot start the process fails the spawn.
        try:
            player = launch.result()
        except PlayerSpawnError as exc:
            raise CloudError(ErrorCode.PLAYER_SPAWN_FAILED, str(exc)) from exc
        # Watch the process, so a Player that exits ends its session.
        self._spawn(self._watch_player(session, player), f"watch-{session.session_id}")

    async def _watch_player(self, session: Session, player: PlayerHandle) -> None:
        """Wait for the Player to exit, then end its session.

        A setup fails with ``PLAYER_SPAWN_FAILED``, and an active session closes with
        ``player_exited``. An exit after the teardown began changes nothing.
        """
        code = await player.wait()
        detail = f"the player process exited with code {code}"
        if session.state is SessionState.SETUP:
            session.fail(ErrorCode.PLAYER_SPAWN_FAILED, detail)
        elif session.state is SessionState.ACTIVE:
            _logger.warning("session %s: %s", session.session_id, detail)
            await self._close(session, CloseReason.PLAYER_EXITED, detail)

    async def _offer(self, session: Session, member: Member) -> None:
        """Direct ``member`` to start its node. The offer always names both peer keys."""
        # The two peers, each with its key and, once known, its endpoint.
        others = [m for m in session.members.values() if m is not member]
        config = self._config
        # The offer also carries the mesh timings and the motion lease.
        offer = SessionOffer(
            session_id=session.session_id,
            robot_id=session.robot_id,
            role=member.role.value,
            peers={m.role.value: PeerDescriptor(m.public_key, m.endpoint) for m in others},
            status_interval=config.status_interval,
            handshake_interval=config.handshake_interval,
            peer_timeout=config.peer_timeout,
            command_ttl=config.command_ttl,
        )
        # From now on this member may report ``session_ready`` and hears of the teardown.
        # ``told_endpoints`` keeps ``_send_peers`` from repeating an endpoint.
        member.offered = True
        member.told_endpoints = {m.role for m in others if m.endpoint is not None}
        await self._send(member, offer)

    async def _send_peers(self, session: Session, member: Member) -> None:
        """Tell ``member`` the endpoints it has not been given yet.

        There is always one: the Player got its offer before anybody had an endpoint, and
        robot and user got theirs before either of them could report one.
        """
        news = [
            m
            for m in session.members.values()
            if m is not member and m.role not in member.told_endpoints
        ]
        peers = {m.role.value: PeerDescriptor(m.public_key, m.endpoint) for m in news}
        member.told_endpoints.update(m.role for m in news)
        await self._send(member, SessionPeers(session_id=session.session_id, peers=peers))

    async def _send(self, member: Member, message: Message) -> None:
        """Send ``message`` to ``member`` within ``member_send_timeout``.

        Raise ``CloudError(PEER_SETUP_FAILED)`` when it does not go out.
        """
        sent = await member.connection.try_send(message, self._config.member_send_timeout)
        if not sent:
            raise CloudError(ErrorCode.PEER_SETUP_FAILED, f"the {member.role.value} is unreachable")

    async def _wait_for_members(
        self,
        session: Session,
        members: Sequence[Member],
        attribute: str,
        deadline: float,
        what: str,
    ) -> None:
        """Wait until the event ``attribute`` (``ready`` or ``meshed``) is set on every member.

        A timeout raises ``SESSION_SETUP_TIMEOUT`` and names the members that are late.
        """
        # Wait with an empty timeout message. It is built below, once it is known who is late.
        try:
            await self._wait_for(
                session,
                [getattr(member, attribute) for member in members],
                deadline,
                ErrorCode.SESSION_SETUP_TIMEOUT,
                "",
            )
        # A session failure passes through. A timeout names the late members.
        except CloudError as exc:
            if exc.code != ErrorCode.SESSION_SETUP_TIMEOUT.value:
                raise
            late = [m.role.value for m in members if not getattr(m, attribute).is_set()]
            raise CloudError(
                ErrorCode.SESSION_SETUP_TIMEOUT,
                f"{' and '.join(late)} did not {what} within "
                f"{self._config.session_setup_timeout} s",
            ) from None

    async def _wait_for(
        self,
        session: Session,
        events: Sequence[asyncio.Event],
        deadline: float,
        timeout_code: ErrorCode,
        timeout_message: str,
    ) -> None:
        """Wait until every event is set. Stop early on a session failure or the deadline."""

        async def all_set() -> None:
            """Return once every event is set."""
            for event in events:
                await event.wait()

        # Wait for all events, the session's failure or the deadline, whichever comes first.
        waiter = asyncio.ensure_future(all_set())
        remaining = max(deadline - asyncio.get_running_loop().time(), 0.0)
        try:
            await asyncio.wait(
                {waiter, session.failure}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            waiter.cancel()
            # gather: unlike a suppressed CancelledError, it lets a cancellation of this
            # task through.
            await asyncio.gather(waiter, return_exceptions=True)
        # The session's failure takes precedence. Then an event still unset means the deadline
        # passed.
        session.raise_if_failed()
        if not all(event.is_set() for event in events):
            raise CloudError(timeout_code, timeout_message)

    # ------------------------------------------------------------------ teardown

    async def _close(self, session: Session, reason: CloseReason, detail: str = "") -> None:
        """Tear a session down. Idempotent. Setup failure and normal close share this path."""
        # A second caller waits until the first teardown has finished.
        if session.state in (SessionState.CLOSING, SessionState.CLOSED):
            await session.closed.wait()
            return
        session.state = SessionState.CLOSING
        session.close_reason = reason.value
        # Bookkeeping first and with no await: by the time a member hears that the session
        # is over, the robot and the user are already free for the next one.
        self._sessions.pop(session.session_id, None)
        self._registry.release(session.robot_id, session.session_id)
        for member in session.members.values():
            # A connection is a member of one session at a time: of this one, until here.
            member.connection.session_id = None
        if session.player is not None:
            # The process may take a moment to exit, so it counts against capacity until
            # it is gone.
            self._players_stopping += 1
        try:
            # Members are told concurrently, each with a send timeout: a stalled member
            # cannot delay the Robot's notification. Members that never got an offer know
            # nothing about this session and are not told.
            notice = SessionClosed(
                session_id=session.session_id, reason=reason.value, detail=detail
            )
            timeout = self._config.member_send_timeout
            told = [member for member in session.members.values() if member.offered]
            sent = await asyncio.gather(
                *(member.connection.try_send(notice, timeout) for member in told)
            )
            for member, delivered in zip(told, sent, strict=True):
                if not delivered:
                    self._drop(session, member)
        finally:
            if session.player is not None:
                # Stopping the process must not delay the reply to the user.
                self._spawn(self._stop_player(session), f"stop-{session.session_id}")
            session.state = SessionState.CLOSED
            session.closed.set()
            _logger.info(
                "session %s: closed (%s%s)",
                session.session_id,
                reason.value,
                f": {detail}" if detail else "",
            )

    def _drop(self, session: Session, member: Member) -> None:
        """Close the control connection of a member whose ``session_closed`` did not go out.

        A send that failed may still have reached the member, so nobody knows whether it holds
        the session. Every member ends its session when its control connection closes: the
        Robot then registers again, the User's client reports the loss. Only the connection
        the member had in this session is closed, so a robot that has registered again keeps
        its new one. A connection that has joined a newer session in the meantime stays open:
        a WebSocket send that timed out has written its frame already, so the member reads
        the notice before the new offer, and that session can work.
        """
        connection = member.connection
        # The connection joined a newer session meanwhile: keep it open.
        if connection.session_id is not None:
            _logger.info(
                "session %s: %s missed session_closed, kept open for session %s",
                session.session_id,
                connection.label,
                connection.session_id,
            )
            return
        _logger.debug(
            "session %s: %s missed session_closed, closing it", session.session_id, connection.label
        )
        # Closing a dead peer can take a while. It must not delay the teardown.
        self._spawn(
            connection.close(reason="session_closed not delivered"),
            f"drop-{session.session_id}-{member.role.value}",
        )

    async def _stop_player(self, session: Session) -> None:
        """Stop the session's Player process, then close its control connection.

        The capacity it held is freed once the process is gone.
        """
        assert session.player is not None
        try:
            await session.player.stop()
        finally:
            self._players_stopping -= 1
        player = session.members.get(Role.PLAYER)
        if player is not None:
            await player.connection.close()

    def _spawn(self, coroutine: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
        """Start ``coroutine`` as a background task that ``shutdown`` waits for.

        A failure is logged when the task ends.
        """
        task = asyncio.create_task(coroutine, name=name)
        self._background.add(task)
        task.add_done_callback(self._reap)
        return task

    def _reap(self, task: asyncio.Task[None]) -> None:
        """Forget a finished background task, and log its failure."""
        self._background.discard(task)
        if not task.cancelled() and task.exception() is not None:
            _logger.error("background task %s failed", task.get_name(), exc_info=task.exception())
