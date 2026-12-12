"""``CloudServer``: authenticates control connections and routes their messages.

It is transport agnostic. ``handle_connection`` takes any ``ControlChannel``: a WebSocket in
production (see ``cloud_service.app``), an in memory channel in tests.

Robot, User and Player all enter through the same door and speak the same protocol.
Reference: docs/DESIGN.md sections 5, 8 and 10.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence

from cloud_service.config import CloudConfig
from cloud_service.connection import Connection
from cloud_service.registry import ExpiredRobot, Registration, RobotRegistry
from cloud_service.sessions import SessionManager
from cloud_service.supervisor import PlayerLauncher
from common.auth import verify_token
from common.control import ControlChannel
from common.errors import ChannelClosed, CloseReason, CloudError, ErrorCode, ProtocolError
from common.protocol import (
    MAX_MESSAGE_BYTES,
    PROTOCOL_VERSION,
    ConnectRobot,
    Disconnected,
    DisconnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    Hello,
    ListRobots,
    MeshReady,
    Message,
    PlayerHello,
    Register,
    Registered,
    RobotInfo,
    RobotList,
    SessionFailed,
    SessionReady,
    Welcome,
    _shown,
)
from common.tasks import TaskSet, Teardown, wait_for
from common.topics import Role, validate_id

# WebSocket close codes (RFC 6455).
CLOSE_NORMAL = 1000
CLOSE_GOING_AWAY = 1001
CLOSE_POLICY = 1008
CLOSE_TRY_LATER = 1013

MAX_KEY_CHARS = 128
# A connection that keeps sending undecodable messages is closed.
MAX_CONSECUTIVE_BAD_MESSAGES = 8
# Heartbeat expiry is checked this many times per heartbeat interval.
SWEEPS_PER_INTERVAL = 2

_MEMBER_MESSAGES = (SessionReady, SessionFailed, MeshReady)
# The connections that ``max_connections`` counts. A Player is bounded by its session.
_COUNTED_KINDS = (Role.ROBOT, Role.USER)
_logger = logging.getLogger("cloud")


class CloudServer:
    """See the module docstring."""

    def __init__(
        self,
        config: CloudConfig,
        launcher: PlayerLauncher,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create the registry and the session manager. Nothing runs before ``start``."""
        self._config = config
        # The registry and the session manager read the same clock, which tests replace.
        self.registry = RobotRegistry(
            heartbeat_timeout=config.heartbeat_timeout,
            offline_retention=config.offline_retention,
            clock=clock,
        )
        self.sessions = SessionManager(config, self.registry, launcher, clock=clock)
        # Open connections, background tasks such as the heartbeat sweep, and the shutdown that runs
        # once.
        self._connections: set[Connection] = set()
        self._tasks = TaskSet(_logger)
        self._closing = False
        self._teardown = Teardown(self._shut_down, name="cloud-server-close")

    @property
    def connection_count(self) -> int:
        """Connections open right now, introduced or not."""
        return len(self._connections)

    async def start(self) -> None:
        """Start the heartbeat sweep. Warn when authentication is off."""
        if not self._config.auth_enabled:
            _logger.warning("authentication is DISABLED (--dev). Do not expose this server.")
        self._tasks.spawn(self._sweep(), name="heartbeat-sweep")

    async def close(self) -> None:
        """End every session, stop every Player, close every connection. Idempotent.

        Every caller returns once all of it is done. A caller that is cancelled does not
        interrupt the shutdown (see ``common.tasks.Teardown``).
        """
        self._closing = True
        await self._teardown()

    async def _shut_down(self) -> None:
        """Every step runs, whatever the one before it did."""
        try:
            await self.sessions.shutdown()
        finally:
            try:
                await asyncio.gather(
                    *(c.close(CLOSE_GOING_AWAY, "server shutdown") for c in self._connections)
                )
            finally:
                await self._tasks.close()

    async def __aenter__(self) -> CloudServer:
        """Start the server and return it."""
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """Shut the server down, as ``close`` does."""
        await self.close()

    # ------------------------------------------------------------------ connections

    async def handle_connection(self, channel: ControlChannel) -> None:
        """Serve one control connection until it closes. Never raises."""
        # Wrap the channel so that no message above ``MAX_MESSAGE_BYTES`` goes out.
        connection = Connection(SizeLimitedChannel(channel))
        # A server that is stopping refuses every new connection.
        if self._closing:
            await self._reject(connection, ErrorCode.SERVER_SHUTDOWN, "the server is stopping")
            return
        # Who a connection is shows only after its introduction. Until then the room includes
        # one Player per session, so robots and users at their limit cannot lock Players out.
        if len(self._connections) >= self._config.max_connections + self._config.max_sessions:
            await self._reject(
                connection, ErrorCode.CAPACITY_EXCEEDED, "too many connections", CLOSE_TRY_LATER
            )
            return
        # Count the connection, read its introduction, and serve it until it ends.
        self._connections.add(connection)
        try:
            if await self._authenticate(connection):
                await self._serve(connection)
        except ChannelClosed:
            pass
        except Exception:
            # A bug in one handler must not take the control plane down with it.
            _logger.exception("%s: connection handler failed", connection.label)
        # However the connection ended, release what it owned and close it.
        finally:
            self._connections.discard(connection)
            await self._cleanup(connection)
            await connection.close()

    async def _authenticate(self, connection: Connection) -> bool:
        """Process the first message. Return True if the connection is admitted."""
        # The first message must arrive within ``auth_timeout``. One that cannot be decoded is a bad
        # request.
        timeout = self._config.auth_timeout
        try:
            message = await wait_for(connection.channel.receive(), timeout)
        except asyncio.TimeoutError:
            await self._reject(
                connection, ErrorCode.UNAUTHORIZED, f"no introduction within {timeout} s"
            )
            return False
        except ProtocolError as exc:
            await self._reject(connection, ErrorCode.BAD_REQUEST, str(exc))
            return False
        # Admit by the kind of introduction. Any other first message is unauthorized.
        try:
            if isinstance(message, Register):
                await self._admit_robot(connection, message)
            elif isinstance(message, Hello):
                await self._admit_user(connection, message)
            elif isinstance(message, PlayerHello):
                await self._admit_player(connection, message)
            else:
                raise CloudError(
                    ErrorCode.UNAUTHORIZED,
                    f"{message.TYPE} is not allowed before register, hello or player_hello",
                )
        except ProtocolError as exc:
            await self._reject(connection, ErrorCode.BAD_REQUEST, str(exc))
            return False
        # A full server answers try later (close code 1013). Every other refusal is a policy
        # violation (1008).
        except CloudError as exc:
            full = exc.code == ErrorCode.CAPACITY_EXCEEDED.value
            await self._reject(
                connection, exc.code, exc.message, CLOSE_TRY_LATER if full else CLOSE_POLICY
            )
            return False
        return True

    async def _admit_robot(self, connection: Connection, message: Register) -> None:
        """Check a robot's introduction, register it and answer ``registered``.

        Raise ``CloudError`` or ``ProtocolError`` to refuse it. The connection that this
        registration replaced is closed, and its session ended.
        """
        # Check version, ids, key, token and capacity before the registry changes.
        _check_version(message.v)
        robot_id = validate_id(message.robot_id, "robot id")
        validate_id(message.instance_id, "instance id")
        _check_key(message.public_key)
        self._check_token(Role.ROBOT, robot_id, message.token)
        self._check_capacity()
        # Register, or raise ``DUPLICATE_ROBOT_ID``, and mark the connection as this robot's.
        registration = self.registry.register(
            robot_id, message.instance_id, message.public_key, connection
        )
        connection.kind, connection.identity = Role.ROBOT, robot_id
        connection.public_key = message.public_key
        try:
            # The robot is idle in the registry from here on, so a user can reserve it as soon
            # as this task waits for anything. The answer goes out first: no session message
            # may reach the robot before it.
            await connection.send(
                Registered(
                    robot_id=robot_id,
                    heartbeat_interval=self._config.heartbeat_interval,
                    heartbeat_timeout=self._config.heartbeat_timeout,
                )
            )
        # End the old connection's session and close it, also when the answer could not be sent.
        finally:
            await self._retire_replaced(connection, registration)
        _logger.info("robot %s registered (%s)", robot_id, connection.channel.remote)

    async def _retire_replaced(self, connection: Connection, registration: Registration) -> None:
        """End the session of the connection that ``connection`` replaced, and close that one."""
        try:
            if registration.orphaned_session is not None:
                await self.sessions.end(
                    registration.orphaned_session,
                    CloseReason.ROBOT_DISCONNECTED,
                    "the robot registered again",
                )
        finally:
            stale = registration.replaced_connection
            if isinstance(stale, Connection):
                _logger.info("%s replaces its stale connection %s", connection.label, stale.label)
                self._close_stale(stale)

    def _close_stale(self, stale: Connection) -> None:
        """Close a replaced connection in the background, unless the server is stopping."""
        if self._closing:
            # ``close`` closes every connection in ``_connections``, and the handler of one that
            # left the set closes it itself. The task set may be closed by now, so nothing is
            # spawned. Closing it here as well would only wait on the same dead peer twice.
            _logger.debug("%s: the server is stopping, its shutdown closes it", stale.label)
            return
        # Closing a dead peer can take a while. It must not delay this registration.
        self._tasks.spawn(stale.close(CLOSE_NORMAL, "replaced"), name="close-stale")

    async def _admit_user(self, connection: Connection, message: Hello) -> None:
        """Check a user's introduction and answer ``welcome``.

        Raise ``CloudError`` or ``ProtocolError`` to refuse it.
        """
        _check_version(message.v)
        user_id = validate_id(message.user_id, "user id")
        _check_key(message.public_key)
        self._check_token(Role.USER, user_id, message.token)
        self._check_capacity()
        connection.kind, connection.identity = Role.USER, user_id
        connection.public_key = message.public_key
        await connection.send(Welcome(user_id=user_id))
        _logger.info("user %s connected (%s)", user_id, connection.channel.remote)

    async def _admit_player(self, connection: Connection, message: PlayerHello) -> None:
        """Attach a Player to the session it names, if the one time token matches that session.

        Raise ``CloudError`` or ``ProtocolError`` to refuse it. Players do not count against
        ``max_connections``.
        """
        _check_version(message.v)
        _check_key(message.public_key)
        session = self.sessions.admit_player(connection, message)
        connection.kind, connection.identity = Role.PLAYER, session.session_id
        connection.public_key = message.public_key
        _logger.info("session %s: player connected", session.session_id)

    def _check_capacity(self) -> None:
        """Refuse a robot or a user beyond ``max_connections``.

        No ``await`` lies between this check and the moment the caller sets the connection's
        kind, so two introductions at once cannot both take the last place.
        """
        admitted = sum(1 for c in self._connections if c.kind in _COUNTED_KINDS)
        if admitted >= self._config.max_connections:
            raise CloudError(
                ErrorCode.CAPACITY_EXCEEDED,
                f"the limit of {self._config.max_connections} robots and users is reached",
            )

    def _check_token(self, role: Role, identity: str, token: str | None) -> None:
        """Raise ``CloudError(UNAUTHORIZED)`` unless ``token`` belongs to this role and id.

        Accept anything in dev mode.
        """
        if not self._config.auth_enabled:
            return
        secret = self._config.auth_secret
        if not secret or not verify_token(secret, role, identity, token):
            raise CloudError(ErrorCode.UNAUTHORIZED, f"invalid token for {role.value} {identity!r}")

    async def _reject(
        self, connection: Connection, code: str, message: str, close_code: int = CLOSE_POLICY
    ) -> None:
        """Refuse ``connection``: log it, send an ``error`` and close with ``close_code``.

        The ``error`` gets ``member_send_timeout`` to go out.
        """
        # The wire code. ``%s`` shows a member of ``ErrorCode`` as ``ErrorCode.NAME``.
        code = str(getattr(code, "value", code))
        _logger.warning("%s rejected: %s: %s", connection.channel.remote, code, message)
        error = Error(code=code, message=message)
        await connection.try_send(error, self._config.member_send_timeout)
        await connection.close(close_code, error.code)

    # ------------------------------------------------------------------ message loop

    async def _serve(self, connection: Connection) -> None:
        """Read and dispatch messages until the connection closes.

        Return after ``MAX_CONSECUTIVE_BAD_MESSAGES`` malformed messages in a row, which closes the
        connection.
        """
        bad_in_a_row = 0
        while True:
            try:
                message = await connection.channel.receive()
            except ProtocolError as exc:
                await connection.send(Error(code=ErrorCode.BAD_REQUEST.value, message=str(exc)))
                well_formed = False
            else:
                well_formed = await self._dispatch(connection, message)
            bad_in_a_row = 0 if well_formed else bad_in_a_row + 1
            if bad_in_a_row >= MAX_CONSECUTIVE_BAD_MESSAGES:
                _logger.warning("%s: too many malformed messages", connection.label)
                return

    async def _dispatch(self, connection: Connection, message: Message) -> bool:
        """Handle ``message``. Return False if a field of it was malformed."""
        req_id = getattr(message, "req_id", None)
        try:
            await self._route(connection, message)
        except ProtocolError as exc:
            await connection.send(
                Error(code=ErrorCode.BAD_REQUEST.value, message=str(exc), req_id=req_id)
            )
            return False
        except CloudError as exc:
            await connection.send(Error(code=exc.code, message=exc.message, req_id=req_id))
        return True

    async def _route(self, connection: Connection, message: Message) -> None:
        """Hand ``message`` to its handler. A message its sender may not send is a bad request."""
        # Session reports from any member go to the session manager.
        if isinstance(message, _MEMBER_MESSAGES):
            self.sessions.on_member_message(connection, message)
            return
        # Every other message is allowed from one role only: heartbeats from robots, requests from
        # users.
        if connection.kind is Role.ROBOT and isinstance(message, Heartbeat):
            await self._on_heartbeat(connection, message)
            return
        if connection.kind is Role.USER and isinstance(message, ListRobots):
            await connection.send(_robot_list(message.req_id, self.registry.list()))
            return
        # ``start`` checks, reserves and returns at once. The setup runs as a task, so this reader
        # goes on reading.
        if connection.kind is Role.USER and isinstance(message, ConnectRobot):
            self.sessions.start(
                connection, message.req_id, validate_id(message.robot_id, "robot id")
            )
            return
        # ``disconnected`` goes out once the session has closed.
        if connection.kind is Role.USER and isinstance(message, DisconnectRobot):
            await self.sessions.disconnect(connection, message.session_id)
            await connection.send(
                Disconnected(req_id=message.req_id, session_id=message.session_id)
            )
            return
        # Anything else is a bad request, and the connection stays open.
        kind = connection.kind.value if connection.kind else "peer"
        raise CloudError(ErrorCode.BAD_REQUEST, f"unexpected {message.TYPE} from a {kind}")

    async def _on_heartbeat(self, connection: Connection, message: Heartbeat) -> None:
        """Acknowledge a heartbeat on the robot's current registration.

        Close a connection whose registration expired or was replaced, so the robot registers again.
        """
        if self.registry.heartbeat(connection.identity, connection):
            await connection.send(HeartbeatAck(seq=message.seq))
            return
        # The registration expired or was replaced. Closing makes the robot register again.
        _logger.info("%s: heartbeat without a registration, closing", connection.label)
        await connection.close(CLOSE_POLICY, "not registered")

    async def _cleanup(self, connection: Connection) -> None:
        """Release what a closed connection owned, and nothing else."""
        if connection.kind is Role.ROBOT:
            # A connection that was replaced owns nothing here, so this is a no-op for it.
            if self.registry.disconnect(connection.identity, connection) is not None:
                _logger.info("robot %s disconnected", connection.identity)
            reason, detail = CloseReason.ROBOT_DISCONNECTED, "the robot's control connection closed"
        elif connection.kind is Role.USER:
            _logger.info("user %s disconnected", connection.identity)
            reason, detail = CloseReason.USER_DISCONNECTED, "the user's control connection closed"
        elif connection.kind is Role.PLAYER:
            reason, detail = CloseReason.PLAYER_EXITED, "the player's control connection closed"
        else:
            return
        await self.sessions.connection_lost(connection, reason, detail)

    # ------------------------------------------------------------------ heartbeat expiry

    async def _sweep(self) -> None:
        """Check for silent robots ``SWEEPS_PER_INTERVAL`` times per heartbeat interval.

        Each one goes offline and is cleaned up. A pass that fails is logged, and the sweep goes on.
        """
        interval = self._config.heartbeat_interval / SWEEPS_PER_INTERVAL
        while True:
            await asyncio.sleep(interval)
            try:
                # Concurrently: a session with a stalled member must not delay the others.
                await asyncio.gather(*(self._expire(robot) for robot in self.registry.expire()))
            except Exception:
                # Only the sweep notices a robot that went silent. It survives a failed pass.
                _logger.exception("heartbeat sweep failed, continuing")

    async def _expire(self, expired: ExpiredRobot) -> None:
        """Clean up after a robot whose heartbeats stopped.

        End its session, then close its connection in the background.
        """
        _logger.warning(
            "robot %s: no heartbeat for %.1f s, marked offline",
            expired.robot_id,
            self._config.heartbeat_timeout,
        )
        # End the session. Its teardown tells the members that can still be reached.
        if expired.session_id is not None:
            await self.sessions.end(
                expired.session_id,
                CloseReason.ROBOT_HEARTBEAT_TIMEOUT,
                "the robot stopped sending heartbeats",
            )
        # Only a robot whose record is still marked online expires, and that record holds the
        # connection it registered on.
        assert isinstance(expired.connection, Connection)
        # The peer may be gone. A close handshake with it must not stall the sweep.
        self._tasks.spawn(
            expired.connection.close(CLOSE_POLICY, "heartbeat timeout"),
            name="close-expired",
        )


class SizeLimitedChannel(ControlChannel):
    """Wraps a channel so that no frame above ``MAX_MESSAGE_BYTES`` goes out.

    A peer closes its connection when a frame passes the limit (WebSocket close code 1009).
    This channel logs such a message as an error and sends a short ``error`` in its place, so
    the peer loses that one message and keeps its connection.
    """

    def __init__(self, inner: ControlChannel) -> None:
        """Wrap ``inner``, which carries the messages."""
        self._inner = inner

    @property
    def remote(self) -> str:
        """Address of the other side, for logs, as the wrapped channel reports it."""
        return self._inner.remote

    @property
    def remote_is_local(self) -> bool:
        """Whether the other side runs on this machine, as the wrapped channel tells.

        Session setup applies its loopback endpoint rule by it.
        """
        return self._inner.remote_is_local

    async def send(self, message: Message) -> None:
        """Send ``message``, or a short ``INTERNAL_ERROR`` in its place if it is too large.

        Too large means above ``MAX_MESSAGE_BYTES`` once encoded. The error keeps the ``req_id`` of
        ``message``.
        """
        size = _encoded_size(message)
        if size > MAX_MESSAGE_BYTES:
            _logger.error(
                "%s: a %s of %d bytes passes the limit of %d bytes, sending an error in its place",
                self.remote,
                message.TYPE,
                size,
                MAX_MESSAGE_BYTES,
            )
            message = _short_error_for(message)
        await self._inner.send(message)

    async def receive(self) -> Message:
        """The next message from the wrapped channel. Only outgoing messages are checked here."""
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the wrapped channel with ``code`` and ``reason``."""
        await self._inner.close(code, reason)


def _encoded_size(message: Message) -> int:
    """Bytes of ``message`` on the wire. The size limit counts UTF-8 bytes."""
    return len(message.encode().encode("utf-8", "surrogatepass"))


_EMPTY_ROBOT_LIST = _encoded_size(RobotList(req_id=""))


def _short_error_for(message: Message) -> Error:
    """The ``error`` that goes out in place of ``message``, with the ``req_id`` of ``message``.

    It always fits: ``decode`` refuses a request whose ``req_id`` passes ``MAX_REQ_ID_CHARS``.
    """
    text = f"the {message.TYPE} message is larger than {MAX_MESSAGE_BYTES} bytes"
    req_id = getattr(message, "req_id", None)
    return Error(code=ErrorCode.INTERNAL_ERROR.value, message=text, req_id=req_id)


def _robot_list(req_id: str, robots: Sequence[RobotInfo]) -> RobotList:
    """The ``robot_list`` reply with as many of ``robots``, in order, as fit into one message.

    ``omitted`` counts the rows left out. The registry lists online robots first, so robots
    that went offline are the first to be left out.
    """
    # The reply without rows and without the digits of ``omitted``, which JSON writes in decimal.
    bare = _encoded_size(RobotList(req_id=req_id)) - len("0")
    rows = 0  # bytes of the rows shown so far, with the commas between them
    shown = 0
    for row in robots:
        rows += _row_size(row) + (1 if shown else 0)
        if bare + len(str(len(robots) - shown - 1)) + rows > MAX_MESSAGE_BYTES:
            break
        shown += 1
    return RobotList(req_id=req_id, robots=list(robots[:shown]), omitted=len(robots) - shown)


def _row_size(row: RobotInfo) -> int:
    """Bytes that ``row`` adds to an encoded ``robot_list``, without the comma in front of it."""
    return _encoded_size(RobotList(req_id="", robots=[row])) - _EMPTY_ROBOT_LIST


def _check_version(version: int) -> None:
    """Raise ``CloudError(UNSUPPORTED_VERSION)`` unless the peer speaks ``PROTOCOL_VERSION``."""
    if version != PROTOCOL_VERSION:
        raise CloudError(
            ErrorCode.UNSUPPORTED_VERSION,
            f"protocol version {_shown(version)} is not supported, "
            f"this server speaks {PROTOCOL_VERSION}",
        )


def _check_key(public_key: str) -> None:
    """Shape check only. The transport rejects a key it cannot use when the node starts."""
    if not public_key or len(public_key) > MAX_KEY_CHARS or not public_key.isprintable():
        raise ProtocolError("public_key must be 1 to 128 printable characters")
    if any(character.isspace() for character in public_key):
        raise ProtocolError("public_key must not contain whitespace")
