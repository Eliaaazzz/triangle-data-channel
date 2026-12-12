"""``UserClient``: control plane client that manages robot listing and mesh sessions.

Reference: docs/DESIGN.md sections 4, 5 and 8.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable

from common.control import Connector, ControlClient, RequestFactory
from common.errors import (
    ChannelClosed,
    CloseReason,
    CloudError,
    ErrorCode,
    MeshError,
    ProtocolError,
)
from common.logging_utils import entity_logger
from common.mesh import MeshSession
from common.participant import LOCAL_CLOSE, MeshParticipant
from common.protocol import (
    ConnectRobot,
    DisconnectRobot,
    Error,
    Hello,
    ListRobots,
    Message,
    RobotInfo,
    RobotList,
    SessionActive,
    SessionOffer,
    Welcome,
)
from common.pubsub.base import Transport
from common.tasks import TaskSet, Teardown, abandon, wait_for
from common.topics import Role, validate_id
from user.config import UserConfig
from user.session import UserSession

CONTROL_LOST_REASON = "control_lost"
# How long an answer that the session is unknown waits for the push of the session's end.
# The cloud service forgets a session one turn of its loop before it sends that push.
SESSION_END_GRACE = 1.0


class UserClient:
    """Async client for talking to the cloud service and driving one robot session."""

    def __init__(
        self,
        config: UserConfig,
        *,
        transport: Transport,
        connect: Connector,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Keep the settings, the transport and the connector, and make this operator's key pair.

        Nothing is opened before ``start``.
        """
        # Settings, helpers and this operator's key pair. The public key goes out in ``hello``, and
        # the peers of every session trust this operator by it.
        self._config = config
        self._transport = transport
        self._connect = connect
        self._clock = clock
        self._identity = transport.new_identity()
        self._logger = entity_logger(Role.USER.value, config.user_id)

        # The control connection, the participant that runs the session handshake, and the current
        # session. ``start`` and the handshake fill them in.
        self._control: ControlClient | None = None
        self._participant: MeshParticipant | None = None
        self._session: UserSession | None = None
        # The session that the offer for the pending connect_robot built. It outlives the
        # end of that session, which can come before the reply is read.
        self._offered: UserSession | None = None
        # The ``welcome`` that ``start`` awaits, the background tasks, and the release that
        # ``close`` runs once.
        self._welcome_future: asyncio.Future[Welcome] | None = None
        self._tasks = TaskSet(self._logger)
        self._teardown = Teardown(self._release, name=f"user-close-{config.user_id}")

        # Lifecycle flags and the event behind ``wait_closed``. ``_stop_unconfirmed`` marks a
        # session that ended without the robot confirming a stop that was due.
        self._start_called = False
        self._started = False
        self._connecting = False
        self._closed = False
        self._stop_unconfirmed = False
        self._closed_event = asyncio.Event()

    # ------------------------------------------------------------------ properties

    @property
    def session(self) -> UserSession | None:
        """The current session, from the cloud service's offer until its end, or None."""
        return self._session

    @property
    def connected(self) -> bool:
        """True from the ``welcome`` until ``close`` or the end of the control connection."""
        return (
            self._started
            and not self._closed
            and self._control is not None
            and not self._control.is_closed
        )

    @property
    def stop_unconfirmed(self) -> bool:
        """True when ``close()`` ended a session whose robot did not confirm a stop.

        A program that is interrupted learns from this what its exit code must say.
        """
        return self._stop_unconfirmed

    async def wait_closed(self) -> None:
        """Return once the control channel is closed and local teardown finishes."""
        await self._closed_event.wait()

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> None:
        """Open the control channel and complete the ``hello`` -> ``welcome`` handshake.

        A client starts once. Every later call raises ``MeshError``, also one that comes
        while the first is still under way. A start whose connection could not be opened
        leaves the client as it was, so it may be called again.
        """
        if self._start_called or self._closed:
            raise MeshError("user client was already started")
        # Set before the first await. A second start in the meantime would open a connection
        # of its own and overwrite this call's control client and welcome.
        self._start_called = True
        # Open the control connection. A failure leaves the client as it was.
        try:
            channel = await self._connect()
        except BaseException:
            self._start_called = False  # nothing was opened
            raise
        if self._closed:
            # close() ran while the connection was being opened: nobody will release it.
            await channel.close()
            raise ChannelClosed("the client was closed while it connected")
        # Wrap the connection for requests and pushes, and create the participant that runs the
        # session handshake over it.
        self._control = ControlClient(channel, on_push=self._on_push, logger=self._logger)
        self._participant = MeshParticipant(
            role=Role.USER,
            label=self._config.user_id,
            identity=self._identity,
            transport=self._transport,
            send=self._control.send,
            configure=self._configure_session,
            on_active=self._on_session_active,
            on_end=self._on_session_end,
            quiet_heartbeats=self._config.quiet_heartbeats,
            logger=self._logger,
        )
        # Create the ``welcome`` future, start reading, and watch for the loss of the connection.
        welcome = self._welcome_future = asyncio.get_running_loop().create_future()
        self._control.start()
        self._tasks.spawn(self._watch_control(), name=f"user-watch-{self._config.user_id}")
        # Introduce this operator within ``request_timeout``: ``hello`` out, ``welcome`` back. A
        # timeout or any other failure closes the client.
        try:
            await wait_for(self._introduce(), timeout=self._config.request_timeout)
        except asyncio.TimeoutError as exc:
            # The close fails a welcome that is still pending, and after a send that timed
            # out nothing awaits it. So it is abandoned first.
            abandon(welcome)
            await self.close()
            raise CloudError(
                ErrorCode.INTERNAL_ERROR.value,
                f"timed out waiting for welcome after {self._config.request_timeout} s",
            ) from exc
        except BaseException:
            # A cancellation too: the connection and its tasks must not outlive this call.
            abandon(welcome)
            await self.close()
            raise
        self._started = True

    async def _introduce(self) -> None:
        """Send ``hello`` and wait for the welcome. ``start`` puts one timeout on both."""
        assert self._control is not None
        assert self._welcome_future is not None
        await self._control.send(
            Hello(
                user_id=self._config.user_id,
                public_key=self._identity.public_key,
                token=self._config.token,
            )
        )
        await self._welcome_future

    async def close(self) -> None:
        """Disconnect any active session and release control and mesh resources.

        Safe to call more than once and from several tasks. Every caller returns when the
        release is complete, and a caller that is cancelled does not stop it.
        """
        self._closed = True
        await self._teardown()

    async def _release(self) -> None:
        """Every step runs, whatever the one before it did."""
        try:
            await self._leave_session()
        finally:
            try:
                await self._close_mesh()
            finally:
                await self._close_control()

    async def _leave_session(self) -> None:
        """End the session in order while the cloud service can still be told."""
        session = self._session
        if session is None:
            return
        # The control connection is gone, so the cloud service ends the session by itself. Only note
        # whether a stop was still owed.
        if self._control is None or self._control.is_closed:
            self._stop_unconfirmed = session.stop_owed
            return
        if not session.active and not session.closed:
            # Still in setup, so no motion command went out. The cloud service refuses
            # disconnect_robot until the session is active (docs/DESIGN.md section 4): closing
            # the control connection, which comes next, is what cancels the setup.
            return
        # Stop the robot if needed and end the session. A disconnect that fails counts as stopped
        # only when no stop was owed.
        try:
            stopped = await self.disconnect()
        except Exception as exc:
            self._logger.warning("disconnect during close failed: %s", exc)
            stopped = not session.stop_owed
        # A stop the robot did not confirm is noted for the exit code and logged.
        if not stopped:
            self._stop_unconfirmed = True
            self._logger.warning(
                "the session is closed, and the robot did not confirm the stop: "
                "it may move until its motion lease ends"
            )

    async def _close_mesh(self) -> None:
        """End the mesh session through the participant, then close any ``UserSession`` still held.

        The second step runs even when the first fails.
        """
        try:
            if self._participant is not None:
                await self._participant.close(LOCAL_CLOSE)
        finally:
            session, self._session = self._session, None
            if session is not None:
                await session.close(LOCAL_CLOSE)

    async def _close_control(self) -> None:
        """Close the control connection and the background tasks, then release ``wait_closed``.

        Each step runs, whatever the one before it did.
        """
        try:
            if self._control is not None:
                await self._control.close()
        finally:
            try:
                await self._tasks.close()
            finally:
                self._closed_event.set()

    async def __aenter__(self) -> UserClient:
        """Start the client for an ``async with`` block and return it."""
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """Close the client when the ``async with`` block ends, also after an error."""
        await self.close()

    # ------------------------------------------------------------------ requests

    async def _request(self, control: ControlClient, factory: RequestFactory, what: str) -> Message:
        """One request with the standard timeout. A missing answer is a ``CloudError``."""
        timeout = self._config.request_timeout
        try:
            return await control.request(factory, timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise CloudError(
                ErrorCode.INTERNAL_ERROR.value,
                f"the cloud service did not answer {what} within {timeout:g} s",
            ) from exc

    async def list_robots(self) -> list[RobotInfo]:
        """Request the current robot directory from the cloud service."""
        return list((await self.robot_list()).robots)

    async def robot_list(self) -> RobotList:
        """Request the robot directory: the rows that fit one reply, and how many did not."""
        control = self._require_control()
        reply = await self._request(control, lambda rid: ListRobots(req_id=rid), "list_robots")
        if not isinstance(reply, RobotList):
            raise ProtocolError(f"unexpected reply {reply.TYPE!r} to list_robots")
        return reply

    async def connect_robot(self, robot_id: str) -> UserSession:
        """Start a mesh session with ``robot_id`` and return its ``UserSession``.

        The session is active, unless it ended right after its activation: a robot can drop
        at that moment. The session then reports that end like any other.

        Cancelling this call closes the client. The cloud service abandons a half built
        session only when the user's control connection closes, so that is the one way to
        leave nothing behind on either side.
        """
        # Refuse a bad robot id, a client that is not connected, and a second session.
        # ``_connecting`` keeps a concurrent call out until this one ends.
        validate_id(robot_id, "robot id")
        control = self._require_control()
        if self._session is not None or self._connecting:
            raise CloudError(ErrorCode.USER_BUSY.value, "user already has an active session")
        self._connecting = True
        self._offered = None
        try:
            # The reply should be ``session_active``. Any other reply ends the half built session.
            reply = await self._send_connect(control, robot_id)
            if not isinstance(reply, SessionActive):
                await self._cleanup_failed_session(CloseReason.SETUP_FAILED.value)
                raise ProtocolError(f"unexpected reply {reply.TYPE!r} to connect_robot")
            # The session may have ended already: before Python 3.12 a session_closed that
            # follows the reply at once is handled first. The caller then sees it closed.
            session = self._offered
            if session is None or session.session_id != reply.session_id:
                await self._cleanup_failed_session(CloseReason.SETUP_FAILED.value)
                raise ProtocolError(f"session {reply.session_id!r} was not established locally")
            return session
        # Cancelled: close the client, so the cloud service drops the half built session too.
        except asyncio.CancelledError:
            await self.close()
            raise
        # The connect is over, whatever its result, and a new one may start.
        finally:
            self._connecting = False
            self._offered = None

    async def _send_connect(self, control: ControlClient, robot_id: str) -> Message:
        """Send ``connect_robot`` and wait up to ``connect_timeout`` for the reply.

        A timeout closes the client and raises ``CloudError``, and any other failure ends the half
        built session before it is raised again.
        """
        # The reply comes once the whole session is set up, so this request has its own timeout.
        try:
            return await control.request(
                lambda rid: ConnectRobot(req_id=rid, robot_id=robot_id),
                timeout=self._config.connect_timeout,
            )
        except asyncio.TimeoutError as exc:
            # Close the control connection so the cloud service tears down its half of setup.
            await self.close()
            raise CloudError(
                ErrorCode.SESSION_SETUP_TIMEOUT.value,
                f"timed out connecting to {robot_id} after {self._config.connect_timeout} s",
            ) from exc
        # Any other failure, such as an ``error`` reply, ends the half built session here.
        except Exception:
            await self._cleanup_failed_session(CloseReason.SETUP_FAILED.value)
            raise

    async def disconnect(self) -> bool:
        """Stop the robot if it may be moving and end the current session.

        Return False if a stop was needed and the robot did not confirm it, and also when a
        motion command of this session went out after the stop, for instance from another
        task. That answer comes first: if the request to end the session fails as well, the
        failure is logged and the result is still False. Without a session this does
        nothing and returns True.

        A robot last seen moving is asked to stop, also when it moves on its own and also
        after its loss: the link towards it may still work.
        """
        session = self._session
        if session is None:
            return True
        # Ask for a stop if this session may have moved the robot or it was last seen moving.
        stopped = True
        if session.stop_owed or session.last_seen_moving:
            try:
                stopped = await session.stop()
            except BaseException:
                # A Ctrl+C while the stop waits. If the session ended meanwhile, ``close`` no
                # longer sees it and cannot repeat the stop: the outcome must be noted here.
                if self._session is not session and (session.stop_owed or session.last_seen_moving):
                    self._stop_unconfirmed = True
                raise
        if not stopped:
            # Noted at once: the end of the session below clears ``_session``, and a Ctrl+C
            # during it would leave ``close`` nothing to learn the outcome from.
            self._stop_unconfirmed = True
        # The session ended during the stop, so there is nothing left to end.
        if self._session is not session:
            return stopped and not session.stop_owed
        # End the session with the cloud service. After an unconfirmed stop, a failure here is only
        # logged, and False stays the result.
        try:
            await self._end_session(session)
        except MeshError as exc:
            if stopped:
                raise
            self._logger.warning("ending the session failed after an unconfirmed stop: %s", exc)
        return stopped and not session.stop_owed

    async def _end_session(self, session: UserSession) -> None:
        """Tell the cloud service that the session is over, and release it here."""
        session_id = session.session_id
        # Ask the cloud service to end the session while the control connection is open.
        try:
            control = self._control
            if control is not None and not control.is_closed:
                await self._request(
                    control,
                    lambda rid: DisconnectRobot(req_id=rid, session_id=session_id),
                    "disconnect_robot",
                )
        # The cloud service may no longer know the session. That is fine when the push of its end
        # arrives within ``SESSION_END_GRACE``.
        except CloudError as exc:
            if exc.code != ErrorCode.SESSION_NOT_FOUND.value or not await _ends_soon(session):
                raise
            # The cloud service ended the session by itself before it read the request. The
            # session is over, which is what the request asked for.
            self._logger.debug("session %s had already ended: %s", session_id, exc.message)
        finally:
            # The participant's on_end hook forgets the session and closes it.
            if (
                self._participant is not None
                and self._participant.session is not None
                and self._participant.session.session_id == session_id
            ):
                await self._participant.close(CloseReason.USER_REQUESTED.value)

    # ------------------------------------------------------------------ control push & hooks

    async def _on_push(self, message: Message) -> None:
        """Look at each message from the cloud service before replies reach their requests.

        Session messages go to the participant, a ``welcome`` or an ``error`` settles a pending
        ``start``, and an ``error`` that answers no request is logged.
        """
        if self._participant is not None and await self._participant.handle(message):
            return
        welcome = self._welcome_future
        if welcome is not None and not welcome.done():
            if isinstance(message, Welcome):
                welcome.set_result(message)
                return
            if isinstance(message, Error):
                welcome.set_exception(CloudError(message.code, message.message))
                return
        if isinstance(message, Error) and message.req_id is None:
            self._logger.warning("unsolicited cloud error %s: %s", message.code, message.message)

    def _configure_session(self, mesh: MeshSession, offer: SessionOffer) -> None:
        """Build the ``UserSession`` for a ``session_offer``, with the lease length the offer names.

        It becomes the current session, and the one the pending ``connect_robot`` returns.
        """
        self._session = self._offered = UserSession(
            mesh,
            command_ttl=offer.command_ttl,
            arm_wait_timeout=self._config.arm_wait_timeout,
            stop_retry_interval=self._config.stop_retry_interval,
            stop_confirm_timeout=self._config.stop_confirm_timeout,
            clock=self._clock,
            logger=self._logger,
        )

    def _on_session_active(self, mesh: MeshSession) -> None:
        """Mark the current session active when ``session_active`` names it."""
        if self._session is not None and self._session.session_id == mesh.session_id:
            self._session.mark_active()

    async def _on_session_end(self, reason: str, detail: str) -> None:
        """Forget the current session and close it with the reason and detail of its end."""
        session, self._session = self._session, None
        if session is not None:
            await session.close(reason, detail)

    async def _watch_control(self) -> None:
        """Wait until the control connection closes.

        Then fail a ``welcome`` that is still awaited, end any session with the reason
        ``control_lost``, and release ``wait_closed``.
        """
        assert self._control is not None
        assert self._participant is not None  # start() creates it before it starts this task
        await self._control.wait_closed()
        welcome = self._welcome_future
        if welcome is not None and not welcome.done():
            welcome.set_exception(ChannelClosed("control channel closed before welcome"))
        # The participant's on_end hook forgets the session and closes it with this reason.
        await self._participant.close(CONTROL_LOST_REASON)
        self._closed_event.set()

    async def _cleanup_failed_session(self, reason: str) -> None:
        """End the session of a failed ``connect_robot`` with ``reason``.

        A ``UserSession`` still held afterwards belongs to no request and is closed as well.
        """
        assert self._participant is not None  # connect_robot needs a started client
        await self._participant.close(reason)
        # The on_end hook closed the session that this close ended. A session the cloud
        # service offered right after that close belongs to no request, so it ends as well.
        session, self._session = self._session, None
        if session is not None:
            await session.close(reason)

    def _require_control(self) -> ControlClient:
        """Return the control client, or raise ``ChannelClosed`` if not connected."""
        if not self.connected or self._control is None:
            raise ChannelClosed("control channel is not connected")
        return self._control


async def _ends_soon(session: UserSession) -> bool:
    """True if ``session`` has closed, or closes within ``SESSION_END_GRACE``."""
    if not session.closed:
        with contextlib.suppress(asyncio.TimeoutError):
            await wait_for(session.wait_closed(), SESSION_END_GRACE)
    return session.closed
