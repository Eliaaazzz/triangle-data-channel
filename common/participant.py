"""``MeshParticipant``: the entity side of the session handshake.

Robot, User and Player all run the same four steps, driven by control plane messages:

1. ``session_offer``: start a pub/sub server whose allowlist is the two peer keys, report
   its endpoint with ``session_ready``, and dial any peer whose endpoint is already known.
2. ``session_peers``: dial the remaining peers.
3. When the mesh is verified end to end, report ``mesh_ready``. A peer lost from then until
   ``session_active`` is reported with ``session_failed``.
4. ``session_active`` arms the member. ``session_closed`` tears the session down.

Each entity plugs in its own behavior through three hooks and otherwise shares this code.

Assumption: in "user and robot are also directed to spawn up pub/sub server" (the brief),
"spawn up" means start. The Robot and the User each start theirs inside their own running
process when the offer arrives, so a message reaches the code that handles it with no extra
hop. Only the cloud side starts a new process, the Player, so the Cloud Service never
carries topic data and a Player crash ends only its own session.

Reference: docs/DESIGN.md section 4.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from common.errors import ChannelClosed
from common.logging_utils import entity_logger
from common.mesh import MeshSession, MeshTimings
from common.protocol import (
    MeshReady,
    Message,
    PeerDescriptor,
    SessionActive,
    SessionClosed,
    SessionFailed,
    SessionOffer,
    SessionPeers,
    SessionReady,
)
from common.pubsub.base import NodeIdentity, Transport
from common.tasks import Teardown
from common.topics import Role

Send = Callable[[Message], Awaitable[None]]
# configure(session, offer): register topic handlers before the node starts.
ConfigureHook = Callable[[MeshSession, SessionOffer], None]
# on_active(session): the cloud declared the session active.
ActiveHook = Callable[[MeshSession], "Awaitable[None] | None"]
# on_end(reason, detail): the session is over. Runs before the node closes, so it must be quick.
# It runs exactly once for every session that ``configure`` saw, including sessions that
# fail during setup, so an entity can undo there whatever it set up in ``configure``.
EndHook = Callable[[str, str], "Awaitable[None] | None"]

LOCAL_CLOSE = "local_close"
SETUP_FAILED = "setup_failed"


class MeshParticipant:
    """Holds at most one mesh session and walks it through the handshake."""

    def __init__(
        self,
        *,
        role: Role,
        label: str,
        identity: NodeIdentity,
        transport: Transport,
        send: Send,
        configure: ConfigureHook | None = None,
        on_active: ActiveHook | None = None,
        on_end: EndHook | None = None,
        quiet_heartbeats: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        self._role = role
        self._label = label
        self._identity = identity
        self._transport = transport
        self._send = send
        self._configure = configure
        self._on_active = on_active
        self._on_end = on_end
        self._quiet_heartbeats = quiet_heartbeats
        self._logger = logger or entity_logger(role.value, label)
        self._session: MeshSession | None = None
        # The teardown of the current session, from its first request to its completion.
        self._ending: Teardown | None = None
        self._ready_task: asyncio.Task[None] | None = None
        self._notices: set[asyncio.Task[None]] = set()
        self._ready_reported = False
        # The first peer lost after the mesh became ready and before mesh_ready left.
        self._lost_before_report: Role | None = None
        self._active = False

    @property
    def session(self) -> MeshSession | None:
        return self._session

    @property
    def active(self) -> bool:
        """True between ``session_active`` and the end of the session."""
        return self._session is not None and self._active

    async def handle(self, message: Message) -> bool:
        """Process a session message. Return False if the message is not one."""
        if isinstance(message, SessionOffer):
            await self._on_offer(message)
        elif isinstance(message, SessionPeers):
            await self._on_peers(message)
        elif isinstance(message, SessionActive):
            await self._on_session_active(message)
        elif isinstance(message, SessionClosed):
            await self._on_session_closed(message)
        else:
            return False
        return True

    async def close(self, reason: str = LOCAL_CLOSE, detail: str = "") -> None:
        """End the current session from this side, for example when the control link drops.

        Returns once the session's resources are released, also when somebody else is
        already ending it.
        """
        await self._end_session(reason, detail)

    # ------------------------------------------------------------------ handshake steps

    async def _on_offer(self, offer: SessionOffer) -> None:
        if self._session is not None or self._ending is not None:
            await self._send(
                SessionFailed(session_id=offer.session_id, reason="member already has a session")
            )
            return
        try:
            if offer.role != self._role.value:
                raise ValueError(f"offer is for role {offer.role!r}")
            peers = {Role(name): descriptor for name, descriptor in offer.peers.items()}
            session = self._new_session(offer, peers)
        except ValueError as exc:
            await self._send(SessionFailed(session_id=offer.session_id, reason=str(exc)))
            return

        self._session = session
        self._ready_reported = False
        self._lost_before_report = None
        self._active = False
        try:
            if self._configure is not None:
                self._configure(session, offer)
            session.on_peer_lost(self._on_peer_lost)
            endpoint = await session.start()
            self._logger.info(
                "session %s: pub/sub server listening on %s", offer.session_id, endpoint
            )
            await self._send(SessionReady(session_id=offer.session_id, endpoint=endpoint))
            if self._session is session:
                await self._dial(session, peers)
        except ChannelClosed:
            await self._end_session(SETUP_FAILED, "control channel closed")
            raise
        except Exception as exc:
            if self._ended_meanwhile(session, exc):
                return
            self._logger.exception("session %s: could not start", offer.session_id)
            reason = f"{type(exc).__name__}: {exc}"
            await self._end_session(SETUP_FAILED, reason)
            await self._send(SessionFailed(session_id=offer.session_id, reason=reason))
            return
        if self._session is not session:
            return  # close() ended the session while this offer was still being answered
        self._ready_task = asyncio.create_task(
            self._report_ready(session), name=f"{self._role.value}-report-ready"
        )

    async def _on_peers(self, message: SessionPeers) -> None:
        session = self._current(message.session_id)
        if session is None:
            return
        # Dialling talks to the pub/sub node only, so no error here comes from the control
        # channel: ChannelClosed can only leave this method from the report below.
        try:
            peers = {Role(name): descriptor for name, descriptor in message.peers.items()}
            await self._dial(session, peers)
        except Exception as exc:
            if self._ended_meanwhile(session, exc):
                return
            self._logger.exception("session %s: could not dial peers", message.session_id)
            reason = f"{type(exc).__name__}: {exc}"
            await self._end_session(SETUP_FAILED, reason)
            await self._send(SessionFailed(session_id=message.session_id, reason=reason))

    async def _on_session_active(self, message: SessionActive) -> None:
        session = self._current(message.session_id)
        if session is None:
            return
        # The cloud service decides when a session is active. A member that withdrew its
        # readiness a moment ago activates all the same. If the withdrawal arrived first,
        # the cloud service closes the session. If it arrived second, this is the state of
        # a link that dropped right after activation, which every entity handles.
        self._active = True
        self._logger.info("session %s: active", message.session_id)
        await _maybe_await(self._on_active, session)

    async def _on_session_closed(self, message: SessionClosed) -> None:
        if self._current(message.session_id) is None:
            return
        await self._end_session(message.reason, message.detail)

    # ------------------------------------------------------------------ helpers

    def _current(self, session_id: str) -> MeshSession | None:
        """The session if ``session_id`` names it. Messages for other sessions are ignored."""
        session = self._session
        if session is None or session.session_id != session_id:
            self._logger.debug("ignoring a message for session %s", session_id)
            return None
        return session

    def _ended_meanwhile(self, session: MeshSession, error: Exception) -> bool:
        """True if ``session`` is no longer the current one, so its failure needs no report.

        A close that ran while a setup step was awaiting released the node, and the step
        fails because of it. Whoever closed ended the session on purpose and expects nothing
        more on the control channel.
        """
        if self._session is session:
            return False
        self._logger.debug(
            "session %s: a setup step failed after the session ended: %s: %s",
            session.session_id,
            type(error).__name__,
            error,
        )
        return True

    def _new_session(self, offer: SessionOffer, peers: dict[Role, PeerDescriptor]) -> MeshSession:
        """Build the mesh session an offer describes. ValueError if its values cannot work."""
        return MeshSession(
            role=self._role,
            robot_id=offer.robot_id,
            session_id=offer.session_id,
            node=self._transport.create_node(self._identity),
            peers={role: descriptor.public_key for role, descriptor in peers.items()},
            timings=MeshTimings(
                status_interval=offer.status_interval,
                handshake_interval=offer.handshake_interval,
                peer_timeout=offer.peer_timeout,
            ),
            label=self._label,
            quiet_heartbeats=self._quiet_heartbeats,
        )

    async def _dial(self, session: MeshSession, peers: dict[Role, PeerDescriptor]) -> None:
        for role, descriptor in peers.items():
            if descriptor.endpoint is not None:
                await session.connect_peer(role, descriptor.endpoint)

    async def _report_ready(self, session: MeshSession) -> None:
        # ``session`` is still the current session when the wait ends: the step that discards
        # it also cancels this task, and a cancelled task never returns from the wait.
        await session.wait_ready()
        lost = self._lost_before_report
        if lost is not None:
            # A peer dropped after the mesh became ready and before this report could leave.
            await self._send(_lost_notice(session, lost))
            return
        self._ready_reported = True
        await self._send(MeshReady(session_id=session.session_id))

    def _on_peer_lost(self, role: Role) -> None:
        # Readiness reported to the cloud is withdrawn if a peer drops before activation
        # (docs/DESIGN.md section 4.4). A loss before the mesh is ready only delays readiness.
        session = self._session
        if session is None or self._active or not session.ready:
            return
        if not self._ready_reported:
            # The report has not left yet. It says session_failed in place of mesh_ready.
            if self._lost_before_report is None:
                self._lost_before_report = role
            return
        notice = _lost_notice(session, role)
        task = asyncio.create_task(self._send_quietly(notice), name="withdraw-readiness")
        self._notices.add(task)
        task.add_done_callback(self._notices.discard)

    async def _send_quietly(self, message: Message) -> None:
        with contextlib.suppress(ChannelClosed):
            await self._send(message)

    async def _end_session(self, reason: str, detail: str) -> None:
        """End the session, once. The first caller's reason is the one the hook sees.

        The control reader, a watcher of the control connection and the owner's ``close()``
        can all ask at the same moment. They wait for the same teardown, and a caller that
        is cancelled does not interrupt it.
        """
        ending = self._ending
        if ending is None:
            session = self._session
            if session is None:
                return
            ending = self._ending = Teardown(
                functools.partial(self._end, session, reason, detail),
                name=f"{self._role.value}-session-end",
            )
        await ending()

    async def _end(self, session: MeshSession, reason: str, detail: str) -> None:
        self._logger.info("session ended: %s%s", reason, f" ({detail})" if detail else "")
        try:
            await _maybe_await(self._on_end, reason, detail)
        finally:
            try:
                await self._discard_session(session)
            finally:
                self._ending = None

    async def _discard_session(self, session: MeshSession) -> None:
        """Release ``session``, the current one. No offer is taken while a session ends."""
        self._session = None
        self._active = False
        self._ready_reported = False
        self._lost_before_report = None
        ready_task, self._ready_task = self._ready_task, None
        # Nothing of a session runs, or writes to the cloud service, once it has ended: the
        # task that reports readiness, and a notice that withdraws it.
        pending = [task for task in (ready_task, *self._notices) if task is not None]
        try:
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        finally:
            await session.close()


def _lost_notice(session: MeshSession, role: Role) -> SessionFailed:
    return SessionFailed(
        session_id=session.session_id, reason=f"lost {role.value} before activation"
    )


async def _maybe_await(hook: Callable[..., Any] | None, *args: Any) -> None:
    if hook is None:
        return
    result = hook(*args)
    if inspect.isawaitable(result):
        await result
