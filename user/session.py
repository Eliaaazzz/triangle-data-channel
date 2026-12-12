"""``UserSession``: one operator session with one robot over the pub/sub mesh.

Owns motion lease renewal (docs/DESIGN.md section 7.1), fencing epoch checks
(section 7.2), blind operator handling (section 7.4), and the six link report.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from common.config import require_positive
from common.errors import MeshError
from common.logging_utils import entity_logger
from common.mesh import MeshMessage, MeshSession
from common.participant import LOCAL_CLOSE
from common.tasks import TaskSet, Teardown, wait_for
from common.teleop import (
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    EVENT_SAFETY_STOP,
    MOTION_COMMANDS,
    REJECT_INVALID_COMMAND,
    STATE_IDLE,
    STATE_OFFLINE,
    STOP,
    Command,
    CommandError,
    RobotStatus,
    parse_command,
)
from common.topics import Role, Topic
from user.config import (
    DEFAULT_ARM_WAIT_TIMEOUT,
    DEFAULT_STOP_CONFIRM_TIMEOUT,
    DEFAULT_STOP_RETRY_INTERVAL,
)

MAX_NOTE_CHARS = 1000
RENEWAL_DIVISOR = 3.0

EVENT_MOTION_CANCELLED = "motion_cancelled"
EVENT_PEER_LOST = "peer_lost"
EVENT_PEER_RECOVERED = "peer_recovered"
EVENT_CLOSED = "closed"

CANCEL_EPOCH_CHANGED = "epoch_changed"
CANCEL_COMMAND_REJECTED = "command_rejected"
CANCEL_ROBOT_LOST = "robot_lost"
CANCEL_SESSION_CLOSED = "session_closed"
CANCEL_STATUS_STALE = "status_stale"

_ROBOT_EVENTS = frozenset({EVENT_COMMAND_EXECUTED, EVENT_COMMAND_REJECTED, EVENT_SAFETY_STOP})


class SessionNotReady(MeshError):
    """Raised when a motion command cannot be accepted in the current session state."""


@dataclass(frozen=True)
class SessionEvent:
    """An event emitted by ``UserSession`` to registered listeners."""

    kind: str
    detail: str = ""
    reason: str | None = None
    epoch: int | None = None
    command_seq: int | None = None


SessionListener = Callable[[SessionEvent], None]
DataHandler = Callable[[MeshMessage], None]
_DATA_TOPICS = frozenset({Topic.SENSOR, Topic.PROCESSED})


class UserSession:
    """Operator view of one active mesh session with a robot."""

    def __init__(
        self,
        mesh: MeshSession,
        *,
        command_ttl: float,
        arm_wait_timeout: float = DEFAULT_ARM_WAIT_TIMEOUT,
        stop_retry_interval: float = DEFAULT_STOP_RETRY_INTERVAL,
        stop_confirm_timeout: float = DEFAULT_STOP_CONFIRM_TIMEOUT,
        clock: Callable[[], float] = time.monotonic,
        logger: logging.Logger | None = None,
    ) -> None:
        """Listen on ``mesh`` for the robot's status and for lost and recovered peers.

        Raise ``ConfigError`` for a ``command_ttl`` that is zero, negative, infinite or NaN.
        """
        self.robot_id = mesh.robot_id
        self.session_id = mesh.session_id
        # Renewals are paced by this value, so a broken one must fail the session setup.
        self.command_ttl = require_positive("command_ttl", command_ttl)
        # The mesh, how long ``drive`` and ``stop`` wait for the robot, the clock and the logger.
        self._mesh = mesh
        self._arm_wait_timeout = arm_wait_timeout
        self._stop_retry_interval = stop_retry_interval
        self._stop_confirm_timeout = stop_confirm_timeout
        self._clock = clock
        self._logger = logger or entity_logger(Role.USER.value, mesh.robot_id)

        # The session is inactive until ``mark_active`` and open until ``close``.
        self._active = False
        self._closed = False
        self._close_reason: str | None = None
        self._close_detail = ""
        self._closed_event = asyncio.Event()
        # The robot's latest status: None before the first one and after a loss of the robot.
        self._robot: RobotStatus | None = None
        # When ``_robot`` arrived. Sensor data keeps the robot alive in the mesh, and only a
        # status says what its wheels do: a status older than the peer timeout counts as none.
        self._status_at = 0.0
        self._status_timeout = mesh.timings.peer_timeout
        # What the last status of the robot said. Unlike ``_robot`` it survives a loss of the
        # robot: whoever ends the session must still ask a robot last seen moving to stop.
        self._last_seen_moving = False
        # The number of the last stop command the robot reported as executed, standing still.
        self._stop_executed: int | None = None
        # Commands are numbered in the order they leave. This is the number of the last
        # motion command, and 0 before the first one.
        self._motion_sent = 0
        # Events that ``_notify_status_waiters`` sets, to wake the calls that wait for a status.
        self._status_waiters: set[asyncio.Event] = set()

        # The motion the operator wants, or None. Each clear of the intent takes a new
        # ``_intent_id``, which tells a waiting ``drive`` or a renewal task that it was replaced.
        self._intent: Command | None = None
        self._intent_id = 0
        # The number of the first command of the intent. The intent's commands, the first and
        # its renewals, have this number or a higher one, and no other command does.
        self._intent_floor = 0
        # The lease renewal task, the tasks that ``close`` releases, and the event listeners.
        self._renewal_task: asyncio.Task[Any] | None = None
        self._tasks = TaskSet(self._logger)
        self._release = Teardown(self._tasks.close, name=f"user-session-close-{mesh.session_id}")
        self._listeners: list[SessionListener] = []

        # Every status message and every lost or recovered peer reach the session here.
        mesh.on(Topic.STATUS, self._on_status)
        mesh.on_peer_lost(self._on_peer_lost)
        mesh.on_peer_recovered(self._on_peer_recovered)

    # ------------------------------------------------------------------ state properties

    @property
    def active(self) -> bool:
        """True once ``session_active`` arrived and the session has not closed."""
        return self._active and not self._closed

    @property
    def closed(self) -> bool:
        """True once ``close`` was called, for whatever reason.

        A closed session never opens again.
        """
        return self._closed

    @property
    def close_reason(self) -> str | None:
        """The reason the first ``close`` call gave, or None while the session is open."""
        return self._close_reason

    @property
    def close_detail(self) -> str:
        """The detail that came with the close reason, or an empty string."""
        return self._close_detail

    @property
    def robot(self) -> RobotStatus | None:
        """The latest status of the robot, or None if none arrived within the peer timeout."""
        return None if self._status_stale() else self._robot

    @property
    def last_seen_moving(self) -> bool:
        """True when the last status of the robot said it was moving, also after its loss."""
        return self._last_seen_moving

    @property
    def intent(self) -> Command | None:
        """The motion command the operator wants now, or None.

        ``drive`` sets it, and a stop, a later ``drive`` or a cancellation, such as a new epoch or a
        lost robot, clears it.
        """
        return self._intent

    @property
    def stop_owed(self) -> bool:
        """True while the robot may be moving on an order of this session.

        That is the case from the moment a motion command goes out until the robot reports
        a later stop command as executed. A stop that was sent and never confirmed leaves it
        true, so whoever ends the session knows that one more stop is due.
        """
        if self._intent is not None:
            return True
        return self._motion_sent > (self._stop_executed or 0)

    # ------------------------------------------------------------------ lifecycle

    def mark_active(self) -> None:
        """Mark the session active when the cloud sends ``session_active``."""
        if not self._closed:
            self._active = True

    async def close(self, reason: str = LOCAL_CLOSE, detail: str = "") -> None:
        """Close the session, cancel any motion intent, and release its tasks.

        The first call decides the reason. Every caller returns once the tasks have ended,
        and a caller that is cancelled does not stop the release.
        """
        if not self._closed:
            self._closed = True
            self._active = False
            self._close_reason = reason
            self._close_detail = detail
            self._cancel_intent(CANCEL_SESSION_CLOSED)
            self._closed_event.set()
            self._notify_status_waiters()
            self._emit(SessionEvent(kind=EVENT_CLOSED, detail=detail, reason=reason))
        await self._release()

    async def wait_closed(self) -> str:
        """Wait until the session closes and return the close reason."""
        await self._closed_event.wait()
        return self._close_reason or ""

    def add_listener(self, listener: SessionListener) -> None:
        """Register a callback invoked synchronously for each ``SessionEvent``."""
        self._listeners.append(listener)

    def on_data(self, topic: Topic, handler: DataHandler) -> None:
        """Hand every ``sensor`` or ``processed`` message to ``handler``.

        The mesh logs each received message either way. This is the hook for programs that
        use the client as a library and want the values themselves.
        """
        if topic not in _DATA_TOPICS:
            raise ValueError(f"{topic.value} is not a data topic the user receives")
        self._mesh.on(topic, handler)

    # ------------------------------------------------------------------ commands and notes

    async def drive(self, name: str, speed: float | None = None) -> None:
        """Validate, wait for the robot, publish a motion command, and start lease renewal.

        The command goes out once a recent status of the robot says that it is armed and that
        it hears this operator. A command to a robot that cannot hear it would be lost.

        The latest request wins. A call ends the motion of an earlier one at once. A
        ``stop()`` or another ``drive()`` that arrives while this call still waits for the
        robot ends it with ``SessionNotReady``, and nothing is published. The same error
        ends a call whose motion was cancelled while the command was on its way: the
        command may have reached the robot, nothing renews it, and ``stop_owed`` stays true.
        """
        # A bad command or a session that cannot drive fails here, before the intent is touched.
        validated = _validate_motion_command(name, speed)
        self._require_ready_for_drive()
        # A new intent id for this request, before it waits: two calls that wait for the
        # robot must not share one, or the one that wakes first wins.
        self._clear_intent()
        requested_at = self._intent_id
        # Wait for a status that lets the command go out. A stop or drive that came meanwhile took a
        # new intent id, and this request gives way to it. The session must still be able to drive.
        robot = await self._wait_until_ready_to_move()
        if self._intent_id != requested_at:
            raise SessionNotReady("a later stop or drive request replaced this one")
        self._require_ready_for_drive()

        # The command names the epoch of that status. The robot rejects a command from an older
        # epoch, so a delayed one cannot restart motion.
        command = Command(name=validated.name, speed=validated.speed, epoch=robot.epoch)
        payload = command.to_payload()
        # Make the command the intent, under an intent id of its own.
        self._clear_intent()
        intent_id = self._intent_id
        self._intent = command
        # Set before the publish: the robot's answer can come back before the publish returns.
        self._intent_floor = self._mesh.last_sequence(Topic.COMMAND) + 1

        # Send the first command. ``_publish_motion`` notes that the robot may move from now on.
        try:
            await self._publish_motion(payload)
        except BaseException:
            # This request is over, so there is no motion to renew or to report.
            if self._intent_id == intent_id:
                self._clear_intent()
            raise
        if self._intent_id != intent_id or self._closed:
            # A stop, a later drive, a safety stop or a rejection by the robot, or the end of
            # the session came while the command was on its way. The caller must not take it
            # for motion.
            raise SessionNotReady("the motion was cancelled while its command was on the way")
        # Keep the motion alive: a task resends the command, marked as a renewal, until the intent
        # changes or a publish fails.
        self._renewal_task = self._tasks.spawn(
            self._renew_loop(intent_id, replace(command, renewal=True).to_payload()),
            name=f"renew-{self.session_id}",
        )

    async def stop(self) -> bool:
        """Cancel the motion intent and repeat ``stop`` until the robot confirms one.

        The confirmation is the robot's report that it executed a stop command of this call
        and stands still. An idle status proves nothing by itself: the robot may have
        published it before the motion began. Return False if the session closed, or if no
        confirmation arrived within ``stop_confirm_timeout``: the robot may still be moving
        then, for at most the rest of its motion lease.

        A ``drive()`` that is called while this call waits is a newer order. This call sends
        no further stop while that motion lasts, and the result still says whether the robot
        executed a stop of this call. ``stop_owed`` is true again.
        """
        # Clear intent before any await so renewals stop immediately.
        self._clear_intent()
        # A closed session sends nothing.
        if self._closed:
            return False
        # One deadline for all repeats. ``first`` will hold the number of this call's first stop.
        payload = Command(STOP).to_payload()
        deadline = self._clock() + self._stop_confirm_timeout
        first: int | None = None
        while not self._closed:
            # A repeat would cut short the motion of a drive() that came in the meantime. The
            # call then only waits for a report on the stops it has sent.
            if first is None or self._intent is None:
                try:
                    seq = await self._mesh.publish(Topic.COMMAND, payload)
                except MeshError as exc:
                    self._logger.debug("stop publish failed: %s", exc)
                    return False
                first = seq if first is None else first
            # Wait for the confirmation until the next repeat is due, and give up at the deadline.
            if await self._wait_for_stop_or_retry(first, deadline):
                return True
            if self._clock() >= deadline:
                return False
        return False

    async def say(self, text: str) -> None:
        """Publish a text note on the status topic for the Player to receive."""
        if not isinstance(text, str):
            raise ValueError("note text must be a string")
        cleaned = text.strip()
        if not cleaned:
            raise ValueError("note text must be non empty")
        if len(cleaned) > MAX_NOTE_CHARS:
            raise ValueError(f"note text exceeds {MAX_NOTE_CHARS} characters")
        if self._closed:
            raise SessionNotReady("session is closed")
        await self._mesh.publish_status(note=cleaned)

    def links(self) -> dict[str, bool]:
        """Visibility of the six directed mesh links as seen from peer heartbeats."""
        return {
            "robot->user": self._mesh.peer_alive(Role.ROBOT),
            "user->robot": Role.USER.value in self._mesh.peer_hears(Role.ROBOT),
            "player->user": self._mesh.peer_alive(Role.PLAYER),
            "user->player": Role.USER.value in self._mesh.peer_hears(Role.PLAYER),
            "robot->player": Role.ROBOT.value in self._mesh.peer_hears(Role.PLAYER),
            "player->robot": Role.PLAYER.value in self._mesh.peer_hears(Role.ROBOT),
        }

    # ------------------------------------------------------------------ mesh handlers

    def _on_status(self, message: MeshMessage) -> None:
        """Act on a status message if the robot sent it.

        Keep it, note a stop it confirms, wake the waiters, pass its event to the listeners and
        check the intent.
        """
        # Only the robot's status says what the wheels do. Status from the Player is ignored here.
        if message.sender is not Role.ROBOT:
            return
        status = RobotStatus.from_payload(message.payload)
        if status is None or status.state == STATE_OFFLINE:
            # A goodbye has its own state, offline, in place of the robot's. It tells nothing
            # about the wheels, and the loss of the robot has already cleared what it said.
            return
        # Keep the status, its arrival time and whether it says the robot moves. ``robot`` and the
        # renewals judge the status's age by that time.
        self._robot = status
        self._status_at = self._clock()
        self._last_seen_moving = status.moving
        # Only the robot's report that it executed a stop command and stands idle confirms a stop.
        # Its command number tells which stop it was.
        if (
            status.event == EVENT_COMMAND_EXECUTED
            and status.command == STOP
            and status.state == STATE_IDLE
            and status.command_seq is not None
        ):
            self._stop_executed = status.command_seq
        # Wake the calls that wait for a status, then pass the robot's events to the listeners.
        self._notify_status_waiters()
        if status.event in _ROBOT_EVENTS:
            self._emit(
                SessionEvent(
                    kind=status.event,
                    detail=status.command or "",
                    reason=status.reason,
                    epoch=status.epoch,
                    command_seq=status.command_seq,
                )
            )
        # Last, cancel the intent on a new epoch or a rejection of one of its commands.
        self._check_intent_against_status(status)

    def _check_intent_against_status(self, status: RobotStatus) -> None:
        """Cancel the intent when ``status`` shows that the robot will not run its commands.

        That is an epoch other than the intent's, or a rejection of one of the intent's commands.
        """
        intent = self._intent
        if intent is None:
            return
        # The robot rejects every command of another epoch. A status with a new epoch, after a
        # safety stop for example, therefore ends the intent.
        if intent.epoch != status.epoch:
            self._cancel_intent(CANCEL_EPOCH_CHANGED, epoch=status.epoch)
            return
        # A rejection counts only for a command of this intent: numbered from its first command up
        # to the last command sent.
        if (
            status.event == EVENT_COMMAND_REJECTED
            and status.command_seq is not None
            and self._intent_floor <= status.command_seq <= self._mesh.last_sequence(Topic.COMMAND)
        ):
            self._cancel_intent(
                CANCEL_COMMAND_REJECTED,
                detail=status.reason or "",
                epoch=status.epoch,
                command_seq=status.command_seq,
            )

    def _on_peer_lost(self, role: Role) -> None:
        """Tell the listeners that a peer is lost.

        For a lost robot, also forget its status, wake the status waiters and cancel the intent.
        """
        if role is Role.ROBOT:
            # What the robot said before the outage is history: it may have stopped by itself
            # and begun a new epoch. A drive after its return waits for a new status.
            self._robot = None
        self._emit(SessionEvent(kind=EVENT_PEER_LOST, detail=role.value))
        if role is Role.ROBOT:
            self._notify_status_waiters()
            self._cancel_intent(CANCEL_ROBOT_LOST)

    def _on_peer_recovered(self, role: Role) -> None:
        """Tell the listeners that a lost peer is heard again."""
        self._emit(SessionEvent(kind=EVENT_PEER_RECOVERED, detail=role.value))

    # ------------------------------------------------------------------ helpers

    def _require_ready_for_drive(self) -> None:
        """Raise ``SessionNotReady`` unless the session is active, open, and hears the robot."""
        if self._closed:
            raise SessionNotReady("session is closed")
        if not self._active:
            raise SessionNotReady("session is not active")
        if not self._mesh.peer_alive(Role.ROBOT):
            raise SessionNotReady("robot peer is lost")

    async def _wait_until_ready_to_move(self) -> RobotStatus:
        """Wait up to ``arm_wait_timeout`` for a status that lets a motion command go out.

        Return that status: a recent one of an armed robot that hears this operator.
        """
        deadline = self._clock() + self._arm_wait_timeout
        while True:
            # Return the status if it lets a motion command go out. Otherwise name what is missing.
            robot = self.robot
            if robot is None:
                problem = "no recent status from the robot"
            elif not robot.armed:
                problem = "robot did not report armed in time"
            elif Role.USER.value not in self._mesh.peer_hears(Role.ROBOT):
                problem = "the robot does not hear this operator"
            else:
                return robot
            # A closed session or a lost robot ends the wait at once.
            self._require_ready_for_drive()
            # At the deadline, report what was still missing.
            remaining = deadline - self._clock()
            if remaining <= 0:
                raise SessionNotReady(problem)
            # Sleep until a new status, a lost robot, the end of the session or the deadline.
            await self._wait_status_change(remaining)

    def _status_stale(self) -> bool:
        """True if no status of the robot arrived within the peer timeout."""
        return self._robot is None or self._clock() - self._status_at > self._status_timeout

    async def _wait_for_stop_or_retry(self, first: int, deadline: float) -> bool:
        """Wait for the robot to confirm a stop numbered ``first`` or later.

        Return True once it does, or False on a closed session, a due repeat or the deadline.
        """
        next_retry = min(self._clock() + self._stop_retry_interval, deadline)
        while True:
            if self._closed:
                return False
            if self._stop_confirmed(first):
                return True
            remaining = next_retry - self._clock()
            if remaining <= 0:
                return False
            await self._wait_status_change(remaining)

    def _stop_confirmed(self, first: int) -> bool:
        """True once the robot executed a stop that was published as number ``first`` or later."""
        return self._stop_executed is not None and self._stop_executed >= first

    async def _wait_status_change(self, timeout: float) -> bool:
        """Wait up to ``timeout`` seconds for a status of the robot, a lost robot or the end of the
        session. Return True when one of them came, False on timeout.
        """
        waiter = asyncio.Event()
        self._status_waiters.add(waiter)
        try:
            await wait_for(waiter.wait(), timeout)
            return True
        except asyncio.TimeoutError:
            return False
        finally:
            self._status_waiters.discard(waiter)

    def _notify_status_waiters(self) -> None:
        """Wake every call that waits in ``_wait_status_change``."""
        for waiter in list(self._status_waiters):
            waiter.set()

    async def _publish_motion(self, payload: dict[str, Any]) -> int:
        """Publish a motion command and note that the robot may be moving from now on."""
        # The mesh numbers a command when publish() is called. This is the number of the
        # command below, also when the call never returns.
        number = self._mesh.last_sequence(Topic.COMMAND) + 1
        try:
            seq = await self._mesh.publish(Topic.COMMAND, payload)
        except MeshError:
            raise  # refused before anything left
        except BaseException:
            # Cancelled on the way out: nobody knows whether the command left. A stop that
            # is published from now on carries a higher number and answers for it.
            self._motion_sent = max(self._motion_sent, number)
            raise
        # The command left: a stop is owed until the robot confirms one with a higher number.
        self._motion_sent = max(self._motion_sent, seq)
        return seq

    async def _renew_loop(self, intent_id: int, payload: dict[str, Any]) -> None:
        """Resend the intent's command, marked as a renewal, every ``command_ttl / 3`` to keep the
        robot's lease alive. End when the intent changes, the session closes, the status goes stale
        (which also cancels the intent) or the mesh refuses a publish.
        """
        # At three renewals per lease, the lease outlasts one lost renewal.
        interval = self.command_ttl / RENEWAL_DIVISOR
        while True:
            await asyncio.sleep(interval)
            # Every change of the intent cancels this task. These checks end it also when a
            # cancellation was lost. A lost robot clears the intent (``_on_peer_lost``), so
            # the same check covers that loss.
            if self._closed or self._intent_id != intent_id or self._intent is None:
                return
            if self._status_stale():
                # Sensor data may still arrive, and yet nothing says what the wheels do. As
                # after a loss of the robot, the renewals end, and the lease stops the wheels.
                self._cancel_intent(CANCEL_STATUS_STALE)
                return
            # A publish the mesh refuses ends the renewals, and the robot's lease then runs out.
            try:
                await self._publish_motion(payload)
            except MeshError as exc:
                self._logger.debug("motion renewal stopped: %s", exc)
                return

    def _clear_intent(self) -> None:
        """Forget the intent and cancel its renewal task.

        The new ``_intent_id`` tells a waiting ``drive`` and a late renewal that they were replaced.
        """
        self._intent_id += 1
        self._intent = None
        task, self._renewal_task = self._renewal_task, None
        if task is not None and not task.done():
            task.cancel()

    def _cancel_intent(
        self,
        reason: str,
        *,
        detail: str = "",
        epoch: int | None = None,
        command_seq: int | None = None,
    ) -> None:
        """Clear the intent and report a ``motion_cancelled`` event that names ``reason``.

        Do nothing when there is no intent.
        """
        # Without an intent there is nothing to cancel and nothing to report.
        if self._intent is None:
            return
        # Clear the intent, then tell the listeners why it ended.
        self._clear_intent()
        self._emit(
            SessionEvent(
                kind=EVENT_MOTION_CANCELLED,
                detail=detail,
                reason=reason,
                epoch=epoch,
                command_seq=command_seq,
            )
        )

    def _emit(self, event: SessionEvent) -> None:
        """Hand ``event`` to every listener.

        An exception from one listener is logged, and the others still get the event.
        """
        for listener in list(self._listeners):
            try:
                listener(event)
            except Exception:
                self._logger.exception("session listener failed for %s", event.kind)


def _validate_motion_command(name: str, speed: float | None) -> Command:
    """Return ``name`` and ``speed`` as a ``Command`` without an epoch, once both are valid.

    Raise ``CommandError`` for a name that is no motion command, or a speed that is not a number in
    (0, 1].
    """
    if not isinstance(name, str) or name not in MOTION_COMMANDS:
        raise CommandError(
            REJECT_INVALID_COMMAND,
            f"motion command must be one of {MOTION_COMMANDS}, got {name!r}",
        )
    payload: dict[str, Any] = {"command": name}
    if speed is not None:
        payload["speed"] = speed
    return parse_command(payload)
