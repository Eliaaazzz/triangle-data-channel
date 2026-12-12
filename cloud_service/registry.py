"""Robot registry: who is registered, who is online, who is in a session.

Pure logic with an injected clock and no I/O, so every rule here is unit tested without a
network. ``connection`` is an opaque handle owned by the server. The registry only compares
it by identity, which is how it tells a robot's current connection from a stale one.

Reference: docs/DESIGN.md sections 3.2 and 8.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

from common.errors import CloudError, ErrorCode
from common.protocol import RobotInfo

STATUS_ONLINE = "online"
STATUS_OFFLINE = "offline"


@dataclass
class RobotRecord:
    """Everything the cloud service knows about one robot id."""

    robot_id: str
    instance_id: str
    public_key: str
    connection: object | None
    last_heartbeat: float
    # False once the connection closed or the sweep took the robot offline. Whether the robot
    # is online right now also depends on its last heartbeat: see ``RobotRegistry._is_online``.
    online: bool = True
    offline_since: float | None = None
    session_id: str | None = None
    operator: str | None = None


@dataclass(frozen=True)
class Registration:
    """Result of a successful ``register``."""

    record: RobotRecord
    # The connection this registration replaced, if any. The server closes it.
    replaced_connection: object | None = None
    # The session that belonged to the replaced connection, if any. The server closes it.
    orphaned_session: str | None = None


@dataclass(frozen=True)
class ExpiredRobot:
    """A robot whose heartbeats stopped, as reported by ``RobotRegistry.expire``."""

    robot_id: str
    connection: object | None
    session_id: str | None


class RobotRegistry:
    """See the module docstring. All methods are synchronous and never block."""

    def __init__(
        self,
        *,
        heartbeat_timeout: float,
        offline_retention: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Start with no robots.

        ``heartbeat_timeout`` decides when a silent robot counts as offline, and
        ``offline_retention`` how long an offline robot stays known.
        """
        self._heartbeat_timeout = heartbeat_timeout
        self._offline_retention = offline_retention
        self._clock = clock
        self._robots: dict[str, RobotRecord] = {}

    def __len__(self) -> int:
        """The number of known robots, offline ones included."""
        return len(self._robots)

    def get(self, robot_id: str) -> RobotRecord | None:
        """The record of ``robot_id``, or None if the registry does not know it."""
        return self._robots.get(robot_id)

    # ------------------------------------------------------------------ registration

    def register(
        self, robot_id: str, instance_id: str, public_key: str, connection: object
    ) -> Registration:
        """Register a robot, or raise ``CloudError(DUPLICATE_ROBOT_ID)``.

        Assumption: a robot id belongs to one process at a time. The ``instance_id`` tells a
        reconnect of the same process (allowed, it replaces the stale connection) from a
        second robot that claims the same id (refused while the first one is alive).
        """
        now = self._clock()
        existing = self._robots.get(robot_id)
        replaced: object | None = None
        orphaned: str | None = None
        # A live robot with another instance id holds the id. A reconnect of the same process, or
        # any robot once the old one is offline, takes it over.
        if existing is not None:
            if self._is_online(existing, now) and existing.instance_id != instance_id:
                raise CloudError(
                    ErrorCode.DUPLICATE_ROBOT_ID,
                    f"robot id {robot_id!r} is already registered by a live robot",
                )
            # Hand the old connection and its session to the server, which closes them.
            if existing.connection is not connection:
                replaced = existing.connection
            orphaned = existing.session_id
        # A fresh record: online and idle, with its heartbeat clock starting now.
        record = RobotRecord(
            robot_id=robot_id,
            instance_id=instance_id,
            public_key=public_key,
            connection=connection,
            last_heartbeat=now,
        )
        self._robots[robot_id] = record
        return Registration(record=record, replaced_connection=replaced, orphaned_session=orphaned)

    def heartbeat(self, robot_id: str, connection: object) -> bool:
        """Record a heartbeat. Return False if ``connection`` no longer owns the robot id."""
        record = self._owned(robot_id, connection)
        if record is None:
            return False
        record.last_heartbeat = self._clock()
        return True

    def disconnect(self, robot_id: str, connection: object) -> RobotRecord | None:
        """Mark the robot offline because ``connection`` closed.

        Return the record if it changed. A stale connection that was already replaced owns
        nothing, so its late close cannot remove the new registration.
        """
        record = self._owned(robot_id, connection)
        if record is None:
            return None
        self._mark_offline(record)
        return record

    def expire(self) -> list[ExpiredRobot]:
        """Take robots offline whose heartbeats stopped. Forget robots that are long gone.

        Return what the server has to clean up for each robot that just went offline: its
        connection (possibly half open) and its session.
        """
        now = self._clock()
        expired: list[ExpiredRobot] = []
        for record in list(self._robots.values()):
            if record.online and not self._is_online(record, now):
                expired.append(ExpiredRobot(record.robot_id, record.connection, record.session_id))
                self._mark_offline(record)
            elif (
                not record.online
                and record.offline_since is not None
                and now - record.offline_since > self._offline_retention
            ):
                del self._robots[record.robot_id]
        return expired

    # ------------------------------------------------------------------ sessions

    def reserve(self, robot_id: str, session_id: str, operator: str) -> RobotRecord:
        """Reserve the robot for a session, or raise the matching ``CloudError``.

        Synchronous on purpose: the check and the reservation happen with no ``await``
        between them, so two concurrent connects cannot both succeed.
        """
        record = self._robots.get(robot_id)
        if record is None:
            raise CloudError(ErrorCode.ROBOT_NOT_FOUND, f"no robot is registered as {robot_id!r}")
        if not self._is_online(record, self._clock()):
            raise CloudError(ErrorCode.ROBOT_OFFLINE, f"robot {robot_id!r} is offline")
        if record.session_id is not None:
            raise CloudError(
                ErrorCode.ROBOT_BUSY,
                f"robot {robot_id!r} is already operated by {record.operator!r}",
            )
        record.session_id = session_id
        record.operator = operator
        return record

    def release(self, robot_id: str, session_id: str) -> None:
        """End a reservation. A session can only release its own."""
        record = self._robots.get(robot_id)
        if record is not None and record.session_id == session_id:
            record.session_id = None
            record.operator = None

    # ------------------------------------------------------------------ listing

    def list(self) -> list[RobotInfo]:
        """Every known robot, online first, then by id.

        Assumption: the robot list that the brief asks for also covers a robot that went
        offline less than ``offline_retention`` seconds ago (30 by default). Its row says
        ``offline``, which matches the ``ROBOT_OFFLINE`` answer to a connect, so the operator
        can tell a robot that just dropped from one that never existed. After that time the
        registry forgets the robot, and a connect gets ``ROBOT_NOT_FOUND``.
        """
        now = self._clock()
        rows = [
            RobotInfo(
                robot_id=record.robot_id,
                status=STATUS_ONLINE if self._is_online(record, now) else STATUS_OFFLINE,
                busy=record.session_id is not None,
                operator=record.operator,
                last_seen_age=round(max(now - record.last_heartbeat, 0.0), 3),
            )
            for record in self._robots.values()
        ]
        return sorted(rows, key=lambda row: (row.status != STATUS_ONLINE, row.robot_id))

    # ------------------------------------------------------------------ helpers

    def _is_online(self, record: RobotRecord, now: float) -> bool:
        """Whether the robot is online at ``now``.

        ``list``, ``reserve``, ``register`` and ``expire`` all decide by this rule, so they
        agree at every instant. A robot whose heartbeats stopped is offline once its last
        heartbeat is older than ``heartbeat_timeout``, also before the sweep has run. Asking
        changes nothing: the sweep (``expire``) still marks the record offline and hands over
        its connection and session for cleanup.
        """
        return record.online and now - record.last_heartbeat <= self._heartbeat_timeout

    def _owned(self, robot_id: str, connection: object) -> RobotRecord | None:
        """The record of ``robot_id`` if ``connection`` is the one it registered on, else None."""
        record = self._robots.get(robot_id)
        if record is None or record.connection is not connection:
            return None
        return record

    def _mark_offline(self, record: RobotRecord) -> None:
        """Mark the robot offline as of now and forget its connection.

        The reservation is left for its session to release.
        """
        record.online = False
        record.connection = None
        record.offline_since = self._clock()
