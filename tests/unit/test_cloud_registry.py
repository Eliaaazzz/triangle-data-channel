"""Robot registry rules, driven by a fake clock."""

from __future__ import annotations

import pytest

from cloud_service.registry import STATUS_OFFLINE, STATUS_ONLINE, RobotRegistry
from common.errors import CloudError, ErrorCode

TIMEOUT = 3.0
RETENTION = 30.0


class Clock:
    """A fake clock whose time moves only when the test changes ``now``."""

    def __init__(self) -> None:
        """Start the fake time at 100 seconds."""
        self.now = 100.0

    def __call__(self) -> float:
        """The current fake time, in seconds."""
        return self.now


@pytest.fixture
def clock() -> Clock:
    """A fresh fake clock."""
    return Clock()


@pytest.fixture
def registry(clock: Clock) -> RobotRegistry:
    """A registry that reads the fake clock and uses the heartbeat timeout and the offline retention
    defined at the top of this file.
    """
    return RobotRegistry(heartbeat_timeout=TIMEOUT, offline_retention=RETENTION, clock=clock)


def code_of(error: pytest.ExceptionInfo[CloudError]) -> str:
    """The error code of the ``CloudError`` that ``pytest.raises`` caught."""
    return error.value.code


def test_register_makes_a_robot_online_and_listed(registry: RobotRegistry) -> None:
    """Registering makes a robot online and listed, with no connection replaced and no session
    orphaned.
    """
    connection = object()
    result = registry.register("jetbot-01", "inst-a", "key-a", connection)
    assert result.replaced_connection is None
    assert result.orphaned_session is None
    assert result.record.connection is connection
    [row] = registry.list()
    assert (row.robot_id, row.status, row.busy, row.operator) == (
        "jetbot-01",
        STATUS_ONLINE,
        False,
        None,
    )


def test_a_second_live_robot_with_the_same_id_is_refused(registry: RobotRegistry) -> None:
    """A second robot that claims the id of a live robot is refused, and the first robot keeps its
    record.
    """
    first = object()
    registry.register("jetbot-01", "inst-a", "key-a", first)
    with pytest.raises(CloudError) as error:
        registry.register("jetbot-01", "inst-b", "key-b", object())
    assert code_of(error) == ErrorCode.DUPLICATE_ROBOT_ID.value
    record = registry.get("jetbot-01")
    assert record is not None
    assert record.connection is first  # the first robot is untouched
    assert record.public_key == "key-a"


def test_the_same_process_may_register_again_and_replaces_its_connection(
    registry: RobotRegistry,
) -> None:
    """The same process may register again.

    Its new connection replaces the old one, and the session of the old connection is reported as
    orphaned.
    """
    old, new = object(), object()
    registry.register("jetbot-01", "inst-a", "key-a", old)
    registry.reserve("jetbot-01", "session-1", "alice")
    result = registry.register("jetbot-01", "inst-a", "key-a2", new)
    assert result.replaced_connection is old
    assert result.orphaned_session == "session-1"
    assert result.record.connection is new
    assert result.record.session_id is None  # a fresh registration carries no session


def test_a_registration_again_on_the_same_connection_replaces_no_connection(
    registry: RobotRegistry,
) -> None:
    """Registering again on the same connection replaces no connection, so the caller has nothing to
    close. The session of that connection is still reported as orphaned, so it ends.
    """
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    registry.reserve("jetbot-01", "session-1", "alice")
    result = registry.register("jetbot-01", "inst-a", "key-a2", connection)
    assert result.replaced_connection is None  # the caller must not close its own connection
    assert result.orphaned_session == "session-1"  # the session still ends
    assert result.record.connection is connection
    assert result.record.public_key == "key-a2"


def test_a_new_process_takes_over_an_id_whose_owner_stopped_heartbeating(
    registry: RobotRegistry, clock: Clock
) -> None:
    """A new process takes over the id of a robot whose last heartbeat is too old, even before the
    sweep marks that robot offline.
    """
    old = object()
    registry.register("jetbot-01", "inst-a", "key-a", old)
    clock.now += TIMEOUT + 0.1  # the sweep has not run yet, the record is merely stale
    result = registry.register("jetbot-01", "inst-b", "key-b", object())
    assert result.replaced_connection is old
    assert result.record.instance_id == "inst-b"


def test_only_the_owning_connection_can_heartbeat_or_disconnect(registry: RobotRegistry) -> None:
    """Only the connection that owns a robot id can send its heartbeats or disconnect it.

    A late close of a replaced connection changes nothing.
    """
    old, new = object(), object()
    registry.register("jetbot-01", "inst-a", "key-a", old)
    registry.register("jetbot-01", "inst-a", "key-a", new)
    assert registry.heartbeat("jetbot-01", old) is False
    assert registry.disconnect("jetbot-01", old) is None  # a late close of the stale link
    assert registry.heartbeat("jetbot-01", new) is True
    record = registry.get("jetbot-01")
    assert record is not None
    assert record.online
    assert registry.heartbeat("unknown", new) is False


def test_disconnect_marks_offline_and_keeps_the_record_listed(registry: RobotRegistry) -> None:
    """Disconnecting marks a robot offline and keeps its record in the listing."""
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    record = registry.disconnect("jetbot-01", connection)
    assert record is not None
    assert not record.online
    assert record.connection is None
    assert [row.status for row in registry.list()] == [STATUS_OFFLINE]


def test_missed_heartbeats_expire_a_robot_exactly_once(
    registry: RobotRegistry, clock: Clock
) -> None:
    """A robot that misses its heartbeats expires once, and only after the timeout has passed.

    The expiry hands over its connection and its session.
    """
    # Register a robot and reserve it for a session.
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    registry.reserve("jetbot-01", "session-1", "alice")
    clock.now += TIMEOUT  # exactly at the limit is still alive
    assert registry.expire() == []
    # A moment later the robot expires, and the registry hands over its connection and session to
    # clean up.
    clock.now += 0.01
    [expired] = registry.expire()
    assert (expired.robot_id, expired.connection, expired.session_id) == (
        "jetbot-01",
        connection,
        "session-1",
    )
    # Expiring again finds nothing, and the robot is listed as offline.
    assert registry.expire() == []
    assert [row.status for row in registry.list()] == [STATUS_OFFLINE]


def test_list_and_connect_call_a_robot_offline_the_instant_its_heartbeat_expires(
    registry: RobotRegistry, clock: Clock
) -> None:
    """The listing and a reserve call a robot offline as soon as its heartbeat is too old, before
    the sweep runs. The sweep still hands over its connection and its session afterwards.
    """
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    clock.now += TIMEOUT  # exactly at the limit the robot is online, as the sweep sees it
    # At the limit the robot is still online: it is listed as online, its id cannot be taken over,
    # and it can be reserved.
    assert [row.status for row in registry.list()] == [STATUS_ONLINE]
    with pytest.raises(CloudError) as error:
        registry.register("jetbot-01", "inst-b", "key-b", object())
    assert code_of(error) == ErrorCode.DUPLICATE_ROBOT_ID.value
    registry.reserve("jetbot-01", "session-1", "alice")
    assert registry.expire() == []

    clock.now += 0.01  # past the limit, and the sweep has not run yet
    # Past the limit the listing shows the robot offline, and a reserve is refused as offline.
    assert [row.status for row in registry.list()] == [STATUS_OFFLINE]
    with pytest.raises(CloudError) as error:
        registry.reserve("jetbot-01", "session-2", "bob")
    assert code_of(error) == ErrorCode.ROBOT_OFFLINE.value
    # Asking changed nothing. The sweep still takes the robot offline and hands over the
    # connection to close and the session to end.
    [expired] = registry.expire()
    assert (expired.connection, expired.session_id) == (connection, "session-1")


def test_heartbeats_keep_a_robot_alive(registry: RobotRegistry, clock: Clock) -> None:
    """Heartbeats keep a robot alive for as long as each one arrives within the timeout."""
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    for _ in range(5):
        clock.now += TIMEOUT * 0.9
        assert registry.heartbeat("jetbot-01", connection)
        assert registry.expire() == []


def test_offline_robots_are_forgotten_after_the_retention_period(
    registry: RobotRegistry, clock: Clock
) -> None:
    """An offline robot is kept for the retention period and forgotten as soon as that period is
    exceeded.
    """
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    registry.disconnect("jetbot-01", connection)
    clock.now += RETENTION
    registry.expire()
    assert len(registry) == 1
    clock.now += 0.01
    registry.expire()
    assert len(registry) == 0
    assert registry.list() == []


def test_reserve_reports_not_found_offline_and_busy(registry: RobotRegistry, clock: Clock) -> None:
    """Reserving reports an unknown robot as not found, a reserved robot as busy, and a robot with a
    stale heartbeat as offline.
    """
    # An id that was never registered is not found.
    with pytest.raises(CloudError) as error:
        registry.reserve("ghost", "session-1", "alice")
    assert code_of(error) == ErrorCode.ROBOT_NOT_FOUND.value

    # A robot that another session reserved is busy, and the error names its operator.
    connection = object()
    registry.register("jetbot-01", "inst-a", "key-a", connection)
    registry.reserve("jetbot-01", "session-1", "alice")
    with pytest.raises(CloudError) as error:
        registry.reserve("jetbot-01", "session-2", "bob")
    assert code_of(error) == ErrorCode.ROBOT_BUSY.value
    assert "alice" in error.value.message

    # After the session releases it, a robot with a stale heartbeat is refused as offline.
    registry.release("jetbot-01", "session-1")
    clock.now += TIMEOUT + 0.1  # stale, although the sweep has not marked it yet
    with pytest.raises(CloudError) as error:
        registry.reserve("jetbot-01", "session-3", "bob")
    assert code_of(error) == ErrorCode.ROBOT_OFFLINE.value


def test_release_only_ends_the_sessions_own_reservation(registry: RobotRegistry) -> None:
    """Releasing ends only the reservation of the session that made it, and a release for a robot
    that is gone is harmless.
    """
    registry.register("jetbot-01", "inst-a", "key-a", object())
    registry.reserve("jetbot-01", "session-1", "alice")
    registry.release("jetbot-01", "session-other")
    [row] = registry.list()
    assert (row.busy, row.operator) == (True, "alice")
    registry.release("jetbot-01", "session-1")
    registry.release("unknown", "session-1")  # no error for a robot that is gone
    [row] = registry.list()
    assert (row.busy, row.operator) == (False, None)


def test_list_puts_online_robots_first_and_reports_the_heartbeat_age(
    registry: RobotRegistry, clock: Clock
) -> None:
    """The listing puts online robots first, ordered by id, and reports the age of the last
    heartbeat.
    """
    gone = object()
    registry.register("a-offline", "i1", "k1", gone)
    registry.register("z-online", "i2", "k2", object())
    registry.register("b-online", "i3", "k3", object())
    registry.disconnect("a-offline", gone)
    clock.now += 1.25
    rows = registry.list()
    assert [row.robot_id for row in rows] == ["b-online", "z-online", "a-offline"]
    assert rows[0].last_seen_age == pytest.approx(1.25)
