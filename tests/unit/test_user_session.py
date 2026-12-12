"""Unit tests for ``user.session.UserSession`` safety rules and events."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass

import pytest

from common.errors import ChannelClosed, ConfigError
from common.mesh import MeshMessage, MeshTimings
from common.protocol import ConnectRobot, Hello, Welcome
from common.teleop import (
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    EVENT_SAFETY_STOP,
    STOP,
    CommandError,
    robot_status_fields,
)
from common.topics import Role, Topic
from tests.harness import CloudEnd, HarnessSession, MemberHarness
from tests.helpers import FAST, QUICK_LOSS, ROBOT_ID, eventually
from user.client import UserClient
from user.config import UserConfig
from user.session import (
    CANCEL_COMMAND_REJECTED,
    CANCEL_EPOCH_CHANGED,
    CANCEL_ROBOT_LOST,
    EVENT_MOTION_CANCELLED,
    EVENT_PEER_LOST,
    EVENT_PEER_RECOVERED,
    MAX_NOTE_CHARS,
    SessionEvent,
    SessionNotReady,
    UserSession,
)

# For a wait that a test expects to end by itself. A slow machine must not turn it into a
# failure, so it is long. A test that wants a timeout to expire passes its own short value.
PATIENT = 10.0
# How long a stop waits in a test that counts the repeats of a stop nobody confirms. It
# leaves room for many repeats, so a machine that pauses for a moment still sends two.
UNANSWERED = 0.5


@dataclass
class _RobotState:
    moving: bool = False
    armed: bool = True
    epoch: int = 1
    command: str = "stop"
    left: float = 0.0
    right: float = 0.0

    def fields(self) -> dict[str, object]:
        return robot_status_fields(
            moving=self.moving,
            armed=self.armed,
            epoch=self.epoch,
            command=self.command,
            left=self.left,
            right=self.right,
        )


async def _open_active_session(
    *,
    command_ttl: float = 0.15,
    timings: MeshTimings = FAST,
    arm_wait_timeout: float = PATIENT,
    stop_retry_interval: float = 0.03,
    stop_confirm_timeout: float = PATIENT,
    armed: bool = True,
    epoch: int = 1,
) -> tuple[MemberHarness, UserClient, CloudEnd, HarnessSession, UserSession, _RobotState]:
    harness = MemberHarness(Role.USER, command_ttl=command_ttl, timings=timings)
    config = UserConfig(
        user_id="alice",
        request_timeout=PATIENT,
        connect_timeout=PATIENT,
        arm_wait_timeout=arm_wait_timeout,
        stop_retry_interval=stop_retry_interval,
        stop_confirm_timeout=stop_confirm_timeout,
    )
    client = UserClient(config, transport=harness.transport, connect=harness.connect)
    start_task = asyncio.create_task(client.start())
    cloud = await harness.accept()
    hello = await cloud.expect(Hello)
    await cloud.send(Welcome(user_id=hello.user_id))
    await start_task

    connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
    req = await cloud.expect(ConnectRobot)
    harness_session = await harness.open_session(
        cloud, public_key=hello.public_key, req_id=req.req_id
    )
    user_session = await connect_task

    state = _RobotState(armed=armed, epoch=epoch)
    harness_session.robot.set_status_provider(state.fields)
    await harness_session.robot.publish_status()
    await eventually(lambda: user_session.robot is not None)
    return harness, client, cloud, harness_session, user_session, state


def _stops(hs: HarnessSession) -> list[MeshMessage]:
    """The stop commands the scripted robot has received."""
    received = hs.inbox[Role.ROBOT].messages
    return [m for m in received if m.topic is Topic.COMMAND and m.payload == {"command": "stop"}]


async def test_drive_sends_initial_command_and_renews_at_one_third_ttl() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.15, epoch=3)
    try:
        await session.drive("forward")
        await eventually(
            lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= 3,
            what="initial command plus two renewals",
        )
        received = hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)
        assert received[0] == {"command": "forward", "epoch": 3}
        # A renewal says so: the robot accepts one only while it runs the motion.
        assert received[1:3] == [{"command": "forward", "epoch": 3, "renewal": True}] * 2
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_drive_with_speed_and_validation_errors() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.3, epoch=2)
    try:
        with pytest.raises(CommandError):
            await session.drive("spin")
        with pytest.raises(CommandError):
            await session.drive("stop")
        with pytest.raises(CommandError):
            await session.drive("forward", speed=0.0)
        with pytest.raises(CommandError):
            await session.drive("forward", speed=1.1)
        with pytest.raises(CommandError):
            await session.drive("forward", speed=-0.2)
        with pytest.raises(CommandError):
            await session.drive("forward", speed=float("nan"))
        assert hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) == []

        await session.drive("left", speed=0.5)
        await eventually(lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= 1)
        assert hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)[0] == {
            "command": "left",
            "speed": 0.5,
            "epoch": 2,
        }
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_drive_fails_if_robot_never_reports_armed() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        arm_wait_timeout=0.08, armed=False
    )
    try:
        with pytest.raises(SessionNotReady):
            await session.drive("forward")
        assert hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) == []
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_changing_direction_replaces_intent_renewals() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.12, epoch=4)
    try:
        events: list[SessionEvent] = []
        session.add_listener(events.append)

        await session.drive("forward")
        await eventually(lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= 1)

        await session.drive("right", speed=0.6)
        count_after_switch = len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND))
        await eventually(
            lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= count_after_switch + 2
        )
        later = hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)[count_after_switch:]
        right = {"command": "right", "speed": 0.6, "epoch": 4}
        assert all(p in (right, right | {"renewal": True}) for p in later)
        assert not any(e.kind == EVENT_MOTION_CANCELLED for e in events)
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_stop_clears_intent_and_confirms_idle() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(command_ttl=0.12)
    try:
        await session.drive("forward")
        state.moving = True
        await hs.robot.publish_status()
        await eventually(lambda: session.robot is not None and session.robot.moving)

        stop_task = asyncio.create_task(session.stop())
        await eventually(
            lambda: any(
                p == {"command": "stop"} for p in hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)
            )
        )
        assert session.intent is None

        state.moving = False
        await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=_stops(hs)[-1].seq)
        assert await stop_task is True

        # Ensure no motion renewals arrive after stop.
        snapshot = len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND))
        await asyncio.sleep(0.1)
        assert len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) == snapshot
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_an_idle_status_from_before_the_motion_does_not_confirm_a_stop() -> None:
    # The robot reported idle, then began to move. That report reaches the operator after
    # the stop was sent, and the stop itself is lost. Nothing confirms the stop.
    harness, client, cloud, hs, session, state = await _open_active_session(
        command_ttl=0.3, stop_retry_interval=0.03, stop_confirm_timeout=UNANSWERED
    )
    try:
        await session.drive("forward")
        stopping = asyncio.create_task(session.stop())
        await eventually(lambda: bool(_stops(hs)))
        assert state.moving is False  # what the status provider still says
        await hs.robot.publish_status()
        await hs.robot.publish_status(event=EVENT_SAFETY_STOP, reason="lease_expired")
        assert await stopping is False
        assert len(_stops(hs)) >= 2  # it kept asking
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_a_stop_is_confirmed_only_by_the_report_of_one_of_its_own_commands() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.3)
    try:
        hs.answer_stops()
        assert await session.stop() is True
        earlier = _stops(hs)[-1].seq

        # The report of the earlier stop arrives once more. It says nothing about a new stop.
        hs.robot.on(Topic.COMMAND, hs.inbox[Role.ROBOT].messages.append)
        stopping = asyncio.create_task(session.stop())
        await eventually(lambda: _stops(hs)[-1].seq > earlier)
        await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=earlier)
        await asyncio.sleep(0.05)
        assert not stopping.done()

        # A report that the robot executed the stop while it still moves confirms nothing.
        latest = _stops(hs)[-1].seq
        await hs.robot.publish_status(
            event=EVENT_COMMAND_EXECUTED, command_seq=latest, state="moving"
        )
        await asyncio.sleep(0.05)
        assert not stopping.done()

        await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=latest)
        assert await stopping is True
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_stop_retries_while_moving_and_times_out_returning_false() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(
        command_ttl=0.3, stop_retry_interval=0.03, stop_confirm_timeout=UNANSWERED
    )
    try:
        state.moving = True
        await hs.robot.publish_status()
        confirmed = await session.stop()
        assert confirmed is False
        stops = [
            p for p in hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) if p == {"command": "stop"}
        ]
        assert len(stops) >= 2
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_epoch_change_cancels_intent_and_next_drive_uses_new_epoch() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(
        command_ttl=0.15, epoch=1
    )
    try:
        events: list[SessionEvent] = []
        session.add_listener(events.append)

        await session.drive("forward")
        await eventually(lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) >= 1)

        state.epoch = 2
        await hs.robot.publish_status(event=EVENT_SAFETY_STOP, reason="lease_expired")
        await eventually(lambda: session.intent is None)
        assert any(e.kind == EVENT_SAFETY_STOP and e.reason == "lease_expired" for e in events)
        assert any(
            e.kind == EVENT_MOTION_CANCELLED and e.reason == CANCEL_EPOCH_CHANGED for e in events
        )

        before = len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND))
        await session.drive("backward")
        await eventually(lambda: len(hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)) > before)
        assert hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)[-1] == {
            "command": "backward",
            "epoch": 2,
        }
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_command_rejected_for_intent_seq_cancels_but_unrelated_seq_does_not() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.3, epoch=1)
    try:
        events: list[SessionEvent] = []
        session.add_listener(events.append)

        await session.drive("forward")
        await eventually(
            lambda: any(m.topic is Topic.COMMAND for m in hs.inbox[Role.ROBOT].messages)
        )
        cmd_msgs = [m for m in hs.inbox[Role.ROBOT].messages if m.topic is Topic.COMMAND]
        sent_seq = cmd_msgs[0].seq

        # Unrelated command_seq should be forwarded and keep the intent alive.
        await hs.robot.publish_status(
            event=EVENT_COMMAND_REJECTED,
            reason="invalid_command",
            command_seq=sent_seq + 99,
        )
        await eventually(
            lambda: any(
                e.kind == EVENT_COMMAND_REJECTED and e.command_seq == sent_seq + 99 for e in events
            )
        )
        assert session.intent is not None

        # Matching command_seq cancels the intent.
        await hs.robot.publish_status(
            event=EVENT_COMMAND_REJECTED,
            reason="driver_error",
            command_seq=sent_seq,
        )
        await eventually(lambda: session.intent is None)
        assert any(
            e.kind == EVENT_MOTION_CANCELLED and e.reason == CANCEL_COMMAND_REJECTED for e in events
        )
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_robot_lost_cancels_intent_blocks_drive_and_allows_stop() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        command_ttl=0.3, stop_retry_interval=0.02, stop_confirm_timeout=0.06
    )
    try:
        events: list[SessionEvent] = []
        session.add_listener(events.append)

        await session.drive("forward")
        await hs.robot.close()
        await eventually(lambda: any(e.kind == EVENT_PEER_LOST for e in events))
        assert session.intent is None
        assert any(e.kind == EVENT_PEER_LOST and e.detail == "robot" for e in events)
        assert any(
            e.kind == EVENT_MOTION_CANCELLED and e.reason == CANCEL_ROBOT_LOST for e in events
        )

        with pytest.raises(SessionNotReady):
            await session.drive("forward")

        # stop() must not raise when the robot peer is lost.
        assert await session.stop() is False
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_peer_recovered_and_listener_errors_are_isolated() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.3)
    try:
        events: list[SessionEvent] = []

        def _failing_listener(_: SessionEvent) -> None:
            raise RuntimeError("listener bug")

        session.add_listener(_failing_listener)
        session.add_listener(events.append)

        await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=7)
        await eventually(
            lambda: any(e.kind == EVENT_COMMAND_EXECUTED and e.command_seq == 7 for e in events)
        )

        # Simulate robot going offline then coming back by sending offline then online status.
        await hs.robot.publish_status(state="offline")
        await eventually(lambda: any(e.kind == EVENT_PEER_LOST for e in events))
        await hs.robot.publish_status()
        await eventually(lambda: any(e.kind == EVENT_PEER_RECOVERED for e in events))
        assert any(e.kind == EVENT_PEER_RECOVERED and e.detail == "robot" for e in events)
    finally:
        await harness.close_session(cloud, hs)
        await client.close()
        await harness.close()


async def test_say_publishes_note_to_player_and_validates_length() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session()
    try:
        with pytest.raises(ValueError, match="non empty"):
            await session.say("")
        with pytest.raises(ValueError, match="non empty"):
            await session.say("   ")
        with pytest.raises(ValueError, match="exceeds"):
            await session.say("x" * (MAX_NOTE_CHARS + 1))

        await session.say("hello")
        await eventually(
            lambda: any(e.get("note") == "hello" for e in hs.inbox[Role.PLAYER].events(Role.USER)),
            what="player received user note",
        )

        await harness.close_session(cloud, hs)
        await session.wait_closed()
        with pytest.raises(SessionNotReady):
            await session.say("after close")
    finally:
        await client.close()
        await harness.close()


async def test_drive_waits_for_arm_and_rejects_inactive_or_closed_session() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(armed=False)
    try:

        async def _arm_soon() -> None:
            await asyncio.sleep(0.03)
            state.armed = True
            await hs.robot.publish_status()

        arm_task = asyncio.create_task(_arm_soon())
        await session.drive("forward")
        await arm_task
        assert session.intent is not None

        # stop() returns False promptly when session closes mid-wait.
        state.moving = True
        await hs.robot.publish_status()
        stop_task = asyncio.create_task(session.stop())
        await asyncio.sleep(0.02)
        await harness.close_session(cloud, hs, reason="robot_disconnected")
        assert await stop_task is False
        assert await session.stop() is False

        with pytest.raises(SessionNotReady):
            await session.drive("forward")
    finally:
        await client.close()
        await harness.close()


async def test_drive_refused_before_session_active() -> None:
    harness = MemberHarness(Role.USER)
    client = UserClient(
        UserConfig(user_id="alice", request_timeout=0.5, connect_timeout=1.0),
        transport=harness.transport,
        connect=harness.connect,
    )
    try:
        start_task = asyncio.create_task(client.start())
        cloud = await harness.accept()
        hello = await cloud.expect(Hello)
        await cloud.send(Welcome(user_id=hello.user_id))
        await start_task

        connect_task = asyncio.create_task(client.connect_robot(ROBOT_ID))
        req = await cloud.expect(ConnectRobot)
        hs = await harness.open_session(
            cloud, public_key=hello.public_key, activate=False, req_id=req.req_id
        )
        assert client.session is not None
        assert not client.session.active
        with pytest.raises(SessionNotReady):
            await client.session.drive("forward")

        await harness.close_session(cloud, hs, reason="setup_failed")
        await cloud.close()
        with pytest.raises(ChannelClosed):
            await connect_task
    finally:
        await client.close()
        await harness.close()


async def test_a_stop_that_overtakes_a_waiting_drive_wins() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(armed=False)
    try:
        hs.answer_stops()
        driving = asyncio.create_task(session.drive("forward"))
        await asyncio.sleep(0.02)  # drive() now waits for the robot to report armed
        stopping = asyncio.create_task(session.stop())  # the operator changed their mind
        await asyncio.sleep(0.02)
        state.armed = True
        await hs.robot.publish_status()
        with pytest.raises(SessionNotReady, match="replaced this one"):
            await driving
        assert await stopping is True
        assert session.intent is None
        await asyncio.sleep(0.05)
        commands = [p.get("command") for p in hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)]
        assert "stop" in commands
        assert "forward" not in commands  # the robot never hears the request that lost
    finally:
        await _shut(harness, client, cloud, hs)


class _OldestFirst(dict):  # type: ignore[type-arg]
    """Status waiters that wake in the order they began to wait. A set has no fixed order."""

    def add(self, waiter: asyncio.Event) -> None:
        self[waiter] = None

    def discard(self, waiter: asyncio.Event) -> None:
        self.pop(waiter, None)


async def test_the_latest_of_two_drives_that_wait_for_the_robot_to_arm_wins() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(armed=False)
    try:
        session._status_waiters = _OldestFirst()  # type: ignore[assignment]
        older = asyncio.create_task(session.drive("forward"))
        await eventually(lambda: len(session._status_waiters) == 1)
        newer = asyncio.create_task(session.drive("left"))
        await eventually(lambda: len(session._status_waiters) == 2)
        state.armed = True
        await hs.robot.publish_status()  # wakes the older call first
        with pytest.raises(SessionNotReady, match="replaced this one"):
            await older
        await newer
        assert session.intent is not None
        assert session.intent.name == "left"
        await eventually(lambda: hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) != [])
        commands = [p["command"] for p in hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)]
        assert "forward" not in commands  # the robot never hears the request that lost
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_lease_length_that_cannot_work_is_refused() -> None:
    harness, client, cloud, hs, _session, _state = await _open_active_session()
    try:
        for ttl in (0.0, -1.0, float("nan"), float("inf")):
            # The constructor refuses before it touches the mesh, so any mesh will do here.
            with pytest.raises(ConfigError):
                UserSession(hs.player, command_ttl=ttl)
    finally:
        await _shut(harness, client, cloud, hs)


async def _shut(
    harness: MemberHarness, client: UserClient, cloud: CloudEnd, hs: HarnessSession
) -> None:
    await harness.close_session(cloud, hs)
    await client.close()
    await harness.close()


async def test_a_stop_is_owed_from_the_first_motion_command_until_a_confirmed_stop() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        stop_retry_interval=0.02, stop_confirm_timeout=0.06
    )
    try:
        assert not session.stop_owed
        await session.drive("forward")
        assert session.stop_owed
        # The robot never answers the stop, and the last status the operator has says idle.
        assert await session.stop() is False
        assert session.intent is None
        assert session.robot is not None
        assert not session.robot.moving
        assert session.stop_owed
        hs.answer_stops()
        assert await session.stop() is True
        assert not session.stop_owed
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_drive_whose_motion_ends_while_its_command_goes_out_fails() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(command_ttl=0.3)
    try:
        sent, release = asyncio.Event(), asyncio.Event()
        publish = session._mesh.publish

        async def held(topic: Topic, payload: dict[str, object]) -> int:
            seq = await publish(topic, payload)
            sent.set()
            await release.wait()
            return seq

        session._mesh.publish = held
        driving = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(sent.wait(), 1.0)
        # The robot stops by itself and says so before the publish call has returned.
        state.epoch = 2
        await hs.robot.publish_status(event=EVENT_SAFETY_STOP, reason="lease_expired")
        await eventually(lambda: session.intent is None, what="the cancelled intent")
        release.set()
        with pytest.raises(SessionNotReady, match="cancelled"):
            await driving
        assert session.stop_owed  # the command went out all the same
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_drive_that_is_cancelled_on_its_way_out_leaves_a_stop_owed() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(command_ttl=0.3)
    try:
        entered = asyncio.Event()
        publish = session._mesh.publish

        async def stuck(topic: Topic, payload: dict[str, object]) -> int:
            entered.set()
            await asyncio.Event().wait()
            return 0

        session._mesh.publish = stuck
        driving = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(entered.wait(), 1.0)
        driving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await driving
        session._mesh.publish = publish
        assert session.intent is None
        assert session.stop_owed  # nobody knows whether the command left
    finally:
        await _shut(harness, client, cloud, hs)


def _hold_motion_commands(session: UserSession) -> asyncio.Event:
    """Make the transport hold every motion command for ever. The event tells when one waits.

    The mesh has numbered the command by then, as it has with a socket that cannot send yet.
    """
    node = session._mesh._node
    send = node.publish
    waiting = asyncio.Event()

    async def publish(topic: str, header: bytes, payload: bytes) -> None:
        if topic.endswith("/command") and json.loads(payload)["command"] != "stop":
            waiting.set()
            await asyncio.Event().wait()
        await send(topic, header, payload)

    node.publish = publish  # type: ignore[method-assign]
    return waiting


async def test_a_confirmed_stop_settles_a_drive_that_was_cancelled_on_its_way_out() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        command_ttl=0.3, stop_confirm_timeout=10.0
    )
    try:
        hs.answer_stops()
        waiting = _hold_motion_commands(session)
        driving = asyncio.create_task(session.drive("forward"))
        await asyncio.wait_for(waiting.wait(), 10.0)
        driving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await driving
        assert session.stop_owed  # nobody knows whether the command left

        # This stop left after the command, so its confirmation answers for it.
        assert await session.stop() is True
        assert not session.stop_owed
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_stop_settles_the_renewal_that_it_cancelled_on_its_way_out() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        command_ttl=0.09, stop_confirm_timeout=10.0
    )
    try:
        hs.answer_stops()
        await session.drive("forward")
        waiting = _hold_motion_commands(session)
        await asyncio.wait_for(waiting.wait(), 10.0)  # the first renewal is on its way
        assert await session.stop() is True
        assert not session.stop_owed
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_drive_that_follows_a_stop_is_a_new_order_and_owes_a_stop_again() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        command_ttl=0.3, stop_retry_interval=10.0, stop_confirm_timeout=10.0
    )
    try:
        hs.robot.on(Topic.COMMAND, hs.inbox[Role.ROBOT].messages.append)
        stopping = asyncio.create_task(session.stop())
        await eventually(lambda: len(_stops(hs)) == 1, what="the stop command")
        await session.drive("forward")  # the latest request wins
        await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=_stops(hs)[0].seq)
        assert await stopping is True  # the robot executed this stop
        assert session.stop_owed  # and may be moving again on the later order
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_waiting_stop_sends_no_repeat_into_the_motion_of_a_later_drive() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(
        command_ttl=3.0, stop_retry_interval=0.2, stop_confirm_timeout=0.6
    )
    try:
        executed: list[str] = []

        async def obey(message: MeshMessage) -> None:
            command = message.payload["command"]
            executed.append(command)
            state.moving, state.command = command != STOP, command
            if executed != [STOP]:  # the report of the first stop is lost on its way
                await hs.robot.publish_status(event=EVENT_COMMAND_EXECUTED, command_seq=message.seq)

        hs.robot.on(Topic.COMMAND, obey)
        stopping = asyncio.create_task(session.stop())
        await eventually(lambda: executed == [STOP], what="the first stop")
        await session.drive("forward")  # the latest request wins
        assert await stopping is False  # no report came on the one stop it sent
        assert executed == [STOP, "forward"]  # no repeat cut the later motion short
        assert state.moving
        assert session.intent is not None
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_robot_that_returns_must_report_before_a_drive_trusts_its_state() -> None:
    harness, client, cloud, hs, session, state = await _open_active_session(
        command_ttl=0.3, timings=QUICK_LOSS
    )
    try:
        events: list[SessionEvent] = []
        session.add_listener(events.append)
        robot, user = hs.endpoints[Role.ROBOT], hs.endpoint
        harness.network.block(robot, user)
        await eventually(
            lambda: any(e.kind == EVENT_PEER_LOST and e.detail == "robot" for e in events),
            what="the loss of the robot",
        )
        assert session.robot is None  # what it said before the outage is history
        state.epoch = 2  # the robot stopped by itself meanwhile
        # The link returns, and the first frame the operator hears is a sensor reading.
        harness.network.unblock(robot, user)
        await hs.robot.publish(Topic.SENSOR, {"state": 25.5})
        await eventually(lambda: any(e.kind == EVENT_PEER_RECOVERED for e in events))
        await session.drive("forward")
        await eventually(lambda: hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) != [])
        first = hs.inbox[Role.ROBOT].payloads(Topic.COMMAND)[0]
        assert first == {"command": "forward", "epoch": 2}
    finally:
        await _shut(harness, client, cloud, hs)


async def test_a_drive_waits_for_a_robot_that_hears_the_operator() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session(
        timings=QUICK_LOSS, arm_wait_timeout=0.3
    )
    try:
        robot, user = hs.endpoints[Role.ROBOT], hs.endpoint
        harness.network.block(user, robot)
        await eventually(
            lambda: not session.links()["user->robot"], what="the robot's report of the loss"
        )
        assert session.robot is not None  # the robot itself still reports
        # The command would be lost, and its renewals would reach the robot once the link
        # returns: long after the operator asked.
        with pytest.raises(SessionNotReady, match="the robot does not hear this operator"):
            await session.drive("forward")
        assert not session.stop_owed  # no motion command went out
        assert session.intent is None

        harness.network.unblock(user, robot)
        await eventually(lambda: session.links()["user->robot"], what="the robot's recovery")
        await session.drive("forward")
        await eventually(lambda: hs.inbox[Role.ROBOT].payloads(Topic.COMMAND) != [])
    finally:
        await _shut(harness, client, cloud, hs)


async def test_everyone_who_closes_a_session_waits_until_its_tasks_have_ended() -> None:
    harness, client, cloud, hs, session, _ = await _open_active_session()
    try:
        release = asyncio.Event()

        async def slow_to_end() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await release.wait()
                raise

        task = session._tasks.spawn(slow_to_end(), name="slow-to-end")
        await asyncio.sleep(0)
        first = asyncio.create_task(session.close())
        await asyncio.sleep(0.01)
        second = asyncio.create_task(session.close())
        await asyncio.sleep(0.02)
        assert session.closed
        assert not second.done()  # the session still has a task running
        first.cancel()  # the first caller gives up, and the close carries on
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not second.done()
        release.set()
        await asyncio.wait_for(second, 1.0)
        assert task.done()
    finally:
        await _shut(harness, client, cloud, hs)
