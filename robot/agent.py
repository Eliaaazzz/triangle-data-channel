"""Robot control connection, session hooks and sensor publisher.

Assumption: the ping to the cloud server that the brief asks for at start is the ``register``
request and its ``registered`` answer. Heartbeats follow at the interval the cloud service
announces.

Reference: docs/DESIGN.md sections 4, 7.4 and 8.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from common import teleop
from common.control import Connector, ControlChannel
from common.errors import (
    ChannelClosed,
    CloudError,
    ConfigError,
    ControlConnectError,
    ErrorCode,
    ProtocolError,
)
from common.mesh import MeshMessage, MeshSession
from common.participant import MeshParticipant
from common.protocol import Error, Heartbeat, HeartbeatAck, Register, Registered, SessionOffer
from common.pubsub.base import Transport
from common.tasks import TaskSet, Teardown, wait_for
from common.topics import Role, Topic
from robot.config import RobotConfig, positive
from robot.jetbot import FakeJetBot, RobotDriver
from robot.safety import CommandRejected, MotionGuard, SafetyStop
from robot.sensor import Sensor, SimulatedSensor

_LOG = logging.getLogger("robot.agent")
# Registration errors that no retry can cure.
_FATAL = frozenset(
    code.value
    for code in (ErrorCode.BAD_REQUEST, ErrorCode.UNAUTHORIZED, ErrorCode.UNSUPPORTED_VERSION)
)
INITIAL_LEASE_TTL = 3.0
_T = TypeVar("_T")


class RegistrationRejected(CloudError):
    """The server refused registration permanently."""


class DuplicateGrace:
    """What a robot does while the cloud service says that its id is taken.

    An older registration of the same robot may be about to expire, so the robot keeps
    trying for ``period`` seconds after the first refusal. The attempt that decides is made
    when the period ends: the wait before it is cut short to land there, and its refusal is
    final whatever the clock reads by then. An attempt that got no answer at all waits the
    plain backoff, so a cloud service that went away is redialed at the usual pace.
    """

    def __init__(self, period: float, clock: Callable[[], float]) -> None:
        self._period = period
        self._clock = clock
        self._ends: float | None = None  # set by the first refusal
        self._refused = False  # the last attempt was refused
        self._deciding = False  # the next refusal is final

    def refused(self) -> bool:
        """Note a refusal. Return True if it is final."""
        now = self._clock()
        if self._ends is None:
            self._ends = now + self._period
        self._refused = True
        return self._deciding or now >= self._ends

    def delay(self, backoff: float) -> float:
        """Seconds to wait before the next attempt, where the backoff alone says ``backoff``."""
        refused, self._refused = self._refused, False
        if not refused or self._ends is None:
            return backoff
        left = max(self._ends - self._clock(), 0.0)
        if left > backoff:
            return backoff
        self._deciding = True
        return left

    def registered(self) -> None:
        """The id is ours. Forget the refusals."""
        self._ends = None
        self._refused = False
        self._deciding = False


class RobotAgent:
    """The robot process: registers with the cloud service, heartbeats, and joins sessions.

    ``run`` keeps the control connection alive until ``close`` is called. Commands reach the
    motors only through ``guard``.
    """

    def __init__(
        self,
        config: RobotConfig,
        *,
        transport: Transport,
        connect: Connector,
        driver: RobotDriver | None = None,
        sensor: Sensor | None = None,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        self._config = config
        self._transport = transport
        self._connect = connect
        self._clock = clock
        self._rng = rng if rng is not None else random.Random()
        self._identity = transport.new_identity()
        self._instance_id = uuid.uuid4().hex
        # A driver this agent created is also closed by it. An injected one stays open.
        self._owns_driver = driver is None
        self._driver: RobotDriver = FakeJetBot() if driver is None else driver
        self._sensor = (
            SimulatedSensor(config.sensor_value, config.sensor_noise) if sensor is None else sensor
        )
        self._guard = MotionGuard(
            self._driver,
            lease_ttl=INITIAL_LEASE_TTL,
            default_speed=config.default_speed,
            tick=config.watchdog_tick,
            clock=clock,
            on_safety_stop=self._safety_notice,
        )
        self._registered = asyncio.Event()
        self._finished = asyncio.Event()
        self._finishing = Teardown(self._finish_once, name="robot-finish")
        self._run_task: asyncio.Task[Any] | None = None
        self._closing = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._input: asyncio.Future[Any] | None = None
        self._participant: MeshParticipant | None = None
        self._sensor_tasks: TaskSet | None = None
        self._notices: set[asyncio.Task[int]] = set()
        self._ttl = INITIAL_LEASE_TTL
        self._attempt = 0
        self._duplicate = DuplicateGrace(config.duplicate_grace, clock)
        self._last_ack = 0.0
        self._seq = 0

    @property
    def guard(self) -> MotionGuard:
        """The gate between received commands and the motors."""
        return self._guard

    @property
    def driver(self) -> RobotDriver:
        return self._driver

    @property
    def public_key(self) -> str:
        """The CURVE public key peers use to verify this robot's pub/sub server."""
        return self._identity.public_key

    @property
    def instance_id(self) -> str:
        """Random id of this process. It tells a reconnect from a second robot with our id."""
        return self._instance_id

    @property
    def registered(self) -> bool:
        """True while the cloud service has acknowledged the registration and heartbeats."""
        return self._registered.is_set()

    @property
    def session(self) -> MeshSession | None:
        """The mesh session in progress, if any."""
        return self._participant.session if self._participant is not None else None

    async def wait_registered(self, timeout: float) -> None:
        """Return once registered. Raise ``asyncio.TimeoutError`` after ``timeout`` seconds."""
        await wait_for(self._registered.wait(), timeout)

    async def run(self) -> None:
        """Serve until ``close`` is called. Reconnect with backoff whenever the link drops.

        Raise ``RegistrationRejected`` when the cloud service refuses this robot for good.
        """
        if self._closing:
            return
        if self._loop is not None:
            raise RuntimeError("Robot agent is already running")
        self._loop = asyncio.get_running_loop()
        self._run_task = asyncio.current_task()
        self._guard.start()
        try:
            while not self._closing:
                try:
                    channel = await self._open_channel()
                    await self._connection(channel)
                except (
                    ControlConnectError,
                    ChannelClosed,
                    ProtocolError,
                    asyncio.TimeoutError,
                ) as exc:
                    _LOG.warning("control connection ended: %s", exc)
                except (RegistrationRejected, ConfigError):
                    raise
                except Exception:
                    # A bug that one connection triggers must not take the robot off the
                    # network for good. The motors were stopped when the connection ended.
                    _LOG.exception("control connection failed, reconnecting")
                if not self._closing:
                    await self._interruptible(asyncio.sleep(self._next_delay()))
        except asyncio.CancelledError:
            if not self._closing:
                raise
        finally:
            self._begin_shutdown()
            await self._finish()

    def _next_delay(self) -> float:
        delay = self._config.backoff.delay(self._attempt, self._rng)
        self._attempt += 1
        return self._duplicate.delay(delay)

    async def _interruptible(self, operation: Awaitable[_T]) -> _T:
        self._input = asyncio.ensure_future(operation)
        try:
            return await self._input
        finally:
            self._input = None

    async def _open_channel(self) -> ControlChannel:
        """Connect. A channel that opens just as this task is cancelled is closed here.

        ``_connection`` closes every channel it gets, and a cancellation can come between the
        end of the connect and that handoff.
        """
        connecting = asyncio.ensure_future(self._connect())
        try:
            return await self._interruptible(connecting)
        except asyncio.CancelledError:
            if connecting.done() and not connecting.cancelled() and connecting.exception() is None:
                with contextlib.suppress(Exception):
                    await connecting.result().close()
            raise

    def _begin_shutdown(self) -> None:
        if not self._closing:
            self._closing = True
            # Disarmed, the guard itself refuses motion for the rest of the shutdown, and the
            # status of this stop says so.
            self._guard.disarm(teleop.STOP_SHUTDOWN)
            self._registered.clear()

    async def _finish(self) -> None:
        # In a task of its own: a cancelled caller must not drop the guard's close while the
        # executor has not started it yet. That close repeats a stop the driver did not take.
        await self._finishing()

    async def _finish_once(self) -> None:
        try:
            await asyncio.to_thread(self._guard.close)
            if self._owns_driver and isinstance(self._driver, FakeJetBot):
                try:
                    self._driver.close()
                except Exception:
                    # The guard has had its say about the motors, and main() reports it.
                    _LOG.exception("closing the motor driver failed")
        finally:
            self._loop = None
            self._finished.set()

    async def close(self) -> None:
        """Stop the motors, leave the session and end ``run``. Idempotent."""
        if not self._closing:
            self._begin_shutdown()
            if self._loop is None:
                await self._finish()
            elif self._input is not None:
                self._input.cancel()
        await self._finished.wait()
        run = self._run_task
        if run is not None and run is not asyncio.current_task():
            await asyncio.wait({run})  # the shutdown ran in a task of its own

    async def _connection(self, channel: ControlChannel) -> None:
        tasks = TaskSet(_LOG)
        registered_at: float | None = None
        try:
            if self._closing:
                return
            reply = await self._interruptible(
                wait_for(self._register(channel), self._config.register_timeout)
            )
            if reply is None or self._closing:
                return
            registered_at = self._clock()
            self._duplicate.registered()
            self._participant = MeshParticipant(
                role=Role.ROBOT,
                label=self._config.robot_id,
                identity=self._identity,
                transport=self._transport,
                send=channel.send,
                configure=self._configure,
                on_active=self._activate,
                on_end=self._end,
                quiet_heartbeats=self._config.quiet_heartbeats,
            )
            self._last_ack = self._clock()
            self._registered.set()
            tasks.spawn(self._heartbeat(channel, reply), name="robot-heartbeat")
            await self._read(channel)
        finally:
            self._control_lost()
            # The backoff starts over only after a connection that lasted. A cloud service
            # that registers the robot and drops it at once must not be redialed at full rate.
            if (
                registered_at is not None
                and self._clock() - registered_at >= self._config.backoff.maximum
            ):
                self._attempt = 0
            try:
                if self._participant is not None:
                    await self._participant.close(
                        teleop.STOP_SHUTDOWN if self._closing else teleop.STOP_CONTROL_LOST
                    )
            finally:
                self._participant = None
                await tasks.close()
                await channel.close()

    async def _register(self, channel: ControlChannel) -> Registered | None:
        await channel.send(
            Register(self._config.robot_id, self.instance_id, self.public_key, self._config.token)
        )
        reply = await channel.receive()
        if isinstance(reply, Registered):
            timings = (reply.heartbeat_interval, reply.heartbeat_timeout)
            if reply.robot_id != self._config.robot_id or not all(
                math.isfinite(t) and t > 0 for t in timings
            ):
                raise ProtocolError("invalid registration acknowledgement")
            return reply
        if isinstance(reply, Error):
            _LOG.warning("registration refused: %s %s", reply.code, reply.message)
            final = (
                self._duplicate.refused()
                if reply.code == ErrorCode.DUPLICATE_ROBOT_ID
                else reply.code in _FATAL
            )
            if final:
                raise RegistrationRejected(reply.code, reply.message)
        else:
            _LOG.warning("unexpected registration reply %s", reply.TYPE)
        return None

    def _control_lost(self) -> None:
        if self.registered:
            # Disarm, and so refuse motion at the guard itself: closing a dead connection can
            # take seconds, and the mesh may still deliver commands in that time.
            self._guard.disarm(teleop.STOP_CONTROL_LOST)
            self._registered.clear()

    async def _heartbeat(self, channel: ControlChannel, reply: Registered) -> None:
        while self.registered:
            remaining = reply.heartbeat_timeout - (self._clock() - self._last_ack)
            await asyncio.sleep(max(0.0, min(reply.heartbeat_interval, remaining)))
            if self._clock() - self._last_ack >= reply.heartbeat_timeout:
                _LOG.warning("heartbeat acknowledgement timed out")
                break
            self._seq += 1
            try:
                await wait_for(
                    channel.send(Heartbeat(self._seq)),
                    reply.heartbeat_timeout - (self._clock() - self._last_ack),
                )
            except (ChannelClosed, asyncio.TimeoutError) as exc:
                _LOG.warning("heartbeat send failed: %s", exc)
                break
        self._control_lost()
        await channel.close()

    async def _read(self, channel: ControlChannel) -> None:
        participant = self._participant
        assert participant is not None
        while self.registered:
            try:
                msg = await self._interruptible(channel.receive())
            except ProtocolError as exc:
                _LOG.warning("ignored malformed control message: %s", exc)
                continue
            if self._closing:
                # close() cancels the receive, and a cancellation that arrives in the turn in
                # which the message completed it does nothing. A shutdown starts no session.
                return
            if isinstance(msg, HeartbeatAck):
                self._last_ack = self._clock()
            elif isinstance(msg, Error):
                _LOG.warning("cloud error %s: %s", msg.code, msg.message)
            else:
                # A handler can wait on a send the cloud service never reads. close() must be
                # able to end that wait too. The session it leaves is ended by _connection.
                await self._interruptible(participant.handle(msg))

    def _configure(self, session: MeshSession, offer: SessionOffer) -> None:
        ttl = positive("command_ttl", offer.command_ttl)
        limit = self._config.max_command_ttl
        if ttl > limit:
            # The lease bounds how long the robot moves without hearing from its operator.
            raise ConfigError(f"command_ttl of {ttl:g} s exceeds this robot's limit of {limit:g} s")
        self._ttl = ttl
        session.on(Topic.COMMAND, lambda message: self._command(session, message))
        session.set_status_provider(self._status)
        session.on_peer_lost(self._peer_lost)

    async def _activate(self, session: MeshSession) -> None:
        if not self.registered or self._sensor_tasks is not None:
            return
        self._guard.arm(self._ttl)
        self._sensor_tasks = TaskSet(_LOG)
        await session.publish_status()
        self._sensor_tasks.spawn(self._samples(session), name="robot-sensor")

    async def _samples(self, session: MeshSession) -> None:
        loop = asyncio.get_running_loop()
        interval = self._config.sensor_interval
        deadline = loop.time()
        failures = 0  # reads that failed in a row
        while True:
            state: float | None = None
            try:
                state = self._sensor.read()
            except Exception:
                # The sample goes out with a null state, which the Player classifies as
                # invalid. The peers see that the sensor failed and the robot is still there.
                if failures == 0:
                    _LOG.error("sensor read failed, publishing null samples", exc_info=True)
                failures += 1
            else:
                if failures:
                    _LOG.warning("sensor read succeeded again after %d failed reads", failures)
                failures = 0
            await session.publish(Topic.SENSOR, {"state": state})
            # Skip missed samples after a stall and keep the original sampling phase.
            deadline += max(1, math.floor((loop.time() - deadline) / interval) + 1) * interval
            await asyncio.sleep(max(0.0, deadline - loop.time()))

    async def _end(self, reason: str, detail: str) -> None:
        self._guard.disarm(teleop.STOP_SESSION_CLOSED)
        if self._sensor_tasks is not None:
            await self._sensor_tasks.close()
            self._sensor_tasks = None
        # Drain the watchdog's queued callbacks before the mesh sends its offline status.
        await asyncio.sleep(0)
        if self._notices:
            await asyncio.gather(*self._notices, return_exceptions=True)

    def _status(self) -> dict[str, Any]:
        state = self._guard.snapshot()
        return teleop.robot_status_fields(
            moving=state.moving,
            armed=state.armed,
            epoch=state.epoch,
            command=state.command,
            left=state.left,
            right=state.right,
            fault=teleop.FAULT_STOP_FAILED if state.stop_failed else None,
        )

    async def _command(self, session: MeshSession, message: MeshMessage) -> None:
        try:
            command = teleop.parse_command(message.payload)
            if command.is_motion and not self.registered:
                raise CommandRejected(teleop.REJECT_NOT_ARMED, "control connection is closed")
            result = self._guard.execute(command)
        except teleop.CommandError as exc:
            _LOG.warning("rejected command %d: %s", message.seq, exc)
            await session.publish_status(
                event=teleop.EVENT_COMMAND_REJECTED,
                reason=exc.reason,
                detail=exc.detail,
                command_seq=message.seq,
            )
        else:
            if not result.renewed:
                await session.publish_status(
                    event=teleop.EVENT_COMMAND_EXECUTED, command_seq=message.seq
                )

    def _peer_lost(self, role: Role) -> None:
        # Losing the Player costs the processed stream and nothing else. Losing the operator
        # means nobody is watching the robot. A disarmed guard has already stopped.
        if role is Role.USER and self._guard.snapshot().armed:
            self._guard.safety_stop(teleop.STOP_USER_LOST)

    def _safety_notice(self, event: SafetyStop) -> None:
        loop = self._loop
        if loop is not None:
            loop.call_soon_threadsafe(self._queue_notice, self.session, event)

    def _queue_notice(self, session: MeshSession | None, event: SafetyStop) -> None:
        if session is not None and session is self.session:
            task = asyncio.create_task(
                session.publish_status(event=teleop.EVENT_SAFETY_STOP, reason=event.reason),
                name="robot-safety-status",
            )
            self._notices.add(task)
            task.add_done_callback(self._notice_done)

    def _notice_done(self, task: asyncio.Task[int]) -> None:
        self._notices.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            _LOG.warning("could not publish safety stop: %s", error)
