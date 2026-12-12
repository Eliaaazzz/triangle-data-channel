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
        """Grant ``period`` seconds, counted on ``clock`` from the first refusal."""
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
        """Build the agent, its key pair and its motion guard.

        Nothing connects before ``run``. Without a ``driver`` it creates a ``FakeJetBot`` and closes
        it at shutdown, and without a ``sensor`` it reads a ``SimulatedSensor`` with the configured
        value and noise.
        """
        self._config = config
        self._transport = transport
        self._connect = connect
        self._clock = clock
        self._rng = rng if rng is not None else random.Random()
        # A key pair and a random instance id for this process. The cloud service tells a reconnect
        # from a second robot by the instance id.
        self._identity = transport.new_identity()
        self._instance_id = uuid.uuid4().hex
        # A driver this agent created is also closed by it. An injected one stays open.
        self._owns_driver = driver is None
        self._driver: RobotDriver = FakeJetBot() if driver is None else driver
        self._sensor = (
            SimulatedSensor(config.sensor_value, config.sensor_noise) if sensor is None else sensor
        )
        # Every motor command passes the guard. Its lease is ``INITIAL_LEASE_TTL`` until a session
        # sets its own.
        self._guard = MotionGuard(
            self._driver,
            lease_ttl=INITIAL_LEASE_TTL,
            default_speed=config.default_speed,
            tick=config.watchdog_tick,
            clock=clock,
            on_safety_stop=self._safety_notice,
        )
        # Registration state, and the state of the run loop and its shutdown.
        self._registered = asyncio.Event()
        self._finished = asyncio.Event()
        self._finishing = Teardown(self._finish_once, name="robot-finish")
        self._run_task: asyncio.Task[Any] | None = None
        self._closing = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._input: asyncio.Future[Any] | None = None
        # The participant of this connection, the sensor loop of the session, and the safety notices
        # not yet published.
        self._participant: MeshParticipant | None = None
        self._sensor_tasks: TaskSet | None = None
        self._notices: set[asyncio.Task[int]] = set()
        # The session's lease length, the reconnect state and the heartbeat state.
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
        """The motor driver behind the guard. Commands reach it only through ``guard``."""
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
        # An agent that is closing or closed returns at once. A second ``run`` while one runs is an
        # error.
        if self._closing:
            return
        if self._loop is not None:
            raise RuntimeError("Robot agent is already running")
        # Keep the loop for the watchdog's notices and the task for ``close``, then start the
        # watchdog.
        self._loop = asyncio.get_running_loop()
        self._run_task = asyncio.current_task()
        self._guard.start()
        try:
            # One control connection per turn, with a backoff wait between turns.
            while not self._closing:
                try:
                    channel = await self._open_channel()
                    await self._connection(channel)
                # A lost or failed connection is routine: log it and reconnect.
                except (
                    ControlConnectError,
                    ChannelClosed,
                    ProtocolError,
                    asyncio.TimeoutError,
                ) as exc:
                    _LOG.warning("control connection ended: %s", exc)
                # A final refusal and a configuration error end the robot. No retry can cure them.
                except (RegistrationRejected, ConfigError):
                    raise
                except Exception:
                    # A bug that one connection triggers must not take the robot off the
                    # network for good. The motors were stopped when the connection ended.
                    _LOG.exception("control connection failed, reconnecting")
                # Wait before the next attempt. ``close`` can cut the wait short.
                if not self._closing:
                    await self._interruptible(asyncio.sleep(self._next_delay()))
        # Once ``close`` has begun, a cancellation ends the loop quietly. Any other cancellation is
        # raised again.
        except asyncio.CancelledError:
            if not self._closing:
                raise
        # However the loop ended, disarm and close the guard before returning.
        finally:
            self._begin_shutdown()
            await self._finish()

    def _next_delay(self) -> float:
        """Seconds before the next connection attempt.

        The backoff grows with each attempt, and ``DuplicateGrace`` may shorten the wait so the
        deciding attempt lands at the end of its period.
        """
        delay = self._config.backoff.delay(self._attempt, self._rng)
        self._attempt += 1
        return self._duplicate.delay(delay)

    async def _interruptible(self, operation: Awaitable[_T]) -> _T:
        """Await ``operation`` as the step that ``close`` cancels to end ``run`` promptly."""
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
        """Begin the shutdown, once.

        Disarm the guard, which stops the motors and raises the epoch, and clear the registration so
        the heartbeat and read loops stop.
        """
        if not self._closing:
            self._closing = True
            # Disarmed, the guard itself refuses motion for the rest of the shutdown, and the
            # status of this stop says so.
            self._guard.disarm(teleop.STOP_SHUTDOWN)
            self._registered.clear()

    async def _finish(self) -> None:
        """Run ``_finish_once`` a single time, and wait for it.

        A cancelled caller cannot cut it short.
        """
        # In a task of its own: a cancelled caller must not drop the guard's close while the
        # executor has not started it yet. That close repeats a stop the driver did not take.
        await self._finishing()

    async def _finish_once(self) -> None:
        """Close the guard on a worker thread, then the driver if this agent created it.

        The guard's close can block for seconds while it retries a stop. The agent counts as
        finished on every path.
        """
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
        """Register on ``channel`` and serve it until it ends.

        On the way out, disarm the guard if the robot was registered, end the session and close the
        channel.
        """
        # The heartbeat task of this connection ends with it. ``registered_at`` stays None unless
        # the registration succeeds.
        tasks = TaskSet(_LOG)
        registered_at: float | None = None
        try:
            # A shutdown that began during the connect registers nothing.
            if self._closing:
                return
            # Register within ``register_timeout``. ``close`` can cut the wait short.
            reply = await self._interruptible(
                wait_for(self._register(channel), self._config.register_timeout)
            )
            # None means the robot was not registered and retries after the backoff. A shutdown that
            # began meanwhile ends here too.
            if reply is None or self._closing:
                return
            # Registered: note the time, forget earlier refusals of the id, and join sessions
            # through a new participant.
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
            # Count the heartbeat timeout from now and mark the robot registered. Heartbeats then
            # run beside the read loop until the connection ends.
            self._last_ack = self._clock()
            self._registered.set()
            tasks.spawn(self._heartbeat(channel, reply), name="robot-heartbeat")
            await self._read(channel)
        # Stop the motors before anything here can wait.
        finally:
            self._control_lost()
            # The backoff starts over only after a connection that lasted. A cloud service
            # that registers the robot and drops it at once must not be redialed at full rate.
            if (
                registered_at is not None
                and self._clock() - registered_at >= self._config.backoff.maximum
            ):
                self._attempt = 0
            # End the session in the mesh. The heartbeat stops and the channel closes even when that
            # fails.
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
        """Send ``register`` and read the answer.

        Return the acknowledgement, or None when a later attempt may succeed. Raise
        ``RegistrationRejected`` for a final refusal, and ``ProtocolError`` for an acknowledgement
        with another id or unusable timings.
        """
        # Introduce the robot: its id, this process's instance id, its public key and its token.
        await channel.send(
            Register(self._config.robot_id, self.instance_id, self.public_key, self._config.token)
        )
        reply = await channel.receive()
        # Accept only an acknowledgement for this id with finite timings above zero: the heartbeat
        # runs on them.
        if isinstance(reply, Registered):
            timings = (reply.heartbeat_interval, reply.heartbeat_timeout)
            if reply.robot_id != self._config.robot_id or not all(
                math.isfinite(t) and t > 0 for t in timings
            ):
                raise ProtocolError("invalid registration acknowledgement")
            return reply
        # A duplicate id is final once its grace period has passed. Bad request, unauthorized and an
        # unsupported version are final at once. Other refusals are retried.
        if isinstance(reply, Error):
            _LOG.warning("registration refused: %s %s", reply.code, reply.message)
            final = (
                self._duplicate.refused()
                if reply.code == ErrorCode.DUPLICATE_ROBOT_ID
                else reply.code in _FATAL
            )
            if final:
                raise RegistrationRejected(reply.code, reply.message)
        # Any other reply is unexpected, and the robot tries again later.
        else:
            _LOG.warning("unexpected registration reply %s", reply.TYPE)
        return None

    def _control_lost(self) -> None:
        """Disarm the guard, which stops the motors, and clear the registration.

        Does nothing while the robot is not registered, so the heartbeat task and ``_connection``
        can both call it.
        """
        if self.registered:
            # Disarm, and so refuse motion at the guard itself: closing a dead connection can
            # take seconds, and the mesh may still deliver commands in that time.
            self._guard.disarm(teleop.STOP_CONTROL_LOST)
            self._registered.clear()

    async def _heartbeat(self, channel: ControlChannel, reply: Registered) -> None:
        """Send heartbeats at the interval the cloud service announced, while registered.

        An acknowledgement missing for ``heartbeat_timeout``, or a send that fails, counts as a lost
        connection: disarm, then close the channel.
        """
        while self.registered:
            # Sleep one interval, or less if the acknowledgement deadline comes first.
            remaining = reply.heartbeat_timeout - (self._clock() - self._last_ack)
            await asyncio.sleep(max(0.0, min(reply.heartbeat_interval, remaining)))
            # Nothing acknowledged within ``heartbeat_timeout``: the connection counts as lost.
            if self._clock() - self._last_ack >= reply.heartbeat_timeout:
                _LOG.warning("heartbeat acknowledgement timed out")
                break
            # Send the next numbered heartbeat. The send must also finish before that deadline.
            self._seq += 1
            try:
                await wait_for(
                    channel.send(Heartbeat(self._seq)),
                    reply.heartbeat_timeout - (self._clock() - self._last_ack),
                )
            except (ChannelClosed, asyncio.TimeoutError) as exc:
                _LOG.warning("heartbeat send failed: %s", exc)
                break
        # Stop the motors first, then close the channel, which ends the read loop.
        self._control_lost()
        await channel.close()

    async def _read(self, channel: ControlChannel) -> None:
        """Read control messages until the registration ends.

        Record heartbeat acknowledgements, log errors, and hand every other message to the session
        participant. A closed channel raises ``ChannelClosed``.
        """
        participant = self._participant
        assert participant is not None
        while self.registered:
            # Wait for the next message. ``close`` can cut the wait short. Skip a message that
            # cannot be decoded: the channel stays usable.
            try:
                msg = await self._interruptible(channel.receive())
            except ProtocolError as exc:
                _LOG.warning("ignored malformed control message: %s", exc)
                continue
            if self._closing:
                # close() cancels the receive, and a cancellation that arrives in the turn in
                # which the message completed it does nothing. A shutdown starts no session.
                return
            # An acknowledgement restarts the heartbeat timeout, an error is only logged, and the
            # participant handles everything else.
            if isinstance(msg, HeartbeatAck):
                self._last_ack = self._clock()
            elif isinstance(msg, Error):
                _LOG.warning("cloud error %s: %s", msg.code, msg.message)
            else:
                # A handler can wait on a send the cloud service never reads. close() must be
                # able to end that wait too. The session it leaves is ended by _connection.
                await self._interruptible(participant.handle(msg))

    def _configure(self, session: MeshSession, offer: SessionOffer) -> None:
        """Set the robot up for an offered session: the participant's ``configure`` hook.

        A lease that is not positive or exceeds ``max_command_ttl`` raises ``ConfigError``, which
        fails the session. Commands go to ``_command``, every status carries the guard's state, and
        a lost peer reaches ``_peer_lost``.
        """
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
        """Arm the guard and start the sensor loop: the participant's ``on_active`` hook.

        A status with ``armed`` set goes out at once, since the User sends no motion command before
        it sees one. Nothing happens if the robot lost its registration meanwhile, or if the sensor
        loop already runs.
        """
        if not self.registered or self._sensor_tasks is not None:
            return
        self._guard.arm(self._ttl)
        self._sensor_tasks = TaskSet(_LOG)
        await session.publish_status()
        self._sensor_tasks.spawn(self._samples(session), name="robot-sensor")

    async def _samples(self, session: MeshSession) -> None:
        """Publish one sensor reading every ``sensor_interval`` until cancelled.

        A failed read goes out as a null state.
        """
        # Sample at once, then on a fixed schedule of the event loop's clock.
        loop = asyncio.get_running_loop()
        interval = self._config.sensor_interval
        deadline = loop.time()
        failures = 0  # reads that failed in a row
        while True:
            # Read the sensor. A read that raises leaves ``state`` at None.
            state: float | None = None
            try:
                state = self._sensor.read()
            except Exception:
                # The sample goes out with a null state, which the Player classifies as
                # invalid. The peers see that the sensor failed and the robot is still there.
                if failures == 0:
                    _LOG.error("sensor read failed, publishing null samples", exc_info=True)
                failures += 1
            # After a run of failures, log once that the sensor works again.
            else:
                if failures:
                    _LOG.warning("sensor read succeeded again after %d failed reads", failures)
                failures = 0
            # Publish the reading, or null after a failed read.
            await session.publish(Topic.SENSOR, {"state": state})
            # Skip missed samples after a stall and keep the original sampling phase.
            deadline += max(1, math.floor((loop.time() - deadline) / interval) + 1) * interval
            await asyncio.sleep(max(0.0, deadline - loop.time()))

    async def _end(self, reason: str, detail: str) -> None:
        """Disarm the guard and stop the sensor loop: the participant's ``on_end`` hook.

        It also waits for the safety notices still queued, so they go out before the mesh publishes
        its offline status.
        """
        self._guard.disarm(teleop.STOP_SESSION_CLOSED)
        if self._sensor_tasks is not None:
            await self._sensor_tasks.close()
            self._sensor_tasks = None
        # Drain the watchdog's queued callbacks before the mesh sends its offline status.
        await asyncio.sleep(0)
        if self._notices:
            await asyncio.gather(*self._notices, return_exceptions=True)

    def _status(self) -> dict[str, Any]:
        """The robot's fields for every status message, read from a snapshot of the guard.

        ``fault`` appears only while a stop is pending.
        """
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
        """Run one command message through the guard and report the outcome on ``status``.

        A rejection goes out as ``command_rejected``, and a stop or a motion that reached the driver
        as ``command_executed``. A command that only extends the running motion gets no answer.
        """
        # Parse the command and run it. Motion also needs a live registration with the cloud
        # service.
        try:
            command = teleop.parse_command(message.payload)
            if command.is_motion and not self.registered:
                raise CommandRejected(teleop.REJECT_NOT_ARMED, "control connection is closed")
            result = self._guard.execute(command)
        # Name the reason and the command's sequence number, so the User can tell which command
        # failed.
        except teleop.CommandError as exc:
            _LOG.warning("rejected command %d: %s", message.seq, exc)
            await session.publish_status(
                event=teleop.EVENT_COMMAND_REJECTED,
                reason=exc.reason,
                detail=exc.detail,
                command_seq=message.seq,
            )
        # The User matches ``command_executed`` to its command by ``command_seq``.
        else:
            if not result.renewed:
                await session.publish_status(
                    event=teleop.EVENT_COMMAND_EXECUTED, command_seq=message.seq
                )

    def _peer_lost(self, role: Role) -> None:
        """Make a safety stop when the User is lost while the guard is armed.

        A lost Player changes nothing.
        """
        # Losing the Player costs the processed stream and nothing else. Losing the operator
        # means nobody is watching the robot. A disarmed guard has already stopped.
        if role is Role.USER and self._guard.snapshot().armed:
            self._guard.safety_stop(teleop.STOP_USER_LOST)

    def _safety_notice(self, event: SafetyStop) -> None:
        """Pass a safety stop to the event loop: the guard's ``on_safety_stop`` callback.

        It can run on the watchdog thread, so it only schedules ``_queue_notice`` with the session
        current now.
        """
        loop = self._loop
        if loop is not None:
            loop.call_soon_threadsafe(self._queue_notice, self.session, event)

    def _queue_notice(self, session: MeshSession | None, event: SafetyStop) -> None:
        """Publish the stop as a ``safety_stop`` event, in a task that ``_end`` waits for.

        Nothing goes out unless the stop's session is still the current one.
        """
        if session is not None and session is self.session:
            task = asyncio.create_task(
                session.publish_status(event=teleop.EVENT_SAFETY_STOP, reason=event.reason),
                name="robot-safety-status",
            )
            self._notices.add(task)
            task.add_done_callback(self._notice_done)

    def _notice_done(self, task: asyncio.Task[int]) -> None:
        """Forget a finished notice task, and log a publish that failed."""
        self._notices.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            _LOG.warning("could not publish safety stop: %s", error)
