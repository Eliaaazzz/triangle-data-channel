"""Latency and setup time benchmarks: ``python -m benchmarks.latency``.

Two groups of scenarios.

Mesh scenarios run the three pub/sub nodes of one session inside this process, on real
ZeroMQ sockets over loopback. They isolate the data plane: one hop, the two hop pipeline and
the command round trip. All three nodes share one event loop, so every number includes
Python scheduling. Read them as an upper bound for the loopback path.

System scenarios run the whole stack: a cloud service on a real WebSocket, one real Player
process per session, and the real robot and user clients. They report session setup time
and the pipeline latency through a Player that lives in another process.

Clocks: every scenario uses the monotonic clock of this process, for the start and for the
end of each sample. The publisher and the final receiver always live here, also when the
path crosses a Player process. Mesh scenarios pair a message with its answer by sequence
number. The system pipeline pairs them by value: its sensor reports the number of each
sample, and the Player copies that value into its answer (``ProbeSensor``).

Accounting: "sent" is counted where messages are produced, "received" where the last hop
ends, so a loss anywhere on the path shows up as a loss. The first messages of a scenario
are sent and thrown away, because the first use of a code path is slow. A percentile is
printed only when enough samples support it.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import platform
import statistics
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass

import zmq

from cloud_service.app import serve
from cloud_service.config import CloudConfig
from cloud_service.player.processing import Thresholds, process
from common import teleop
from common.config import ClientNetworkConfig
from common.control import websocket_connector
from common.limits import open_file_shortfall
from common.logging_utils import setup_logging
from common.mesh import MeshMessage, MeshSession, MeshTimings
from common.pubsub.zmq_node import ZmqOptions, ZmqTransport
from common.topics import Role, Topic
from robot.agent import RobotAgent
from robot.config import RobotConfig
from robot.jetbot import FakeJetBot
from robot.safety import MotionGuard
from user.client import UserClient
from user.config import UserConfig
from user.session import UserSession

HOST = "127.0.0.1"
ROBOT_ID = "bench-robot"
SESSION_ID = "bench-session"
SENSOR_PAYLOAD = {"state": 25.5}
NS_PER_MS = 1_000_000
NS_PER_S = 1_000_000_000
# Messages sent and thrown away before each measurement: first use of a code path is slow.
WARMUP = 50
# Sessions set up and thrown away first: they load the Player's files into the OS cache.
SETUP_WARMUP_ROUNDS = 1
DRAIN_TIMEOUT = 5.0
READY_TIMEOUT = 15.0
# With fewer samples the percentile is the maximum under another name.
MIN_SAMPLES_P95 = 20
MIN_SAMPLES_P99 = 100
EXIT_OK = 0
EXIT_CONFIG = 2
# Open files of this process before any session of the scale scenario exists.
OPEN_FILES_BASE = 128
# Open files one session of the scale scenario adds here: a robot node, a user node, five
# ends of control connections and the Player's lifeline. Measured on Linux: 368 open files
# with 8 sessions, 144 of them the eventfds libzmq wakes its threads with. macOS uses a pair
# of sockets for each of those, so the estimate leaves room for it.
# 368 open files for 8 sessions is 46 each on Linux, and 80 leaves room for the pairs on macOS.
OPEN_FILES_PER_SESSION = 80
# Control connections to the cloud service that one session holds: robot, user and Player.
CONNECTIONS_PER_SESSION = 3

Publish = Callable[[int], Awaitable[None]]


@dataclass(frozen=True)
class Result:
    """Latencies of one scenario. A value the samples do not support is None."""

    name: str
    sent: int
    received: int
    p50_ms: float | None
    p95_ms: float | None
    p99_ms: float | None
    max_ms: float | None
    detail: str

    def line(self) -> str:
        values = {"p50": self.p50_ms, "p95": self.p95_ms, "p99": self.p99_ms, "max": self.max_ms}
        shown = [f"{label} {value:.3f} ms" for label, value in values.items() if value is not None]
        return f"- {self.name}: {', '.join(shown) or 'no samples'} ({self.detail})"


def summarize(name: str, sent: int, samples_ns: Sequence[int], detail: str) -> Result:
    ordered = sorted(samples_ns)

    def percentile(fraction: float, needed: int) -> float | None:
        """Nearest rank on the sorted samples. None with fewer than ``needed`` of them."""
        if len(ordered) < needed:
            return None
        return ordered[round(fraction * (len(ordered) - 1))] / NS_PER_MS

    return Result(
        name=name,
        sent=sent,
        received=len(ordered),
        p50_ms=statistics.median(ordered) / NS_PER_MS if ordered else None,
        p95_ms=percentile(0.95, MIN_SAMPLES_P95),
        p99_ms=percentile(0.99, MIN_SAMPLES_P99),
        max_ms=ordered[-1] / NS_PER_MS if ordered else None,
        detail=detail,
    )


class Samples(list[int]):
    """Latencies in ns of the messages that arrived, and the time the last of them arrived."""

    last_arrival_ns = 0

    def add(self, started_ns: int) -> None:
        self.last_arrival_ns = time.perf_counter_ns()
        self.append(self.last_arrival_ns - started_ns)

    def clear(self) -> None:
        super().clear()
        self.last_arrival_ns = 0


def counted(count: int, noun: str) -> str:
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def delivery(sent: int, received: int, seconds: float) -> str:
    """Count what arrived and what was lost, and the rate of the arrivals.

    ``seconds`` runs from the first publish to the last delivery. A run that delivered
    nothing has no rate.
    """
    counts = f"{received}/{sent} delivered, {sent - received} lost"
    if received == 0 or seconds <= 0:
        return counts
    return f"{counts}, {received / seconds:.0f} msg/s"


# ------------------------------------------------------------------------- mesh scenarios


class Mesh:
    """Robot, User and Player sessions of one session, fully linked over real sockets."""

    def __init__(self, sessions: dict[Role, MeshSession]) -> None:
        self.sessions = sessions

    @classmethod
    async def open(cls, *, secure: bool) -> Mesh:
        transport = ZmqTransport(ZmqOptions(bind_host=HOST, secure=secure))
        identities = {role: transport.new_identity() for role in Role}
        sessions = {
            role: MeshSession(
                role=role,
                robot_id=ROBOT_ID,
                session_id=SESSION_ID,
                node=transport.create_node(identities[role]),
                peers={other: identities[other].public_key for other in Role if other is not role},
                timings=MeshTimings(),
                label="bench",
                quiet_heartbeats=True,
            )
            for role in Role
        }
        endpoints = {role: await session.start() for role, session in sessions.items()}
        for role, session in sessions.items():
            for other in Role:
                if other is not role:
                    await session.connect_peer(other, endpoints[other])
        await asyncio.gather(*(s.wait_ready(READY_TIMEOUT) for s in sessions.values()))
        return cls(sessions)

    async def close(self) -> None:
        await asyncio.gather(*(session.close() for session in self.sessions.values()))


async def paced(count: int, rate: float, publish: Publish) -> None:
    """Call ``publish(i)`` ``count`` times at ``rate`` per second.

    ``rate`` 0 means as fast as possible. Waiting spins on ``sleep(0)``: the event loop keeps
    running, and the pace does not depend on the timer resolution of the platform.
    """
    started = time.perf_counter()
    for index in range(count):
        if rate > 0:
            target = started + index / rate
            while time.perf_counter() < target:
                await asyncio.sleep(0)
        await publish(index)
        await asyncio.sleep(0)


async def drained(samples: Sequence[int], expected: int) -> None:
    deadline = time.perf_counter() + DRAIN_TIMEOUT
    while len(samples) < expected and time.perf_counter() < deadline:
        await asyncio.sleep(0.01)


async def measure(
    name: str,
    count: int,
    rate: float,
    publish: Publish,
    samples: Samples,
    pending: dict[int, int],
) -> Result:
    """Warm up, forget the warm up, then time ``count`` messages.

    The rate in the detail is what arrived, divided by the time from the first publish to
    the last delivery.
    """
    await paced(WARMUP, rate, publish)
    await drained(samples, WARMUP)
    samples.clear()
    pending.clear()
    first_publish_ns = time.perf_counter_ns()
    await paced(count, rate, publish)
    await drained(samples, count)
    seconds = (samples.last_arrival_ns - first_publish_ns) / NS_PER_S
    return summarize(name, count, samples, delivery(count, len(samples), seconds))


async def bench_link(mesh: Mesh, name: str, count: int, rate: float) -> Result:
    """One hop: the Robot publishes a sensor sample, the User receives it."""
    robot, user = mesh.sessions[Role.ROBOT], mesh.sessions[Role.USER]
    sent: dict[int, int] = {}
    samples = Samples()

    def on_sensor(message: MeshMessage) -> None:
        started = sent.pop(message.seq, None)
        if started is not None:
            samples.add(started)

    async def publish(_: int) -> None:
        # The next sequence number is known before the send, so the receiver can never
        # see a sample whose start time is not recorded yet.
        sent[robot.stats.sent[Topic.SENSOR] + 1] = time.perf_counter_ns()
        await robot.publish(Topic.SENSOR, SENSOR_PAYLOAD)

    user.on(Topic.SENSOR, on_sensor)
    mesh.sessions[Role.PLAYER].on(Topic.SENSOR, lambda message: None)
    return await measure(name, count, rate, publish, samples, sent)


async def bench_pipeline(mesh: Mesh, count: int, rate: float) -> Result:
    """Two hops plus processing: Robot sensor, Player classifies, User gets the result."""
    robot, user, player = (mesh.sessions[role] for role in (Role.ROBOT, Role.USER, Role.PLAYER))
    sent: dict[int, int] = {}
    samples = Samples()
    thresholds = Thresholds()

    async def on_sensor(message: MeshMessage) -> None:
        await player.publish(Topic.PROCESSED, process(message.payload, thresholds), ref=message.seq)

    def on_processed(message: MeshMessage) -> None:
        started = sent.pop(message.ref, None) if message.ref is not None else None
        if started is not None:
            samples.add(started)

    async def publish(_: int) -> None:
        sent[robot.stats.sent[Topic.SENSOR] + 1] = time.perf_counter_ns()
        await robot.publish(Topic.SENSOR, SENSOR_PAYLOAD)

    player.on(Topic.SENSOR, on_sensor)
    user.on(Topic.SENSOR, lambda message: None)
    user.on(Topic.PROCESSED, on_processed)
    name = "pipeline sensor -> processed at the user, 2 hops, in process"
    return await measure(name, count, rate, publish, samples, sent)


async def bench_command(mesh: Mesh, count: int, rate: float) -> Result:
    """Round trip: User command, Robot executes it on the guard, User sees the status event."""
    robot, user = mesh.sessions[Role.ROBOT], mesh.sessions[Role.USER]
    sent: dict[int, int] = {}
    samples = Samples()
    guard = MotionGuard(FakeJetBot(), lease_ttl=60.0, default_speed=0.5)
    guard.arm()
    commands = (teleop.FORWARD, teleop.LEFT)  # alternate, so each one reaches the motors

    async def on_command(message: MeshMessage) -> None:
        guard.execute(teleop.parse_command(message.payload))
        await robot.publish_status(event=teleop.EVENT_COMMAND_EXECUTED, command_seq=message.seq)

    def on_status(message: MeshMessage) -> None:
        if message.sender is not Role.ROBOT:
            return
        started = sent.pop(message.payload.get("command_seq", -1), None)
        if started is not None:
            samples.add(started)

    async def publish(index: int) -> None:
        sent[user.stats.sent[Topic.COMMAND] + 1] = time.perf_counter_ns()
        await user.publish(Topic.COMMAND, {"command": commands[index % 2], "epoch": 0})

    robot.on(Topic.COMMAND, on_command)
    user.on(Topic.STATUS, on_status)
    try:
        name = "command round trip user -> robot -> user"
        return await measure(name, count, rate, publish, samples, sent)
    finally:
        guard.close()


# ----------------------------------------------------------------------- system scenarios


class ProbeSensor:
    """A sensor whose reading is the number of the sample: 0.0, 1.0, 2.0 and so on.

    The Player copies ``state`` into its answer. Whoever receives the answer can therefore
    tell which sample it belongs to and look up when the robot took it. The number of
    readings is also the number of samples the robot really sent. The status the Player
    assigns grows with the number, and classifying costs the same for every status.
    """

    def __init__(self) -> None:
        self.taken_ns: list[int] = []

    def read(self) -> float:
        self.taken_ns.append(time.perf_counter_ns())
        return float(len(self.taken_ns) - 1)


class PipelineProbe:
    """Times the pipeline of one session through its real Player process.

    A sample runs from the sensor reading on the robot to the arrival of the processed
    answer at the user. Only samples the robot took inside the window between ``begin()``
    and ``end()`` count, whether their answer arrived or not.
    """

    def __init__(self, session: UserSession, sensor: ProbeSensor) -> None:
        self._sensor = sensor
        self._latency_ns: dict[int, int] = {}
        self._first = 0
        self._window = range(0)
        session.on_data(Topic.PROCESSED, self._on_processed)

    def _on_processed(self, message: MeshMessage) -> None:
        now = time.perf_counter_ns()
        state = message.payload.get("state")
        if not isinstance(state, float) or not state.is_integer():
            return
        number = int(state)
        if 0 <= number < len(self._sensor.taken_ns):
            self._latency_ns.setdefault(number, now - self._sensor.taken_ns[number])

    def begin(self) -> None:
        self._first = len(self._sensor.taken_ns)

    def end(self) -> None:
        self._window = range(self._first, len(self._sensor.taken_ns))

    @property
    def sent(self) -> int:
        return len(self._window)

    @property
    def samples(self) -> list[int]:
        return [self._latency_ns[n] for n in self._window if n in self._latency_ns]


async def answered(probes: Sequence[PipelineProbe]) -> None:
    """Give the answers that are still on their way a moment to arrive."""
    deadline = time.perf_counter() + DRAIN_TIMEOUT
    while time.perf_counter() < deadline:
        if all(len(probe.samples) == probe.sent for probe in probes):
            return
        await asyncio.sleep(0.01)


class Fleet:
    """A cloud service with real Player processes, ``size`` robots and ``size`` users."""

    def __init__(self, url: str, size: int, sensor_interval: float) -> None:
        network = ClientNetworkConfig(cloud_url=url)
        self.robot_ids = [f"{ROBOT_ID}-{index}" for index in range(size)]
        self.sensors = [ProbeSensor() for _ in self.robot_ids]
        self.agents = [
            RobotAgent(
                RobotConfig(
                    robot_id,
                    network=network,
                    sensor_interval=sensor_interval,
                    quiet_heartbeats=True,
                ),
                transport=ZmqTransport.for_hosts(HOST),
                connect=websocket_connector(url),
                sensor=sensor,
            )
            for robot_id, sensor in zip(self.robot_ids, self.sensors, strict=True)
        ]
        self.users = [
            UserClient(
                UserConfig(user_id=f"bench-user-{index}", network=network, quiet_heartbeats=True),
                transport=ZmqTransport.for_hosts(HOST),
                connect=websocket_connector(url),
            )
            for index in range(size)
        ]
        self._running: list[asyncio.Future[None]] = []

    async def start(self) -> None:
        self._running = [asyncio.ensure_future(agent.run()) for agent in self.agents]
        await asyncio.gather(*(agent.wait_registered(READY_TIMEOUT) for agent in self.agents))
        await asyncio.gather(*(user.start() for user in self.users))

    async def connect(self, index: int, timings: list[int]) -> UserSession:
        before = time.perf_counter_ns()
        session = await self.users[index].connect_robot(self.robot_ids[index])
        timings.append(time.perf_counter_ns() - before)
        return session

    async def close(self) -> None:
        await asyncio.gather(*(user.close() for user in self.users), return_exceptions=True)
        await asyncio.gather(*(agent.close() for agent in self.agents), return_exceptions=True)
        await asyncio.gather(*self._running, return_exceptions=True)


def cloud_config(sessions: int) -> CloudConfig:
    # A Player that is still exiting counts against the limit, so leave the default headroom.
    limit = max(sessions, CloudConfig.max_sessions)
    connections = max(CONNECTIONS_PER_SESSION * limit, CloudConfig.max_connections)
    return CloudConfig(
        dev=True,
        host=HOST,
        port=0,
        log_level="WARNING",
        max_sessions=limit,
        max_connections=connections,
    )


async def bench_setup(rounds: int) -> Result:
    """``connect_robot`` until ``session_active``, one session after the other."""
    samples: list[int] = []
    async with serve(cloud_config(1)) as cloud:
        fleet = Fleet(cloud.url, 1, sensor_interval=1.0)
        try:
            await fleet.start()
            for number in range(SETUP_WARMUP_ROUNDS + rounds):
                await fleet.connect(0, samples if number >= SETUP_WARMUP_ROUNDS else [])
                await fleet.users[0].disconnect()
        finally:
            await fleet.close()
    name = "session setup, connect_robot to session_active, one at a time"
    sessions = counted(rounds, "session")
    detail = f"{sessions} after {SETUP_WARMUP_ROUNDS} unmeasured, one Player process each"
    return summarize(name, rounds, samples, detail)


async def bench_scale(sessions: int, seconds: float, rate: float, warmup: float) -> list[Result]:
    """``sessions`` users connect at the same moment, then all pipelines run side by side.

    The rate in the pipeline detail is the answers to the samples taken in the window, divided
    by the measured length of the window. ``seconds`` is the length asked for.
    """
    setup: list[int] = []
    async with serve(cloud_config(sessions)) as cloud:
        fleet = Fleet(cloud.url, sessions, sensor_interval=1.0 / rate)
        try:
            await fleet.start()
            started = time.perf_counter()
            live = await asyncio.gather(*(fleet.connect(i, setup) for i in range(sessions)))
            all_active = time.perf_counter() - started
            probes = [
                PipelineProbe(session, sensor)
                for session, sensor in zip(live, fleet.sensors, strict=True)
            ]
            await asyncio.sleep(warmup)
            for probe in probes:
                probe.begin()
            window_started = time.perf_counter()
            await asyncio.sleep(seconds)
            window = time.perf_counter() - window_started
            for probe in probes:
                probe.end()
            await answered(probes)
        finally:
            await fleet.close()
    sent = sum(probe.sent for probe in probes)
    samples = [sample for probe in probes for sample in probe.samples]
    side_by_side = counted(sessions, "session")
    return [
        summarize(
            f"session setup, {counted(sessions, 'user')} connecting at once",
            sessions,
            setup,
            f"all active after {all_active:.2f} s",
        ),
        summarize(
            f"pipeline through a real Player process, {side_by_side} at {rate:.0f} Hz each",
            sent,
            samples,
            delivery(sent, len(samples), window),
        ),
    ]


# ---------------------------------------------------------------------------------- main


async def run(args: argparse.Namespace) -> list[Result]:
    results: list[Result] = []
    for secure in (True, False):
        mesh = await Mesh.open(secure=secure)
        try:
            label = "CURVE on" if secure else "CURVE off"
            results.append(
                await bench_link(mesh, f"link robot -> user, {label}", args.count, args.rate)
            )
            if secure:
                results.append(await bench_pipeline(mesh, args.count, args.rate))
                results.append(await bench_command(mesh, args.count, args.rate))
                results.append(
                    await bench_link(mesh, "link robot -> user, unpaced burst", args.burst, 0)
                )
        finally:
            await mesh.close()
    if args.setup_rounds > 0:
        results.append(await bench_setup(args.setup_rounds))
    for sessions in args.sessions:
        results.extend(
            await bench_scale(sessions, args.scale_seconds, args.scale_rate, args.scale_warmup)
        )
    return results


def environment() -> dict[str, str]:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "pyzmq": zmq.__version__,
        "libzmq": zmq.zmq_version(),
    }


def parse_arguments(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--count", type=int, default=2000, help="messages per paced scenario")
    parser.add_argument("--rate", type=float, default=200.0, help="messages per second")
    parser.add_argument("--burst", type=int, default=5000, help="messages in the unpaced burst")
    parser.add_argument("--setup-rounds", type=int, default=10, help="0 skips this scenario")
    parser.add_argument(
        "--sessions",
        type=int,
        nargs="*",
        default=[1, 4, 8],
        help="concurrent session counts for the scale scenario, none skips it",
    )
    parser.add_argument("--scale-seconds", type=float, default=5.0, help="run time per count")
    parser.add_argument("--scale-rate", type=float, default=20.0, help="sensor Hz per robot")
    parser.add_argument(
        "--scale-warmup", type=float, default=1.0, help="unmeasured seconds before each run"
    )
    parser.add_argument("--json", metavar="PATH", help="also write the results to this file")
    parser.add_argument("--log-level", default="ERROR", help="INFO shows the cost of logging")
    return parser.parse_args(argv)


def open_files_needed(sessions: Sequence[int]) -> int:
    """Open files the largest scale scenario of a run needs in this process."""
    return OPEN_FILES_BASE + OPEN_FILES_PER_SESSION * max(sessions, default=0)


def open_files_message(sessions: Sequence[int], needed: int, limit: int) -> str:
    """What to tell a reader whose process may open fewer files than the run needs."""
    largest = f"{max(sessions)} sessions side by side" if sessions else "the benchmark"
    fewer = " Smaller numbers in --sessions need fewer files." if sessions else ""
    return (
        f"Running {largest} takes about {needed} open files, and this process may open "
        f"{limit}. The program has raised its own limit as far as the operating system "
        f"lets it. On Linux the hard limit has to rise (as root: ulimit -Hn {needed}), on "
        f"macOS the kernel setting kern.maxfilesperproc.{fewer}\n"
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_arguments(argv)
    needed = open_files_needed(args.sessions)
    limit = open_file_shortfall(needed)
    if limit is not None:
        # libzmq aborts the process when it cannot open a descriptor. Say so before it does.
        sys.stderr.write(open_files_message(args.sessions, needed, limit))
        return EXIT_CONFIG
    setup_logging(args.log_level)
    logging.getLogger("jetbot").setLevel(logging.WARNING)
    results = asyncio.run(run(args))
    report = [f"- environment: {environment()}", *(result.line() for result in results)]
    sys.stdout.write("\n".join(report) + "\n")
    if args.json:
        with open(args.json, "w", encoding="utf-8") as handle:
            json.dump(
                {"environment": environment(), "results": [asdict(r) for r in results]},
                handle,
                indent=2,
            )
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
