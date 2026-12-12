"""``benchmarks.latency``: the arithmetic and the accounting, without any socket."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import time
from collections.abc import AsyncIterator
from dataclasses import asdict
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock

import pytest

from benchmarks import latency
from benchmarks.latency import (
    MIN_SAMPLES_P95,
    MIN_SAMPLES_P99,
    NS_PER_MS,
    OPEN_FILES_BASE,
    PipelineProbe,
    ProbeSensor,
    Samples,
    cloud_config,
    counted,
    delivery,
    measure,
    open_files_needed,
    summarize,
)
from cloud_service.config import CloudConfig
from common.mesh import MeshMessage
from common.topics import Role, Topic, topic_name
from tests.helpers import ROBOT_ID
from user.session import DataHandler, UserSession


def ms(*values: float) -> list[int]:
    """Turn values in milliseconds into the whole nanosecond samples that ``summarize`` takes."""
    return [int(value * NS_PER_MS) for value in values]


def test_a_scenario_without_samples_reports_no_number() -> None:
    """A scenario with no samples reports no latency numbers, says so in its line, and still turns
    into valid JSON.
    """
    result = summarize("silent", 10, [], "0/10 delivered")
    assert (result.p50_ms, result.p95_ms, result.p99_ms, result.max_ms) == (None,) * 4
    assert (result.sent, result.received) == (10, 0)
    # A latency of zero would read like a very good result.
    assert result.line() == "- silent: no samples (0/10 delivered)"
    json.dumps(asdict(result), allow_nan=False)  # the report file stays valid JSON


def test_a_few_samples_get_a_median_and_a_maximum_only() -> None:
    """With only a few samples the report has a median and a maximum, and leaves out the 95th and
    99th percentiles.
    """
    result = summarize("setup", 3, ms(4.0, 2.0, 9.0), "three sessions")
    assert (result.p50_ms, result.max_ms) == (4.0, 9.0)
    assert (result.p95_ms, result.p99_ms) == (None, None)
    assert result.line() == "- setup: p50 4.000 ms, max 9.000 ms (three sessions)"


def test_each_percentile_appears_once_enough_samples_support_it() -> None:
    """The 95th percentile appears once there are ``MIN_SAMPLES_P95`` samples and the 99th once
    there are ``MIN_SAMPLES_P99``. The order of the samples makes no difference.
    """
    samples = ms(*range(1, MIN_SAMPLES_P99 + 1))  # 1 ms, 2 ms and so on up to 100 ms
    # Summarize slices of the samples just below and at the 95th threshold and just below the 99th
    # threshold. Then summarize the whole set (which is at the 99th threshold) in reverse order, to
    # show that the input order does not matter.
    too_few_for_p95 = summarize("x", 0, samples[: MIN_SAMPLES_P95 - 1], "")
    enough_for_p95 = summarize("x", 0, samples[:MIN_SAMPLES_P95], "")
    too_few_for_p99 = summarize("x", 0, samples[: MIN_SAMPLES_P99 - 1], "")
    everything = summarize("x", 0, list(reversed(samples)), "")

    # Below its threshold a percentile is missing. At the threshold it appears.
    assert too_few_for_p95.p95_ms is None
    assert (enough_for_p95.p95_ms, enough_for_p95.p99_ms) == (19.0, None)
    assert too_few_for_p99.p99_ms is None
    assert (everything.p50_ms, everything.p95_ms, everything.p99_ms, everything.max_ms) == (
        50.5,
        95.0,
        99.0,
        100.0,
    )
    assert "p95 95.000 ms, p99 99.000 ms" in everything.line()


def test_counts_read_as_english() -> None:
    """``counted`` writes the noun in the singular for a count
    of one and in the plural otherwise.
    """
    assert counted(1, "session") == "1 session"
    assert counted(8, "user") == "8 users"


class FakeSession:
    """Stands in for the user's session: hands the probe whatever the test calls an answer."""

    def __init__(self) -> None:
        """Start with no handlers registered."""
        self.handlers: dict[Topic, DataHandler] = {}

    def on_data(self, topic: Topic, handler: DataHandler) -> None:
        """Remember the handler for a topic, so that ``answer`` can call it."""
        self.handlers[topic] = handler

    def answer(self, state: object) -> None:
        """Hand the handler of ``Topic.PROCESSED`` an answer that carries ``state``, as if the
        Player had sent it.
        """
        message = MeshMessage(
            topic=Topic.PROCESSED,
            topic_name=topic_name(ROBOT_ID, Topic.PROCESSED),
            sender=Role.PLAYER,
            seq=1,
            ts_ns=0,
            payload={"state": state, "status": "normal"},
        )
        self.handlers[Topic.PROCESSED](message)


def test_the_probe_sensor_numbers_its_samples() -> None:
    """``ProbeSensor`` numbers its samples 0.0, 1.0, 2.0 and so on, and records the time of each
    reading in order.
    """
    sensor = ProbeSensor()
    assert [sensor.read() for _ in range(3)] == [0.0, 1.0, 2.0]
    assert sensor.taken_ns == sorted(sensor.taken_ns)
    assert len(sensor.taken_ns) == 3


def test_the_probe_counts_what_the_robot_sent_inside_its_window() -> None:
    """``PipelineProbe`` counts as sent the samples taken between ``begin`` and ``end``.

    It keeps a latency only for samples in that window whose answer carries a float with a whole
    value as its state. A second answer to the same sample is not counted again.
    """
    sensor = ProbeSensor()
    session = FakeSession()
    probe = PipelineProbe(cast(UserSession, session), sensor)

    # Take three samples as a warm up, answer one of them, and open the window.
    for _ in range(3):
        sensor.read()  # samples 0 to 2: the warm up
    session.answer(0.0)
    probe.begin()
    # Take four samples inside the window, close it, and take one more after it.
    for _ in range(4):
        sensor.read()  # samples 3 to 6: the measured window
    probe.end()
    sensor.read()  # sample 7: taken after the window closed
    # 3 and 5 are answered, 5 twice. Everything else is outside the window or no sample.
    for state in (3.0, 5.0, 5.0, 2.0, 7.0, 99.0, -1.0, 4.5, "6", None, True, float("nan")):
        session.answer(state)

    # Only the four samples inside the window count as sent, and only the two answered ones have a
    # latency.
    assert probe.sent == 4
    assert len(probe.samples) == 2  # samples 4 and 6 got no answer, so they count as lost
    assert all(sample >= 0 for sample in probe.samples)


def test_the_open_files_a_run_needs_follow_its_largest_scenario() -> None:
    """The number of open files a run needs follows its largest scenario.

    It grows with the session count, has a base for an empty list, and stays above what eight
    sessions were measured to hold.
    """
    assert open_files_needed([1, 4, 8]) == open_files_needed([8])
    assert open_files_needed([8]) > open_files_needed([1])
    assert open_files_needed([]) == OPEN_FILES_BASE
    # Eight sessions held 368 open files on Linux. The estimate has to stay above that.
    assert open_files_needed([8]) > 368


def test_a_run_that_may_not_open_enough_files_says_so_and_does_not_start(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A run that may not open enough files prints an explanation on the error stream that names the
    largest session count and the limit, and returns ``EXIT_CONFIG`` without starting the run.
    """
    # libzmq aborts the process when it cannot open a file. The run must refuse first.
    monkeypatch.setattr(latency, "open_file_shortfall", lambda needed: 256)
    monkeypatch.setattr(latency, "run", Mock(side_effect=AssertionError("the run started")))
    assert latency.main(["--sessions", "1", "8"]) == latency.EXIT_CONFIG
    message = capsys.readouterr().err
    assert "8 sessions" in message
    assert "may open 256" in message
    assert "--sessions" in message  # smaller numbers need fewer files


def test_the_file_limit_message_says_the_hard_limit_has_to_rise(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The file limit message tells the reader to raise the hard limit with ``ulimit -Hn``, since
    the program already raised the soft limit as far as it goes. It also names the macOS setting.
    """
    # The program raised its soft limit as far as it could before it wrote this.
    monkeypatch.setattr(latency, "open_file_shortfall", lambda needed: 256)
    monkeypatch.setattr(latency, "run", Mock(side_effect=AssertionError("the run started")))
    assert latency.main(["--sessions", "8"]) == latency.EXIT_CONFIG
    message = capsys.readouterr().err
    assert "hard limit" in message
    assert f"ulimit -Hn {open_files_needed([8])}" in message
    assert "ulimit -n" not in message  # that raises the soft limit again, which is at its top
    assert "kern.maxfilesperproc" in message  # the cap on macOS, where no hard limit is set


def test_a_run_without_a_scale_scenario_can_still_report_a_file_limit(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A run with an empty session list still reports a file limit, using the base number of open
    files.
    """
    monkeypatch.setattr(latency, "open_file_shortfall", lambda needed: 64)
    monkeypatch.setattr(latency, "run", Mock(side_effect=AssertionError("the run started")))
    assert latency.main(["--sessions"]) == latency.EXIT_CONFIG  # an empty list skips the scale
    message = capsys.readouterr().err
    assert f"about {OPEN_FILES_BASE} open files" in message
    assert "may open 64" in message
    assert "hard limit" in message


@pytest.mark.parametrize("sessions", [1, 8, 85, 86, 100, 500])
def test_the_cloud_of_the_benchmark_accepts_the_connections_of_all_its_sessions(
    sessions: int,
) -> None:
    """The cloud service of the benchmark has room for every session of the run.

    Each session holds three connections: a robot, a user and a Player.
    """
    config = cloud_config(sessions)
    assert config.max_sessions >= sessions
    # Each session holds a robot, a user and a Player connection to the cloud service.
    assert config.max_connections >= 3 * sessions


def test_a_small_run_keeps_the_default_limits_of_the_cloud_service() -> None:
    """A run of one session keeps the default session and connection limits of ``CloudConfig``."""
    config = cloud_config(1)
    assert config.max_sessions == CloudConfig.max_sessions
    assert config.max_connections == CloudConfig.max_connections


def test_delivery_names_the_rate_of_what_arrived_in_the_time_it_took() -> None:
    """``delivery`` reports what arrived, what was lost, and
    the arrival rate over the given time.
    """
    assert delivery(100, 50, 0.5) == "50/100 delivered, 50 lost, 100 msg/s"
    assert delivery(10, 10, 2.0) == "10/10 delivered, 0 lost, 5 msg/s"


@pytest.mark.parametrize("seconds", [0.5, 0.0])
def test_a_run_that_delivered_nothing_prints_no_rate(seconds: float) -> None:
    """A run in which nothing arrived prints no rate, whatever the time span."""
    assert delivery(100, 0, seconds) == "0/100 delivered, 100 lost"


def test_delivery_prints_no_rate_for_a_span_without_length() -> None:
    """A time span of zero length prints no rate, even though messages arrived."""
    assert delivery(3, 3, 0.0) == "3/3 delivered, 0 lost"


async def test_a_burst_that_nothing_answers_prints_no_rate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A burst that nothing answers reports every message as lost, with no latency numbers and no
    rate.
    """
    monkeypatch.setattr(latency, "DRAIN_TIMEOUT", 0.05)
    samples = Samples()
    pending: dict[int, int] = {}

    async def dropping_publish(index: int) -> None:
        """Note the start time of message ``index`` and send it
        nowhere, so no answer ever arrives.
        """
        pending[index] = time.perf_counter_ns()

    result = await measure("lost", 100, 0, dropping_publish, samples, pending)
    assert result.detail == "0/100 delivered, 100 lost"
    assert result.line() == "- lost: no samples (0/100 delivered, 100 lost)"


async def test_the_rate_of_a_slow_link_runs_to_the_last_delivery() -> None:
    """The rate of a slow link is measured up to the last delivery.

    A link that delays each message by 0.2 s reports about 100 messages a second, however fast the
    publish loop was.
    """
    # The link delivers every message 0.2 s after it was published.
    delay = 0.2
    samples = Samples()
    pending: dict[int, int] = {}
    loop = asyncio.get_running_loop()

    def deliver(index: int) -> None:
        """Record the arrival of message ``index`` as the receiving end would."""
        samples.add(pending.pop(index))

    async def slow_link(index: int) -> None:
        """Note the start time of message ``index`` and deliver it after ``delay`` seconds."""
        pending[index] = time.perf_counter_ns()
        loop.call_later(delay, deliver, index)

    # Send the warm up messages and then 20 more through the slow link.
    result = await measure("slow", 20, 0, slow_link, samples, pending)
    assert (result.sent, result.received) == (20, 20)
    # The publish loop of an unpaced burst ends within milliseconds, and the send rate is in
    # the tens of thousands. Nothing arrives before the delay is over, so the rate of what
    # arrived is about 100 per second. The bound allows twice that for the timer resolution.
    rate = float(re.search(r"(\d+) msg/s", result.detail)[1])  # type: ignore[index]
    assert 0 < rate <= 20 / (delay / 2)


class FakeFleet:
    """Stands in for the real fleet of ``bench_scale``: no cloud service, no Player process."""

    def __init__(self, url: str, size: int, sensor_interval: float) -> None:
        """Create one probe sensor and one fake session for each of ``size`` robots.

        The URL and the interval are ignored.
        """
        self.sensors = [ProbeSensor() for _ in range(size)]
        self.sessions = [FakeSession() for _ in range(size)]

    async def start(self) -> None:
        """Do nothing, since no robot or user needs starting."""
        pass

    async def connect(self, index: int, timings: list[int]) -> FakeSession:
        """Note a connect time of one millisecond and return the fake session at ``index``."""
        timings.append(NS_PER_MS)
        return self.sessions[index]

    async def close(self) -> None:
        """Do nothing, since nothing was started."""
        pass

    def answered_samples(self, count: int) -> None:
        """Read ``count`` samples from the first sensor and answer each one on the first session, as
        a Player would.
        """
        for _ in range(count):
            self.sessions[0].answer(self.sensors[0].read())


@contextlib.asynccontextmanager
async def fake_serve(config: CloudConfig) -> AsyncIterator[SimpleNamespace]:
    """Stand in for the cloud service: start nothing and yield an object that has a made up URL."""
    yield SimpleNamespace(url="ws://fake")


async def test_the_scale_rate_divides_by_the_measured_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rate of the scale scenario divides the answers by the measured length of the window.

    A stall of the event loop makes that window longer than the length asked for, and the rate
    follows it.
    """
    fleets: list[FakeFleet] = []
    stall = 0.3
    begin = PipelineProbe.begin

    def open_window_then_stall(probe: PipelineProbe) -> None:
        """Open the window as usual, then queue three answers and
        a stall that outlasts the window.
        """
        begin(probe)
        # Both run at the first wait after the window opens: three answered samples, then a
        # stall that holds the event loop past the end of the nominal window.
        loop = asyncio.get_running_loop()
        loop.call_soon(fleets[0].answered_samples, 3)
        loop.call_soon(time.sleep, stall)

    def make_fleet(url: str, size: int, sensor_interval: float) -> FakeFleet:
        """Build a fake fleet and keep it where the test can reach it."""
        fleets.append(FakeFleet(url, size, sensor_interval))
        return fleets[0]

    # Swap the real fleet, the cloud service and the start of the window for the fakes.
    monkeypatch.setattr(latency, "Fleet", make_fleet)
    monkeypatch.setattr(latency, "serve", fake_serve)
    monkeypatch.setattr(PipelineProbe, "begin", open_window_then_stall)

    # Run one session for a nominal window of 0.1 s at 20 Hz.
    results = await latency.bench_scale(1, 0.1, 20.0, 0.0)

    # The second result is the pipeline one, which carries the rate.
    system = results[1]
    assert (system.sent, system.received) == (3, 3)
    rate = float(re.search(r"(\d+) msg/s", system.detail)[1])  # type: ignore[index]
    # Three answers in a window that lasted at least the stall. The nominal 0.1 s gives 30.
    assert 0 < rate <= 3 / stall


def test_cleared_samples_forget_the_time_of_the_last_arrival() -> None:
    """Clearing ``Samples`` also resets the time of the last arrival to zero."""
    samples = Samples()
    samples.add(time.perf_counter_ns())
    assert samples.last_arrival_ns > 0
    samples.clear()
    # A measurement in which nothing arrives must not see the warm up's last arrival.
    assert (len(samples), samples.last_arrival_ns) == (0, 0)
