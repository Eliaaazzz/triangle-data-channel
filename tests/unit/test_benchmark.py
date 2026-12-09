"""``benchmarks.latency``: the arithmetic and the accounting, without any socket."""

from __future__ import annotations

import json
from dataclasses import asdict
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
    counted,
    open_files_needed,
    summarize,
)
from common.mesh import MeshMessage
from common.topics import Role, Topic, topic_name
from tests.helpers import ROBOT_ID
from user.session import DataHandler, UserSession


def ms(*values: float) -> list[int]:
    return [int(value * NS_PER_MS) for value in values]


def test_a_scenario_without_samples_reports_no_number() -> None:
    result = summarize("silent", 10, [], "0/10 delivered")
    assert (result.p50_ms, result.p95_ms, result.p99_ms, result.max_ms) == (None,) * 4
    assert (result.sent, result.received) == (10, 0)
    # A latency of zero would read like a very good result.
    assert result.line() == "- silent: no samples (0/10 delivered)"
    json.dumps(asdict(result), allow_nan=False)  # the report file stays valid JSON


def test_a_few_samples_get_a_median_and_a_maximum_only() -> None:
    result = summarize("setup", 3, ms(4.0, 2.0, 9.0), "three sessions")
    assert (result.p50_ms, result.max_ms) == (4.0, 9.0)
    assert (result.p95_ms, result.p99_ms) == (None, None)
    assert result.line() == "- setup: p50 4.000 ms, max 9.000 ms (three sessions)"


def test_each_percentile_appears_once_enough_samples_support_it() -> None:
    samples = ms(*range(1, MIN_SAMPLES_P99 + 1))  # 1 ms, 2 ms and so on up to 100 ms
    too_few_for_p95 = summarize("x", 0, samples[: MIN_SAMPLES_P95 - 1], "")
    enough_for_p95 = summarize("x", 0, samples[:MIN_SAMPLES_P95], "")
    too_few_for_p99 = summarize("x", 0, samples[: MIN_SAMPLES_P99 - 1], "")
    everything = summarize("x", 0, list(reversed(samples)), "")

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
    assert counted(1, "session") == "1 session"
    assert counted(8, "user") == "8 users"


class FakeSession:
    """Stands in for the user's session: hands the probe whatever the test calls an answer."""

    def __init__(self) -> None:
        self.handlers: dict[Topic, DataHandler] = {}

    def on_data(self, topic: Topic, handler: DataHandler) -> None:
        self.handlers[topic] = handler

    def answer(self, state: object) -> None:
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
    sensor = ProbeSensor()
    assert [sensor.read() for _ in range(3)] == [0.0, 1.0, 2.0]
    assert sensor.taken_ns == sorted(sensor.taken_ns)
    assert len(sensor.taken_ns) == 3


def test_the_probe_counts_what_the_robot_sent_inside_its_window() -> None:
    sensor = ProbeSensor()
    session = FakeSession()
    probe = PipelineProbe(cast(UserSession, session), sensor)

    for _ in range(3):
        sensor.read()  # samples 0 to 2: the warm up
    session.answer(0.0)
    probe.begin()
    for _ in range(4):
        sensor.read()  # samples 3 to 6: the measured window
    probe.end()
    sensor.read()  # sample 7: taken after the window closed
    # 3 and 5 are answered, 5 twice. Everything else is outside the window or no sample.
    for state in (3.0, 5.0, 5.0, 2.0, 7.0, 99.0, -1.0, 4.5, "6", None, True, float("nan")):
        session.answer(state)

    assert probe.sent == 4
    assert len(probe.samples) == 2  # samples 4 and 6 got no answer, so they count as lost
    assert all(sample >= 0 for sample in probe.samples)


def test_the_open_files_a_run_needs_follow_its_largest_scenario() -> None:
    assert open_files_needed([1, 4, 8]) == open_files_needed([8])
    assert open_files_needed([8]) > open_files_needed([1])
    assert open_files_needed([]) == OPEN_FILES_BASE
    # Eight sessions held 368 open files on Linux. The estimate has to stay above that.
    assert open_files_needed([8]) > 368


def test_a_run_that_may_not_open_enough_files_says_so_and_does_not_start(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # libzmq aborts the process when it cannot open a file. The run must refuse first.
    monkeypatch.setattr(latency, "open_file_shortfall", lambda needed: 256)
    monkeypatch.setattr(latency, "run", Mock(side_effect=AssertionError("the run started")))
    assert latency.main(["--sessions", "1", "8"]) == latency.EXIT_CONFIG
    message = capsys.readouterr().err
    assert "8 sessions" in message
    assert "may open 256" in message
    assert f"ulimit -n {open_files_needed([8])}" in message
