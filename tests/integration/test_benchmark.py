"""The benchmark program from start to end, as the README runs it, with a short workload."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

from demo import ROOT

SHORT_RUN = {
    "--count": "40",
    "--rate": "400",
    "--burst": "40",
    "--setup-rounds": "1",
    "--sessions": "1",
    "--scale-seconds": "0.5",
    "--scale-warmup": "0.2",
}
SCENARIOS = 8  # link, pipeline, command, burst, link without CURVE, setup, setup at once, system


def test_the_benchmark_runs_every_scenario_and_accounts_for_each_message(tmp_path: Path) -> None:
    """The benchmark program runs all eight scenarios on a short workload, and each result adds up.

    Every scenario received at least one message and no more than it sent. The paced link delivered
    all 40 messages, no faster than its pace.
    """
    # Run the benchmark as a program, as the README does, with a short workload and a JSON report.
    report = tmp_path / "bench.json"
    arguments = [word for pair in SHORT_RUN.items() for word in pair]
    # Settings of the person running the tests must not reach the programs under test.
    environment = {key: value for key, value in os.environ.items() if not key.startswith("MESH_")}
    done = subprocess.run(
        [sys.executable, "-m", "benchmarks.latency", *arguments, "--json", str(report)],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    # The run succeeds, and the report holds one result per scenario.
    assert done.returncode == 0, done.stdout + done.stderr

    data = json.loads(report.read_text(encoding="utf-8"))
    results = data["results"]
    assert len(results) == SCENARIOS
    assert len(done.stdout.splitlines()) == SCENARIOS + 1  # one line each, plus the environment
    assert data["environment"]["python"]
    # Every scenario received at least one message and no more than it sent. Its median latency is
    # positive and no larger than its maximum.
    for result in results:
        assert 0 < result["received"] <= result["sent"], result
        assert 0 < result["p50_ms"] <= result["max_ms"], result

    # A scenario that reports deliveries reports a positive rate.
    for result in results:
        if "delivered" in result["detail"]:
            assert re.search(r"[1-9][0-9]* msg/s$", result["detail"]), result

    # The paced link delivered all 40 messages, no faster than its pace allows.
    by_name = {result["name"]: result for result in results}
    paced = by_name["link robot -> user, CURVE on"]
    assert (paced["sent"], paced["received"]) == (40, 40)
    # 40 messages paced at 400 per second span 39 intervals, so no more than 410 arrive per second.
    paced_rate = int(re.search(r"([0-9]+) msg/s", paced["detail"])[1])  # type: ignore[index]
    assert 0 < paced_rate <= 411
    # 40 samples give a 95th percentile but no 99th.
    assert paced["p95_ms"] is not None
    assert paced["p99_ms"] is None  # 40 samples do not support a 99th percentile
    # One setup round is one sample, too few for a 95th percentile.
    setup = by_name["session setup, connect_robot to session_active, one at a time"]
    assert (setup["sent"], setup["p95_ms"]) == (1, None)
    system = by_name["pipeline through a real Player process, 1 session at 20 Hz each"]
    assert system["sent"] >= 5  # 0.5 s at 20 Hz, counted at the robot's sensor
