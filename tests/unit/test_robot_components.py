"""Configuration, driver, sensor and entry point behavior."""

from __future__ import annotations

import atexit
import logging
import os
import random
from operator import attrgetter
from typing import Any
from unittest.mock import ANY, AsyncMock, Mock

import pytest

from common.config import ClientNetworkConfig
from common.errors import ConfigError
from robot import __main__ as cli
from robot.agent import RegistrationRejected
from robot.config import BackoffPolicy, RobotConfig, build_parser
from robot.jetbot import HISTORY_LIMIT, FakeJetBot, Motor, RobotDriver
from robot.sensor import SimulatedSensor
from tests.helpers import ROBOT_ID


def test_driver_logs_one_line_per_call_and_records_wheel_values(
    caplog: pytest.LogCaptureFixture,
) -> None:
    driver = FakeJetBot()
    try:
        assert isinstance(driver, RobotDriver)
        with caplog.at_level(logging.INFO, logger="jetbot"):
            driver.forward(0.5)
            driver.backward()
            driver.left()
            driver.right()
            driver.set_motors(5.0, -9.0)
            driver.stop()
        assert driver.history == [
            ("forward", 0.5, 0.5),
            ("backward", -1, -1),
            ("left", -1, 1),
            ("right", 1, -1),
            ("set_motors", 1, -1),
            ("stop", 0, 0),
        ]
        assert len(caplog.records) == len(driver.history)
        assert caplog.messages[0] == "forward(speed=0.50) -> motors left=+0.50 right=+0.50"
    finally:
        driver.close()


def test_motor_clamps_direct_assignments() -> None:
    motor = Motor(-5.0)
    assert motor.value == -1
    motor.value = 20
    assert motor.value == 1
    motor.value = float("nan")
    assert motor.value == 0


def test_driver_history_discards_oldest_calls() -> None:
    driver = FakeJetBot()
    try:
        driver.backward()
        for _ in range(HISTORY_LIMIT):
            driver.forward()
        assert driver.history == [("forward", 1, 1)] * HISTORY_LIMIT
    finally:
        driver.close()


def test_close_stops_motors_and_removes_exit_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    register, unregister = Mock(), Mock()
    monkeypatch.setattr(atexit, "register", register)
    monkeypatch.setattr(atexit, "unregister", unregister)
    driver = FakeJetBot()
    driver.forward()
    driver.close()
    driver.close()
    assert driver.left_motor.value == driver.right_motor.value == 0
    assert len(driver.history) == 2
    register.assert_called_once_with(driver._release)
    unregister.assert_called_once_with(driver._release)


def test_a_closed_driver_refuses_motion_and_still_takes_a_stop() -> None:
    driver = FakeJetBot()
    driver.forward()
    driver.close()
    for move in (driver.forward, driver.backward, driver.left, driver.right):
        with pytest.raises(RuntimeError, match="motor driver is closed"):
            move()
    with pytest.raises(RuntimeError, match="motor driver is closed"):
        driver.set_motors(0.5, 0.5)
    driver.stop()
    assert driver.history == [("forward", 1, 1), ("stop", 0, 0), ("stop", 0, 0)]
    assert driver.left_motor.value == driver.right_motor.value == 0


def test_exit_hook_zeroes_the_motors_without_logging(caplog: pytest.LogCaptureFixture) -> None:
    driver = FakeJetBot()
    try:
        driver.forward()
        caplog.clear()
        driver._release()
        assert driver.left_motor.value == driver.right_motor.value == 0
        assert caplog.records == []
    finally:
        driver.close()


def test_sensor_returns_exact_constant_without_noise() -> None:
    assert SimulatedSensor().read() == 25.5
    assert SimulatedSensor(1.23456).read() == 1.23456


def test_sensor_noise_is_bounded_rounded_and_repeatable() -> None:
    first, second = (SimulatedSensor(value=12.0, noise=0.5, seed=49) for _ in range(2))
    samples = [first.read() for _ in range(100)]
    assert samples == [second.read() for _ in samples]
    assert len(set(samples)) > 1
    assert all(11.5 <= value <= 12.5 and round(value, 2) == value for value in samples)


def test_config_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "ROBOT_ID",
        "TOKEN",
        "SENSOR_INTERVAL",
        "SENSOR_VALUE",
        "SENSOR_NOISE",
        "DEFAULT_SPEED",
    ):
        monkeypatch.delenv("MESH_" + name, raising=False)
    cfg = RobotConfig.from_args(["--robot-id", ROBOT_ID])
    assert cfg == RobotConfig(ROBOT_ID, ClientNetworkConfig.from_env())
    assert (cfg.sensor_interval, cfg.sensor_value, cfg.sensor_noise, cfg.default_speed) == (
        1,
        25.5,
        0,
        0.5,
    )
    assert (cfg.watchdog_tick, cfg.register_timeout, cfg.duplicate_grace) == (0.05, 5, 5)


def test_config_reads_flags_environment_and_token(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in {
        "ROBOT_ID": "from-env",
        "SENSOR_INTERVAL": "0.4",
        "SENSOR_VALUE": "42",
        "SENSOR_NOISE": "0.1",
        "DEFAULT_SPEED": "0.7",
        "TOKEN": "secret",
        "CLOUD_URL": "wss://cloud.example",
        "DUPLICATE_GRACE": "12",
        "MAX_COMMAND_TTL": "4",
    }.items():
        monkeypatch.setenv("MESH_" + name, value)
    cfg = RobotConfig.from_args([])
    assert (cfg.duplicate_grace, cfg.max_command_ttl) == (12, 4)
    assert (
        cfg.robot_id,
        cfg.sensor_interval,
        cfg.sensor_value,
        cfg.sensor_noise,
        cfg.default_speed,
        cfg.token,
    ) == ("from-env", 0.4, 42, 0.1, 0.7, "secret")
    assert cfg.network.cloud_url == "wss://cloud.example"
    assert "secret" not in repr(cfg)
    monkeypatch.setenv("MESH_SENSOR_INTERVAL", "broken")
    with pytest.raises(ConfigError, match="SENSOR_INTERVAL"):
        RobotConfig.from_args([])
    cfg = RobotConfig.from_args(["--robot-id", "from-flag", "--sensor-interval", "0.2"])
    assert (cfg.robot_id, cfg.sensor_interval) == ("from-flag", 0.2)


def test_ws_to_another_machine_needs_allow_insecure_with_or_without_a_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MESH_TOKEN", "secret")
    remote = ["--robot-id", ROBOT_ID, "--cloud-url", "ws://cloud.example:8765"]
    loopback = ["--robot-id", ROBOT_ID, "--cloud-url", "ws://127.0.0.1:1"]
    with pytest.raises(ConfigError, match="without TLS"):
        RobotConfig.from_args(remote)
    assert RobotConfig.from_args([*remote, "--allow-insecure"]).network.allow_insecure
    monkeypatch.setenv("MESH_ALLOW_INSECURE", "1")
    assert RobotConfig.from_args(remote).token == "secret"
    monkeypatch.delenv("MESH_ALLOW_INSECURE")
    # Loopback never leaves the machine.
    assert RobotConfig.from_args(loopback).token == "secret"
    # Without a token the cloud service still introduces the keys of the data plane, so
    # whoever answers on that URL could drive the motors.
    monkeypatch.delenv("MESH_TOKEN")
    with pytest.raises(ConfigError, match="without TLS"):
        RobotConfig.from_args(remote)
    assert RobotConfig.from_args([*remote, "--allow-insecure"]).token is None
    assert RobotConfig.from_args(loopback).token is None


@pytest.mark.parametrize(
    "url", ["http://cloud.example", "cloud.example:8765", "ws://", "ws://host:port", "tcp://h:1"]
)
def test_a_cloud_url_that_cannot_work_is_a_configuration_error(url: str) -> None:
    with pytest.raises(ConfigError, match="invalid cloud URL"):
        RobotConfig.from_args(["--robot-id", ROBOT_ID, "--cloud-url", url])


def test_the_url_scheme_is_not_case_sensitive() -> None:
    cfg = RobotConfig.from_args(["--robot-id", ROBOT_ID, "--cloud-url", "WSS://Cloud.Example"])
    assert cfg.network.cloud_url == "WSS://Cloud.Example"


def test_robot_id_is_required_and_token_flag_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MESH_ROBOT_ID", raising=False)
    with pytest.raises(ConfigError, match="robot id"):
        RobotConfig.from_args([])
    with pytest.raises(SystemExit) as error:
        RobotConfig.from_args(["--robot-id", ROBOT_ID, "--token", "test"])
    assert error.value.code == 2


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("robot_id", "bad/id"),
        ("sensor_interval", 0),
        ("watchdog_tick", -1),
        ("register_timeout", 0),
        ("duplicate_grace", 0),
        ("default_speed", 0),
        ("default_speed", 1.1),
        ("sensor_noise", -1),
        ("sensor_interval", float("nan")),
        ("sensor_value", float("inf")),
    ],
)
def test_config_rejects_invalid_values(name: str, value: Any) -> None:
    settings = {"robot_id": ROBOT_ID, name: value}
    with pytest.raises(ConfigError):
        RobotConfig(**settings)


@pytest.mark.parametrize("interval", ["1e-320", "1e-9", "0.009"])
def test_a_sensor_interval_below_the_minimum_is_refused(interval: str) -> None:
    # 1e-320 made the sampler divide by it and overflow, 1e-9 made it spin.
    def config(value: str) -> RobotConfig:
        return RobotConfig.from_args(["--robot-id", ROBOT_ID, "--sensor-interval", value])

    with pytest.raises(ConfigError, match=r"sensor_interval must be at least 0\.01 s"):
        config(interval)
    assert config("0.01").sensor_interval == 0.01


def test_backoff_grows_and_stays_capped_through_long_outages() -> None:
    rng = random.Random(2)
    policy = BackoffPolicy(initial=0.5, maximum=2.0, jitter=0)
    assert [policy.delay(i, rng) for i in (0, 1, 2, 3, 2000)] == [0.5, 1, 2, 2, 2]


def test_backoff_applies_jitter_after_cap() -> None:
    policy = BackoffPolicy(initial=0.5, maximum=2.0, jitter=0.2)
    rng = random.Random(5)
    values = [policy.delay(8, rng) for _ in range(100)]
    assert 1.6 <= min(values) < 2 < max(values) <= 2.4


@pytest.mark.parametrize(
    "settings", [{"initial": 0}, {"maximum": -1}, {"factor": 0.5}, {"jitter": 2}]
)
def test_invalid_backoff_is_rejected(settings: dict[str, float]) -> None:
    with pytest.raises(ConfigError):
        BackoffPolicy(**settings)


def test_main_returns_config_error_without_connecting(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    setup = Mock()
    monkeypatch.setattr(cli, "setup_logging", setup)
    with caplog.at_level(logging.ERROR, logger="robot"):
        assert cli.main(["--robot-id", "/bad"]) == 2
    # The message leaves through the configured log format, like every other line.
    setup.assert_called_once_with()
    assert "robot id" in caplog.text


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (None, 0),
        (RegistrationRejected("UNAUTHORIZED", "refused"), 3),
        (KeyboardInterrupt(), 130),
    ],
)
def test_main_closes_agent_on_exit(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException | None, code: int
) -> None:
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=False)))
    agent = Mock(run=AsyncMock(side_effect=failure), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    monkeypatch.setattr(cli, "setup_logging", Mock())
    assert cli.main(["--robot-id", ROBOT_ID]) == code
    agent.close.assert_awaited_once()


def test_main_writes_its_log_from_a_thread_of_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    # The motion guard logs while it holds the lock that its watchdog needs.
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=False)))
    agent = Mock(run=AsyncMock(), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    setup = Mock()
    monkeypatch.setattr(cli, "setup_logging", setup)
    assert cli.main(["--robot-id", ROBOT_ID]) == 0
    setup.assert_called_once_with(ANY, background=True)


@pytest.mark.parametrize("failure", [None, KeyboardInterrupt()])
def test_main_says_with_its_exit_code_that_the_motors_did_not_stop(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException | None
) -> None:
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=True)))
    agent = Mock(run=AsyncMock(side_effect=failure), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    monkeypatch.setattr(cli, "setup_logging", Mock())
    assert cli.main(["--robot-id", ROBOT_ID]) == cli.EXIT_STOP_FAILED == 4


@pytest.mark.parametrize("stop_failed", [False, True])
@pytest.mark.parametrize("wait_ends", ["at its timeout", "with ctrl_c"])
def test_main_leaves_with_its_exit_code_when_stderr_takes_no_output(
    monkeypatch: pytest.MonkeyPatch, stop_failed: bool, wait_ends: str
) -> None:
    # The interpreter's exit would wait for the queued log lines without end. A Ctrl+C that
    # ends the wait for them must not carry main() to that exit.
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=stop_failed)))
    agent = Mock(run=AsyncMock(), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    monkeypatch.setattr(cli, "setup_logging", Mock())
    timeout = wait_ends == "at its timeout"
    drain = Mock(return_value=False) if timeout else Mock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr(cli, "drain", drain)
    exits: list[int] = []
    monkeypatch.setattr(os, "_exit", exits.append)
    code = cli.EXIT_STOP_FAILED if stop_failed else cli.EXIT_OK
    assert cli.main(["--robot-id", ROBOT_ID]) == code  # the stand in for os._exit returns
    drain.assert_called_once_with(cli.LOG_DRAIN_TIMEOUT)
    assert exits == [code]


@pytest.mark.parametrize(("arguments", "code"), [(["--help"], 0), (["--no-such-flag"], 2)])
def test_main_returns_what_the_argument_parser_decided(
    arguments: list[str], code: int, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(arguments) == code
    printed = capsys.readouterr()
    assert "usage:" in (printed.out + printed.err)


def test_the_help_names_the_setting_that_has_no_flag() -> None:
    assert "MESH_TOKEN" in build_parser().format_help()


# ----------------------------------------------------------------- flags and their variables


@pytest.fixture
def no_mesh_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("MESH_"):
            monkeypatch.delenv(name)


@pytest.mark.usefixtures("no_mesh_variables")
@pytest.mark.parametrize(
    ("variable", "value", "flags", "setting", "expected"),
    [
        (
            "MESH_CLOUD_URL",
            "nonsense",
            ["--cloud-url", "ws://127.0.0.1:9"],
            "network.cloud_url",
            "ws://127.0.0.1:9",
        ),
        ("MESH_ALLOW_INSECURE", "maybe", ["--no-allow-insecure"], "network.allow_insecure", False),
        ("MESH_QUIET_HEARTBEATS", "sometimes", ["--quiet"], "quiet_heartbeats", True),
        ("MESH_SENSOR_INTERVAL", "broken", ["--sensor-interval", "0.2"], "sensor_interval", 0.2),
        ("MESH_LOG_LEVEL", "LOUD", ["--log-level", "DEBUG"], "network.log_level", "DEBUG"),
    ],
)
def test_a_flag_wins_over_a_malformed_variable(
    monkeypatch: pytest.MonkeyPatch,
    variable: str,
    value: str,
    flags: list[str],
    setting: str,
    expected: object,
) -> None:
    monkeypatch.setenv(variable, value)
    config = RobotConfig.from_args(["--robot-id", ROBOT_ID, *flags])
    assert attrgetter(setting)(config) == expected


@pytest.mark.usefixtures("no_mesh_variables")
def test_the_help_works_whatever_the_environment_holds(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in (
        "ROBOT_ID",
        "CLOUD_URL",
        "ALLOW_INSECURE",
        "QUIET_HEARTBEATS",
        "SENSOR_NOISE",
        "LOG_LEVEL",
    ):
        monkeypatch.setenv(f"MESH_{name}", "nonsense")
    assert cli.main(["--help"]) == cli.EXIT_OK
    text = " ".join(capsys.readouterr().out.split())
    # Each flag names its variable, and the default the program has without it.
    assert "(env MESH_CLOUD_URL, default ws://127.0.0.1:8765)" in text
    assert "(env MESH_SENSOR_NOISE, default 0.0)" in text
    assert "--quiet, --no-quiet do not print" in text
    assert "(env MESH_QUIET_HEARTBEATS, default off)" in text
    assert "--allow-insecure, --no-allow-insecure allow ws://" in text
    assert "(env MESH_ALLOW_INSECURE, default off)" in text
    assert "(default:" not in text  # Python 3.10 appends it to a BooleanOptionalAction


@pytest.mark.usefixtures("no_mesh_variables")
@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("MESH_CLOUD_URL", "nonsense"),
        ("MESH_QUIET_HEARTBEATS", "sometimes"),
        ("MESH_SENSOR_INTERVAL", "broken"),
        ("MESH_LOG_LEVEL", "LOUD"),
    ],
)
def test_a_malformed_variable_without_its_flag_is_a_configuration_error_that_names_it(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, variable: str, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    monkeypatch.setattr(cli, "setup_logging", Mock())
    with pytest.raises(ConfigError, match=variable):
        RobotConfig.from_args(["--robot-id", ROBOT_ID])
    with caplog.at_level(logging.ERROR, logger="robot"):
        assert cli.main(["--robot-id", ROBOT_ID]) == cli.EXIT_CONFIG == 2
    assert variable in caplog.text


@pytest.mark.usefixtures("no_mesh_variables")
def test_a_wildcard_bind_host_without_an_advertise_host_ends_the_robot_with_the_config_code(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # The settings parse. The transport finds the problem once the event loop runs, before
    # the robot dials the cloud service.
    monkeypatch.setattr(cli, "setup_logging", Mock())
    with caplog.at_level(logging.ERROR, logger="robot"):
        assert cli.main(["--robot-id", ROBOT_ID, "--bind-host", "0.0.0.0"]) == cli.EXIT_CONFIG
    assert "bind host '0.0.0.0' is a wildcard address" in caplog.text


@pytest.mark.usefixtures("no_mesh_variables")
@pytest.mark.parametrize(
    ("variable", "flag", "setting"),
    [
        ("MESH_QUIET_HEARTBEATS", "--no-quiet", "quiet_heartbeats"),
        ("MESH_ALLOW_INSECURE", "--no-allow-insecure", "network.allow_insecure"),
    ],
)
def test_a_no_flag_turns_off_what_its_variable_turns_on(
    monkeypatch: pytest.MonkeyPatch, variable: str, flag: str, setting: str
) -> None:
    monkeypatch.setenv(variable, "1")
    read = attrgetter(setting)
    assert read(RobotConfig.from_args(["--robot-id", ROBOT_ID])) is True
    assert read(RobotConfig.from_args(["--robot-id", ROBOT_ID, flag])) is False
