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
    """``FakeJetBot`` logs one line per motion call and records each call with the wheel values it
    set, clamped to the range from -1 to 1.
    """
    driver = FakeJetBot()
    try:
        assert isinstance(driver, RobotDriver)
        # Call every motion method once. ``set_motors`` gets values out of range.
        with caplog.at_level(logging.INFO, logger="jetbot"):
            driver.forward(0.5)
            driver.backward()
            driver.left()
            driver.right()
            driver.set_motors(5.0, -9.0)
            driver.stop()
        # The history shows the wheel values after clamping, and each call logged one line.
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
    """A ``Motor`` clamps any value assigned to it to the range
    from -1 to 1, and turns NaN into 0.
    """
    motor = Motor(-5.0)
    assert motor.value == -1
    motor.value = 20
    assert motor.value == 1
    motor.value = float("nan")
    assert motor.value == 0


def test_driver_history_discards_oldest_calls() -> None:
    """The driver keeps only the last ``HISTORY_LIMIT`` calls and drops the oldest."""
    driver = FakeJetBot()
    try:
        driver.backward()
        for _ in range(HISTORY_LIMIT):
            driver.forward()
        assert driver.history == [("forward", 1, 1)] * HISTORY_LIMIT
    finally:
        driver.close()


def test_close_stops_motors_and_removes_exit_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    """``close`` stops the motors once, even when called twice, and removes the exit hook that the
    driver registered when it started.
    """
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
    """A closed driver refuses every motion call with ``RuntimeError`` but still accepts a stop."""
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
    """The exit hook sets both motors to zero and writes no log line."""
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
    """A sensor without noise returns its constant exactly, and 25.5 by default."""
    assert SimulatedSensor().read() == 25.5
    assert SimulatedSensor(1.23456).read() == 1.23456


def test_sensor_noise_is_bounded_rounded_and_repeatable() -> None:
    """Sensor noise stays within the set range, is rounded to two decimals, and repeats for the same
    seed.
    """
    first, second = (SimulatedSensor(value=12.0, noise=0.5, seed=49) for _ in range(2))
    samples = [first.read() for _ in range(100)]
    assert samples == [second.read() for _ in samples]
    assert len(set(samples)) > 1
    assert all(11.5 <= value <= 12.5 and round(value, 2) == value for value in samples)


def test_config_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """With only the robot id given and none of the sensor, speed or token variables set,
    ``RobotConfig`` has its default sensor, speed and timing settings.
    """
    # Remove the variables of the robot id, token, sensor and speed from the environment.
    for name in (
        "ROBOT_ID",
        "TOKEN",
        "SENSOR_INTERVAL",
        "SENSOR_VALUE",
        "SENSOR_NOISE",
        "DEFAULT_SPEED",
    ):
        monkeypatch.delenv("MESH_" + name, raising=False)
    # Build a config from the robot id alone and check each default.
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
    """``RobotConfig.from_args`` reads settings from ``MESH_`` variables and flags, and a flag
    overrides its variable. A malformed variable raises ``ConfigError``, and the token never shows
    in ``repr``.
    """
    # Set many settings through the environment, the token among them.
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
    # Read the config with no flags and check each value, the token included.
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
    # The cloud URL belongs to the network settings, and the token stays out of ``repr``.
    assert cfg.network.cloud_url == "wss://cloud.example"
    assert "secret" not in repr(cfg)
    # A malformed variable raises ``ConfigError`` and names itself.
    monkeypatch.setenv("MESH_SENSOR_INTERVAL", "broken")
    with pytest.raises(ConfigError, match="SENSOR_INTERVAL"):
        RobotConfig.from_args([])
    # A flag overrides its variable, even a malformed one.
    cfg = RobotConfig.from_args(["--robot-id", "from-flag", "--sensor-interval", "0.2"])
    assert (cfg.robot_id, cfg.sensor_interval) == ("from-flag", 0.2)


def test_ws_to_another_machine_needs_allow_insecure_with_or_without_a_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plain ``ws://`` URL to another machine raises ``ConfigError`` unless ``allow_insecure`` is
    set, with a token or without one. Loopback is always allowed.
    """
    # Set a token and prepare one URL on another machine and one on loopback.
    monkeypatch.setenv("MESH_TOKEN", "secret")
    remote = ["--robot-id", ROBOT_ID, "--cloud-url", "ws://cloud.example:8765"]
    loopback = ["--robot-id", ROBOT_ID, "--cloud-url", "ws://127.0.0.1:1"]
    # A plain ``ws://`` URL to another machine is refused unless the insecure setting allows it, by
    # flag or by variable.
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
    """A cloud URL with a wrong scheme or without a usable host and port raises ``ConfigError`` with
    ``invalid cloud URL``.
    """
    with pytest.raises(ConfigError, match="invalid cloud URL"):
        RobotConfig.from_args(["--robot-id", ROBOT_ID, "--cloud-url", url])


def test_the_url_scheme_is_not_case_sensitive() -> None:
    """The scheme of the cloud URL may be in any letter case, and the URL is kept as typed."""
    cfg = RobotConfig.from_args(["--robot-id", ROBOT_ID, "--cloud-url", "WSS://Cloud.Example"])
    assert cfg.network.cloud_url == "WSS://Cloud.Example"


def test_robot_id_is_required_and_token_flag_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """The robot id is required.

    The token has no flag, since a secret does not belong on a command line, so ``--token`` makes
    the parser exit with code 2.
    """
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
    """Each invalid setting raises ``ConfigError``: a bad id, a timing that is zero or negative, a
    speed of 0 or above 1, a negative noise, or a value that is not finite.
    """
    settings = {"robot_id": ROBOT_ID, name: value}
    with pytest.raises(ConfigError):
        RobotConfig(**settings)


@pytest.mark.parametrize("interval", ["1e-320", "1e-9", "0.009"])
def test_a_sensor_interval_below_the_minimum_is_refused(interval: str) -> None:
    """A sensor interval below 0.01 seconds is refused, and 0.01 itself is accepted."""

    # 1e-320 made the sampler divide by it and overflow, 1e-9 made it spin.
    def config(value: str) -> RobotConfig:
        """Parse a command line with this sensor interval and return the config."""
        return RobotConfig.from_args(["--robot-id", ROBOT_ID, "--sensor-interval", value])

    with pytest.raises(ConfigError, match=r"sensor_interval must be at least 0\.01 s"):
        config(interval)
    assert config("0.01").sensor_interval == 0.01


def test_backoff_grows_and_stays_capped_through_long_outages() -> None:
    """The retry delay grows from its initial value up to the maximum and stays there, even after
    thousands of attempts.
    """
    rng = random.Random(2)
    policy = BackoffPolicy(initial=0.5, maximum=2.0, jitter=0)
    assert [policy.delay(i, rng) for i in (0, 1, 2, 3, 2000)] == [0.5, 1, 2, 2, 2]


def test_backoff_applies_jitter_after_cap() -> None:
    """Jitter is applied after the cap, so a delay at the maximum still varies by the jitter
    fraction.
    """
    policy = BackoffPolicy(initial=0.5, maximum=2.0, jitter=0.2)
    rng = random.Random(5)
    values = [policy.delay(8, rng) for _ in range(100)]
    assert 1.6 <= min(values) < 2 < max(values) <= 2.4


@pytest.mark.parametrize(
    "settings", [{"initial": 0}, {"maximum": -1}, {"factor": 0.5}, {"jitter": 2}]
)
def test_invalid_backoff_is_rejected(settings: dict[str, float]) -> None:
    """A backoff setting that is out of range raises ``ConfigError``."""
    with pytest.raises(ConfigError):
        BackoffPolicy(**settings)


def test_main_returns_config_error_without_connecting(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """``main`` returns the configuration exit code 2 for a bad setting, logs the message through
    the configured log format, and never connects.
    """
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
    """``main`` always closes the agent.

    It returns 0 for a normal end, 3 for a rejected registration and 130 for Ctrl+C.
    """
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=False)))
    agent = Mock(run=AsyncMock(side_effect=failure), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    monkeypatch.setattr(cli, "setup_logging", Mock())
    assert cli.main(["--robot-id", ROBOT_ID]) == code
    agent.close.assert_awaited_once()


def test_main_writes_its_log_from_a_thread_of_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    """``main`` sets up logging with a background writer thread, because the motion guard logs while
    it holds a lock that its watchdog needs.
    """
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
    """``main`` returns exit code 4 whenever the motion guard reports that the driver failed the
    last stop, after a normal end and after Ctrl+C.
    """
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
    """When the queued log lines cannot be written to stderr, ``main`` leaves at once with its exit
    code. This holds when the wait ends at its timeout and when Ctrl+C ends it.
    """
    # The interpreter's exit would wait for the queued log lines without end. A Ctrl+C that
    # ends the wait for them must not carry main() to that exit.
    # The agent is a stand in that runs and closes at once, and its guard reports whether the last
    # stop failed.
    guard = Mock(snapshot=Mock(return_value=Mock(stop_failed=stop_failed)))
    agent = Mock(run=AsyncMock(), close=AsyncMock(), guard=guard)
    monkeypatch.setattr(cli, "RobotAgent", Mock(return_value=agent))
    monkeypatch.setattr(cli, "setup_logging", Mock())
    # Replace the log drain with one that gives up at its timeout, or is interrupted by Ctrl+C.
    # Replace ``os._exit`` with a function that records the exit code.
    timeout = wait_ends == "at its timeout"
    drain = Mock(return_value=False) if timeout else Mock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr(cli, "drain", drain)
    exits: list[int] = []
    monkeypatch.setattr(os, "_exit", exits.append)
    # The expected code says whether the motors stopped. ``main`` returns it and also hands it to
    # ``os._exit``.
    code = cli.EXIT_STOP_FAILED if stop_failed else cli.EXIT_OK
    assert cli.main(["--robot-id", ROBOT_ID]) == code  # the stand in for os._exit returns
    drain.assert_called_once_with(cli.LOG_DRAIN_TIMEOUT)
    assert exits == [code]


@pytest.mark.parametrize(("arguments", "code"), [(["--help"], 0), (["--no-such-flag"], 2)])
def test_main_returns_what_the_argument_parser_decided(
    arguments: list[str], code: int, capsys: pytest.CaptureFixture[str]
) -> None:
    """``main`` returns what the argument parser decided, 0 for ``--help`` and 2 for an unknown
    flag, and prints the usage.
    """
    assert cli.main(arguments) == code
    printed = capsys.readouterr()
    assert "usage:" in (printed.out + printed.err)


def test_the_help_names_the_setting_that_has_no_flag() -> None:
    """The help text names ``MESH_TOKEN``, the one setting that has no flag."""
    assert "MESH_TOKEN" in build_parser().format_help()


# ----------------------------------------------------------------- flags and their variables


@pytest.fixture
def no_mesh_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every ``MESH_`` variable from the environment for the length of the test."""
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
    """A flag takes precedence over its environment variable,
    even when the variable is malformed.
    """
    monkeypatch.setenv(variable, value)
    config = RobotConfig.from_args(["--robot-id", ROBOT_ID, *flags])
    assert attrgetter(setting)(config) == expected


@pytest.mark.usefixtures("no_mesh_variables")
def test_the_help_works_whatever_the_environment_holds(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """``--help`` works even when the environment holds malformed values, and it shows each flag
    with its variable and its default.
    """
    # Fill several settings with nonsense values.
    for name in (
        "ROBOT_ID",
        "CLOUD_URL",
        "ALLOW_INSECURE",
        "QUIET_HEARTBEATS",
        "SENSOR_NOISE",
        "LOG_LEVEL",
    ):
        monkeypatch.setenv(f"MESH_{name}", "nonsense")
    # Print the help and read it as one line of words.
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
    """A malformed variable with no flag to override it raises ``ConfigError`` that names the
    variable, and ``main`` logs it and returns the configuration exit code.
    """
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
    """A wildcard bind host with no advertise host ends the robot with the configuration exit code
    and a message that says why.
    """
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
    """A ``--no-`` flag turns off a setting that its variable turned on."""
    monkeypatch.setenv(variable, "1")
    read = attrgetter(setting)
    assert read(RobotConfig.from_args(["--robot-id", ROBOT_ID])) is True
    assert read(RobotConfig.from_args(["--robot-id", ROBOT_ID, flag])) is False
