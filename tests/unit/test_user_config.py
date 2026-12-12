"""Unit tests for ``user.config``."""

from __future__ import annotations

from operator import attrgetter

import pytest

from common.config import DEFAULT_BIND_HOST, DEFAULT_CLOUD_URL, DEFAULT_LOG_LEVEL
from common.errors import ConfigError
from tests.helpers import ROBOT_ID
from user.cli import EXIT_CONFIG_ERROR, EXIT_OK, build_parser, main
from user.config import (
    DEFAULT_ARM_WAIT_TIMEOUT,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    DEFAULT_STOP_CONFIRM_TIMEOUT,
    DEFAULT_STOP_RETRY_INTERVAL,
    DEFAULT_USER_ID,
    UserConfig,
)

_ENV_KEYS = (
    "MESH_USER_ID",
    "MESH_TOKEN",
    "MESH_CLOUD_URL",
    "MESH_BIND_HOST",
    "MESH_ADVERTISE_HOST",
    "MESH_TLS_CA",
    "MESH_LOG_LEVEL",
    "MESH_ALLOW_INSECURE",
    "MESH_REQUEST_TIMEOUT",
    "MESH_CONNECT_TIMEOUT",
    "MESH_ARM_WAIT_TIMEOUT",
    "MESH_STOP_RETRY_INTERVAL",
    "MESH_STOP_CONFIRM_TIMEOUT",
    "MESH_QUIET_HEARTBEATS",
)


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every environment variable that the user configuration reads, so the test controls the
    whole environment.
    """
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_defaults_when_environment_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    """With an empty environment, ``UserConfig.from_env`` gives every default."""
    # Start from an empty environment and read the configuration.
    _clear_env(monkeypatch)
    config = UserConfig.from_env()
    # The user id and the token have their defaults.
    assert config.user_id == DEFAULT_USER_ID
    assert config.token is None
    # The network settings have their defaults.
    assert config.network.cloud_url == DEFAULT_CLOUD_URL
    assert config.network.bind_host == DEFAULT_BIND_HOST
    assert config.network.advertise_host is None
    assert config.network.tls_ca is None
    assert config.network.log_level == DEFAULT_LOG_LEVEL
    # The timeouts and the heartbeat setting have their defaults.
    assert config.request_timeout == DEFAULT_REQUEST_TIMEOUT
    assert config.connect_timeout == DEFAULT_CONNECT_TIMEOUT
    assert config.arm_wait_timeout == DEFAULT_ARM_WAIT_TIMEOUT
    assert config.stop_retry_interval == DEFAULT_STOP_RETRY_INTERVAL
    assert config.stop_confirm_timeout == DEFAULT_STOP_CONFIRM_TIMEOUT
    assert config.quiet_heartbeats is False


def test_environment_variables_override_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """Environment variables replace the defaults of the user id, the token, the network settings,
    the timeouts and the quiet heartbeat setting. The token stays out of the text form (``repr``) of
    the configuration.
    """
    _clear_env(monkeypatch)
    # Set the variables to values other than the defaults.
    monkeypatch.setenv("MESH_USER_ID", "alice-1")
    monkeypatch.setenv("MESH_TOKEN", "secret-token-value")
    monkeypatch.setenv("MESH_CLOUD_URL", "wss://cloud.example:9000")
    monkeypatch.setenv("MESH_BIND_HOST", "10.0.0.2")
    monkeypatch.setenv("MESH_ADVERTISE_HOST", "203.0.113.5")
    monkeypatch.setenv("MESH_TLS_CA", "/etc/ssl/ca.pem")
    monkeypatch.setenv("MESH_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("MESH_REQUEST_TIMEOUT", "2.5")
    monkeypatch.setenv("MESH_CONNECT_TIMEOUT", "45")
    monkeypatch.setenv("MESH_ARM_WAIT_TIMEOUT", "1.5")
    monkeypatch.setenv("MESH_STOP_RETRY_INTERVAL", "0.1")
    monkeypatch.setenv("MESH_STOP_CONFIRM_TIMEOUT", "4.0")
    monkeypatch.setenv("MESH_QUIET_HEARTBEATS", "true")

    # Read the configuration. Every setting takes the value of its variable.
    config = UserConfig.from_env()
    assert config.user_id == "alice-1"
    assert config.token == "secret-token-value"
    assert "secret-token-value" not in repr(config)
    assert config.network.cloud_url == "wss://cloud.example:9000"
    assert config.network.bind_host == "10.0.0.2"
    assert config.network.advertise_host == "203.0.113.5"
    assert config.network.tls_ca == "/etc/ssl/ca.pem"
    assert config.network.log_level == "DEBUG"
    assert config.request_timeout == 2.5
    assert config.connect_timeout == 45.0
    assert config.arm_wait_timeout == 1.5
    assert config.stop_retry_interval == 0.1
    assert config.stop_confirm_timeout == 4.0
    assert config.quiet_heartbeats is True


def test_cli_flags_override_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Command line flags override environment variables.

    The token has no flag, so it still comes from the environment.
    """
    _clear_env(monkeypatch)
    # Set variables that the flags will override, and the token, which has no flag.
    monkeypatch.setenv("MESH_USER_ID", "from-env")
    monkeypatch.setenv("MESH_CLOUD_URL", "wss://env.example:8765")
    monkeypatch.setenv("MESH_TOKEN", "env-token")
    monkeypatch.setenv("MESH_QUIET_HEARTBEATS", "false")

    # Parse a ``connect`` command with flags for the user id, the cloud URL, the bind and advertise
    # hosts, the log level and quiet mode.
    parser = build_parser()
    args = parser.parse_args(
        [
            "connect",
            "jetbot-01",
            "--user-id",
            "from-flag",
            "--cloud-url",
            "wss://flag.example:9999",
            "--bind-host",
            "127.0.0.2",
            "--advertise-host",
            "127.0.0.2",
            "--log-level",
            "WARNING",
            "--quiet",
        ]
    )
    # Build the configuration. The flags win, and the token still comes from the environment.
    config = UserConfig.from_args(args)
    assert config.user_id == "from-flag"
    assert config.network.cloud_url == "wss://flag.example:9999"
    assert config.network.bind_host == "127.0.0.2"
    assert config.network.advertise_host == "127.0.0.2"
    assert config.network.log_level == "WARNING"
    assert config.quiet_heartbeats is True
    assert config.token == "env-token"


def test_root_level_flags_also_work_before_subcommand(monkeypatch: pytest.MonkeyPatch) -> None:
    """Flags that come before the subcommand reach the configuration, like flags after it."""
    _clear_env(monkeypatch)
    parser = build_parser()
    args = parser.parse_args(["--user-id", "root-user", "--cloud-url", "wss://x:1234", "list"])
    config = UserConfig.from_args(args)
    assert config.user_id == "root-user"
    assert config.network.cloud_url == "wss://x:1234"


def test_a_token_needs_tls_or_an_explicit_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """A token sent to a remote cloud service needs TLS or ``--allow-insecure``, which works before
    and after the subcommand. A loopback URL needs neither.
    """
    _clear_env(monkeypatch)
    monkeypatch.setenv("MESH_TOKEN", "env-token")
    parser = build_parser()
    remote = ["--cloud-url", "ws://cloud.example:8765"]
    with pytest.raises(ConfigError, match="without TLS"):
        UserConfig.from_args(parser.parse_args([*remote, "list"]))
    # The override works before and after the subcommand, like the other network flags.
    for argv in ([*remote, "--allow-insecure", "list"], [*remote, "list", "--allow-insecure"]):
        assert UserConfig.from_args(parser.parse_args(argv)).network.allow_insecure
    assert UserConfig.from_args(parser.parse_args(["list"])).token == "env-token"  # loopback


def test_there_is_no_token_cli_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """The command line has no ``--token`` flag: the parser rejects it with exit code 2, so a token
    can only come from the environment.
    """
    _clear_env(monkeypatch)
    parser = build_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args(["list", "--token", "leaked"])
    assert exc_info.value.code == 2


@pytest.mark.parametrize("bad_user_id", ["", "-leading-dash", "bad/slash", "has space", "a" * 65])
def test_invalid_user_id_raises_config_error(bad_user_id: str) -> None:
    """A user id that is empty, starts with a dash, holds a slash or a space, or is longer than 64
    characters raises ``ConfigError``.
    """
    with pytest.raises(ConfigError):
        UserConfig(user_id=bad_user_id)


@pytest.mark.parametrize(
    "field_name",
    [
        "request_timeout",
        "connect_timeout",
        "arm_wait_timeout",
        "stop_retry_interval",
        "stop_confirm_timeout",
    ],
)
@pytest.mark.parametrize("bad_value", [0.0, -1.0, float("nan"), float("inf")])
def test_non_positive_or_non_finite_timeout_raises_config_error(
    field_name: str, bad_value: float
) -> None:
    """A timeout of zero, a negative number, NaN or infinity raises ``ConfigError``, for every
    timeout setting.
    """
    with pytest.raises(ConfigError):
        UserConfig(**{field_name: bad_value})


@pytest.mark.parametrize(
    ("bad_value", "shown"), [("5", "'5'"), (True, "True"), (None, "None")], ids=str
)
def test_a_timeout_that_a_program_passes_as_text_or_a_flag_is_refused_by_name(
    bad_value: object, shown: str
) -> None:
    """A timeout given as text, a boolean or None is refused with an error that names the setting
    and shows the value.
    """
    # Python counts True as 1, so without this check it would wait one second.
    with pytest.raises(ConfigError, match=f"^stop_confirm_timeout must be a number, got {shown}$"):
        UserConfig(stop_confirm_timeout=bad_value)  # type: ignore[arg-type]


def test_invalid_environment_number_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A timeout variable whose value cannot be read as a number raises ``ConfigError``."""
    _clear_env(monkeypatch)
    monkeypatch.setenv("MESH_REQUEST_TIMEOUT", "not-a-number")
    with pytest.raises(ConfigError):
        UserConfig.from_env()


@pytest.mark.parametrize(
    ("variable", "value", "argv", "setting", "expected"),
    [
        (
            "MESH_CLOUD_URL",
            "nonsense",
            ["--cloud-url", "ws://127.0.0.1:9", "list"],
            "network.cloud_url",
            "ws://127.0.0.1:9",
        ),
        (
            "MESH_ALLOW_INSECURE",
            "maybe",
            ["--allow-insecure", "list"],
            "network.allow_insecure",
            True,
        ),
        (
            "MESH_ALLOW_INSECURE",
            "maybe",
            ["list", "--no-allow-insecure"],
            "network.allow_insecure",
            False,
        ),
        (
            "MESH_QUIET_HEARTBEATS",
            "sometimes",
            ["connect", ROBOT_ID, "--quiet"],
            "quiet_heartbeats",
            True,
        ),
    ],
)
def test_a_flag_wins_over_a_malformed_variable(
    monkeypatch: pytest.MonkeyPatch,
    variable: str,
    value: str,
    argv: list[str],
    setting: str,
    expected: object,
) -> None:
    """A flag replaces a malformed variable of the same setting, so the bad variable raises no
    error.
    """
    _clear_env(monkeypatch)
    monkeypatch.setenv(variable, value)
    config = UserConfig.from_args(build_parser().parse_args(argv))
    assert attrgetter(setting)(config) == expected


@pytest.mark.parametrize(
    ("command", "shown"),
    [
        (
            [],
            "--cloud-url CLOUD_URL cloud service WebSocket URL (env MESH_CLOUD_URL, default ws://",
        ),
        (["list"], "--allow-insecure, --no-allow-insecure see the top level help"),
        (
            ["connect"],
            "--quiet, --no-quiet Move periodic status heartbeats to DEBUG logs (env "
            "MESH_QUIET_HEARTBEATS, default off).",
        ),
    ],
    ids=["top", "list", "connect"],
)
def test_the_help_of_each_command_works_whatever_the_environment_holds(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: list[str],
    shown: str,
) -> None:
    """The help of the top level and of each command prints even when the environment holds
    nonsense, and it shows the defaults of the program.
    """
    _clear_env(monkeypatch)
    for name in ("USER_ID", "CLOUD_URL", "ALLOW_INSECURE", "QUIET_HEARTBEATS", "REQUEST_TIMEOUT"):
        monkeypatch.setenv(f"MESH_{name}", "nonsense")
    assert main([*command, "--help"]) == EXIT_OK
    text = " ".join(capsys.readouterr().out.split())
    assert shown in text
    assert "--allow-insecure, --no-allow-insecure" in text
    assert "(default:" not in text  # Python 3.10 appends it to a BooleanOptionalAction


@pytest.mark.parametrize(
    ("variable", "value", "argv"),
    [
        ("MESH_CLOUD_URL", "nonsense", ["list"]),
        ("MESH_ALLOW_INSECURE", "maybe", ["list"]),
        ("MESH_QUIET_HEARTBEATS", "sometimes", ["connect", ROBOT_ID, "--script", "quit"]),
        ("MESH_LOG_LEVEL", "LOUD", ["list"]),
    ],
)
def test_a_malformed_variable_without_its_flag_is_a_configuration_error_that_names_it(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    variable: str,
    value: str,
    argv: list[str],
) -> None:
    """A malformed variable with no flag to override it raises a ``ConfigError`` that names the
    variable. The command line program exits with code 2 and prints the name.
    """
    _clear_env(monkeypatch)
    monkeypatch.setenv(variable, value)
    with pytest.raises(ConfigError, match=variable):
        UserConfig.from_args(build_parser().parse_args(argv))
    assert main(argv) == EXIT_CONFIG_ERROR == 2
    assert variable in capsys.readouterr().out


@pytest.mark.parametrize(
    ("variable", "argv", "setting"),
    [
        ("MESH_QUIET_HEARTBEATS", ["connect", ROBOT_ID, "--no-quiet"], "quiet_heartbeats"),
        ("MESH_ALLOW_INSECURE", ["--no-allow-insecure", "list"], "network.allow_insecure"),
        ("MESH_ALLOW_INSECURE", ["list", "--no-allow-insecure"], "network.allow_insecure"),
    ],
)
def test_a_no_flag_turns_off_what_its_variable_turns_on(
    monkeypatch: pytest.MonkeyPatch, variable: str, argv: list[str], setting: str
) -> None:
    """A ``--no-`` flag switches off a setting that its variable switched on.

    Without the flag the variable wins.
    """
    _clear_env(monkeypatch)
    monkeypatch.setenv(variable, "1")
    parser = build_parser()
    read = attrgetter(setting)
    without_flag = [arg for arg in argv if not arg.startswith("--no-")]
    assert read(UserConfig.from_args(parser.parse_args(without_flag))) is True
    assert read(UserConfig.from_args(parser.parse_args(argv))) is False
