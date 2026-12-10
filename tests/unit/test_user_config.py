"""Unit tests for ``user.config``."""

from __future__ import annotations

import pytest

from common.config import DEFAULT_BIND_HOST, DEFAULT_CLOUD_URL, DEFAULT_LOG_LEVEL
from common.errors import ConfigError
from user.cli import build_parser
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
    "MESH_REQUEST_TIMEOUT",
    "MESH_CONNECT_TIMEOUT",
    "MESH_ARM_WAIT_TIMEOUT",
    "MESH_STOP_RETRY_INTERVAL",
    "MESH_STOP_CONFIRM_TIMEOUT",
    "MESH_QUIET_HEARTBEATS",
)


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_defaults_when_environment_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    config = UserConfig.from_env()
    assert config.user_id == DEFAULT_USER_ID
    assert config.token is None
    assert config.network.cloud_url == DEFAULT_CLOUD_URL
    assert config.network.bind_host == DEFAULT_BIND_HOST
    assert config.network.advertise_host is None
    assert config.network.tls_ca is None
    assert config.network.log_level == DEFAULT_LOG_LEVEL
    assert config.request_timeout == DEFAULT_REQUEST_TIMEOUT
    assert config.connect_timeout == DEFAULT_CONNECT_TIMEOUT
    assert config.arm_wait_timeout == DEFAULT_ARM_WAIT_TIMEOUT
    assert config.stop_retry_interval == DEFAULT_STOP_RETRY_INTERVAL
    assert config.stop_confirm_timeout == DEFAULT_STOP_CONFIRM_TIMEOUT
    assert config.quiet_heartbeats is False


def test_environment_variables_override_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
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
    _clear_env(monkeypatch)
    monkeypatch.setenv("MESH_USER_ID", "from-env")
    monkeypatch.setenv("MESH_CLOUD_URL", "wss://env.example:8765")
    monkeypatch.setenv("MESH_TOKEN", "env-token")
    monkeypatch.setenv("MESH_QUIET_HEARTBEATS", "false")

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
    config = UserConfig.from_args(args)
    assert config.user_id == "from-flag"
    assert config.network.cloud_url == "wss://flag.example:9999"
    assert config.network.bind_host == "127.0.0.2"
    assert config.network.advertise_host == "127.0.0.2"
    assert config.network.log_level == "WARNING"
    assert config.quiet_heartbeats is True
    assert config.token == "env-token"


def test_root_level_flags_also_work_before_subcommand(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    parser = build_parser()
    args = parser.parse_args(["--user-id", "root-user", "--cloud-url", "wss://x:1234", "list"])
    config = UserConfig.from_args(args)
    assert config.user_id == "root-user"
    assert config.network.cloud_url == "wss://x:1234"


def test_a_token_needs_tls_or_an_explicit_override(monkeypatch: pytest.MonkeyPatch) -> None:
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
    _clear_env(monkeypatch)
    parser = build_parser()
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args(["list", "--token", "leaked"])
    assert exc_info.value.code == 2


@pytest.mark.parametrize("bad_user_id", ["", "-leading-dash", "bad/slash", "has space", "a" * 65])
def test_invalid_user_id_raises_config_error(bad_user_id: str) -> None:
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
    with pytest.raises(ConfigError):
        UserConfig(**{field_name: bad_value})


def test_invalid_environment_number_raises_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    monkeypatch.setenv("MESH_REQUEST_TIMEOUT", "not-a-number")
    with pytest.raises(ConfigError):
        UserConfig.from_env()
