"""Cloud service configuration, the token helper and the Player's lifeline watcher."""

from __future__ import annotations

import asyncio
import contextlib
import io
import ipaddress
import logging
import os
import socket
import threading
import time
import types
from pathlib import Path

import pytest
import trustme

from benchmarks.latency import open_files_message
from cloud_service import __main__ as cloud_main
from cloud_service import tokens
from cloud_service.app import subprocess_launcher
from cloud_service.config import CloudConfig, build_parser
from cloud_service.player import PLAYER_SETTINGS_ENV
from cloud_service.player.__main__ import EXIT_FORCED, LIFELINE_LOG_THREAD, watch_lifeline
from cloud_service.supervisor import PlayerSpec, SubprocessPlayerLauncher
from common.auth import MIN_SECRET_CHARS, SECRET_ENV, derive_token
from common.config import environment_help, is_loopback
from common.control import WebSocketChannel
from common.errors import ConfigError
from common.topics import Role
from tests.helpers import GENEROUS, eventually
from tests.unit.test_logging_utils import StalledStream

SECRET = "config-test-secret-0123456789abcdef"


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("MESH_"):
            monkeypatch.delenv(name)


# ---------------------------------------------------------------------------------- config


def test_the_server_refuses_to_run_open_by_accident() -> None:
    with pytest.raises(ConfigError, match="MESH_AUTH_SECRET"):
        CloudConfig()
    assert CloudConfig(auth_secret=SECRET).auth_enabled
    assert not CloudConfig(dev=True).auth_enabled


def test_dev_mode_never_overrides_a_secret() -> None:
    # A leftover MESH_DEV=1 next to a real secret must stop the server, not open it.
    with pytest.raises(ConfigError, match="remove one of them"):
        CloudConfig(dev=True, auth_secret=SECRET)


@pytest.mark.parametrize("host", ["0.0.0.0", "", "192.168.1.20", "robot-cloud.example"])
def test_dev_mode_only_listens_on_loopback(host: str) -> None:
    with pytest.raises(ConfigError, match="loopback"):
        CloudConfig(dev=True, host=host, allow_insecure=True)
    with pytest.raises(ConfigError, match="loopback"):
        CloudConfig(dev=True, host=host, tls_cert="cert.pem", tls_key="key.pem")


def test_a_secret_that_can_be_guessed_is_refused() -> None:
    with pytest.raises(ConfigError, match=f"at least {MIN_SECRET_CHARS} characters"):
        CloudConfig(auth_secret="x" * (MIN_SECRET_CHARS - 1))
    assert CloudConfig(auth_secret="x" * MIN_SECRET_CHARS).auth_enabled


def test_the_secret_never_shows_up_in_a_repr() -> None:
    assert SECRET not in repr(CloudConfig(auth_secret=SECRET))


def test_the_help_names_every_setting_that_has_no_flag() -> None:
    text = build_parser().format_help()
    for name in (SECRET_ENV, *PLAYER_SETTINGS_ENV):
        assert name in text


def test_the_open_files_a_server_needs_grow_with_its_capacity() -> None:
    small = CloudConfig(dev=True, max_connections=10, max_sessions=1)
    more_connections = CloudConfig(dev=True, max_connections=1000, max_sessions=1)
    more_sessions = CloudConfig(dev=True, max_connections=10, max_sessions=100)
    assert more_connections.open_files_needed - small.open_files_needed == 990
    assert more_sessions.open_files_needed > small.open_files_needed
    # The default capacity passes the 256 open files macOS gives a process.
    assert CloudConfig(dev=True).open_files_needed > 256


def test_the_open_files_cover_the_control_connection_of_every_player() -> None:
    one = CloudConfig(dev=True, max_connections=10, max_sessions=1)
    two = CloudConfig(dev=True, max_connections=10, max_sessions=2)
    # One more session: four files for the Player process, one for its control connection.
    assert two.open_files_needed - one.open_files_needed == 4 + 1


def test_the_help_fits_a_terminal_of_80_columns() -> None:
    # The parser prints the description and the settings as written, so they wrap themselves.
    for line in build_parser().format_help().splitlines():
        if not line.startswith(("usage:", " ")) or line.startswith("  MESH_"):
            assert len(line) <= 79, line
    settings = {"MESH_A": "word " * 40, "MESH_LONGER_NAME": "short"}
    lines = environment_help(settings).splitlines()
    assert all(len(line) <= 79 for line in lines)
    assert lines[1].startswith("  MESH_A            word")
    assert lines[2].startswith(" " * 20 + "word")  # a wrapped line continues under the text
    assert lines[-1] == "  MESH_LONGER_NAME  short"
    assert environment_help({}) == ""


def test_main_raises_the_limit_on_open_files_before_it_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    order: list[str] = []

    async def serve(config: CloudConfig) -> None:
        order.append("serve")

    monkeypatch.setattr(cloud_main, "setup_logging", lambda level: None)
    monkeypatch.setattr(cloud_main, "interrupt_on_break", lambda: None)
    monkeypatch.setattr(cloud_main, "ensure_open_files", lambda config: order.append("limit"))
    monkeypatch.setattr(cloud_main, "_run", serve)
    assert cloud_main.main(["--dev"]) == 0
    assert order == ["limit", "serve"]


def test_a_limit_on_open_files_below_the_capacity_is_reported_at_start(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    config = CloudConfig(dev=True)
    asked: list[int] = []

    def short_by_a_lot(needed: int) -> int | None:
        asked.append(needed)
        return 100

    monkeypatch.setattr(cloud_main, "open_file_shortfall", short_by_a_lot)
    with caplog.at_level(logging.WARNING, logger="cloud"):
        cloud_main.ensure_open_files(config)
    assert asked == [config.open_files_needed]
    assert "may open 100 files" in caplog.text

    caplog.clear()
    monkeypatch.setattr(cloud_main, "open_file_shortfall", lambda needed: None)
    with caplog.at_level(logging.WARNING, logger="cloud"):
        cloud_main.ensure_open_files(config)
    assert not caplog.records


def test_the_file_limit_warning_says_the_hard_limit_has_to_rise(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # open_file_shortfall has raised the soft limit as far as it goes before this is written.
    config = CloudConfig(dev=True)
    needed = config.open_files_needed
    monkeypatch.setattr(cloud_main, "open_file_shortfall", lambda wanted: 200)
    with caplog.at_level(logging.WARNING, logger="cloud"):
        cloud_main.ensure_open_files(config)
    [record] = caplog.records  # one log line
    text = record.getMessage()
    assert "\n" not in text
    assert f"may open 200 files, and {config.max_connections} connections" in text
    assert "hard limit" in text
    assert f"ulimit -Hn {needed}" in text
    assert "ulimit -n" not in text  # that raises the soft limit again, which is at its top
    assert "kern.maxfilesperproc" in text  # the cap on macOS, where no hard limit is set
    assert "or lower --max-connections" in text
    # The advice is the one the benchmark gives for the same situation.
    advice = (
        f"On Linux the hard limit has to rise (as root: ulimit -Hn {needed}), "
        "on macOS the kernel setting kern.maxfilesperproc"
    )
    assert advice in text
    assert advice in open_files_message([8], needed, 200)


def test_a_public_listen_address_needs_tls_or_an_explicit_override() -> None:
    for host in ("0.0.0.0", "", "192.168.1.20", "robot-cloud.example"):
        with pytest.raises(ConfigError, match="without TLS"):
            CloudConfig(auth_secret=SECRET, host=host)
        assert CloudConfig(auth_secret=SECRET, host=host, allow_insecure=True).host == host
        secured = CloudConfig(auth_secret=SECRET, host=host, tls_cert="c.pem", tls_key="k.pem")
        assert secured.tls_enabled
    for host in ("127.0.0.1", "localhost", "LOCALHOST", "::1"):
        assert is_loopback(host)
        assert not CloudConfig(dev=True, host=host).tls_enabled


MAPPED_LOOPBACK = ["::ffff:127.0.0.1", "::ffff:127.8.8.8", "::ffff:7f00:1", "::FFFF:127.0.0.1"]
MAPPED_ELSEWHERE = ["::ffff:10.0.0.1", "::ffff:8.8.8.8", "::ffff:169.254.1.1", "::ffff:0.0.0.0"]


@pytest.mark.parametrize("host", MAPPED_LOOPBACK)
def test_an_ipv4_mapped_loopback_address_is_loopback(host: str) -> None:
    assert is_loopback(host)


@pytest.mark.parametrize("host", MAPPED_ELSEWHERE)
def test_an_ipv4_mapped_address_elsewhere_is_no_loopback(host: str) -> None:
    assert not is_loopback(host)


def test_a_mapped_address_is_judged_by_its_ipv4_part_whatever_the_python_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Python 3.11 answers False for ::ffff:127.0.0.1, 3.10 and 3.13 answer True. This is the
    # 3.11 answer: only ::1 itself counts for an IPv6 address.
    monkeypatch.setattr(ipaddress.IPv6Address, "is_loopback", property(lambda a: int(a) == 1))
    assert is_loopback("::1")
    for host in MAPPED_LOOPBACK:
        assert is_loopback(host)
    for host in MAPPED_ELSEWHERE:
        assert not is_loopback(host)


@pytest.mark.parametrize(
    ("peer", "local"),
    [
        ("127.0.0.1", True),
        ("::1", True),
        ("::ffff:127.0.0.1", True),  # a dual stack listener shows an IPv4 client like this
        ("10.0.0.7", False),
        ("::ffff:10.0.0.7", False),
    ],
)
def test_a_websocket_peer_is_local_by_its_address_even_when_it_is_ipv4_mapped(
    monkeypatch: pytest.MonkeyPatch, peer: str, local: bool
) -> None:
    monkeypatch.setattr(ipaddress.IPv6Address, "is_loopback", property(lambda a: int(a) == 1))
    channel = WebSocketChannel(types.SimpleNamespace(remote_address=(peer, 5000, 0, 0)))
    assert channel.remote_is_local is local


@pytest.mark.parametrize(
    "overrides",
    [
        {"heartbeat_interval": 0},
        {"command_ttl": -1.0},
        {"command_ttl": float("nan")},
        {"heartbeat_timeout": float("inf")},
        {"peer_timeout": float("nan")},
        {"max_sessions": 0},
        {"max_connections": 0},
        {"port": 70000},
        {"port": -1},
        {"heartbeat_interval": 2.0, "heartbeat_timeout": 2.0},
        {"status_interval": 3.0, "peer_timeout": 3.0},
        {"tls_cert": "cert.pem"},
        {"tls_key": "key.pem"},
    ],
)
def test_inconsistent_settings_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ConfigError):
        CloudConfig(dev=True, **overrides)  # type: ignore[arg-type]


def test_urls_for_local_clients_and_for_players() -> None:
    plain = CloudConfig(dev=True)
    assert plain.local_url(8765) == "ws://127.0.0.1:8765"
    assert plain.dial_back_url(8765) == "ws://127.0.0.1:8765"
    everywhere = CloudConfig(auth_secret=SECRET, host="0.0.0.0", tls_cert="c.pem", tls_key="k.pem")
    assert everywhere.local_url(443) == "wss://127.0.0.1:443"  # a wildcard is no destination
    assert CloudConfig(dev=True, host="::1").local_url(8765) == "ws://[::1]:8765"
    override = CloudConfig(dev=True, player_cloud_url="wss://cloud.internal:9000")
    assert override.dial_back_url(8765) == "wss://cloud.internal:9000"
    assert override.local_url(8765) == "ws://127.0.0.1:8765"


def test_players_dial_a_server_on_the_ipv6_wildcard_on_the_ipv6_loopback() -> None:
    # asyncio sets IPV6_V6ONLY on an IPv6 listener, so a server on "::" takes no IPv4 client.
    ipv6 = CloudConfig(auth_secret=SECRET, host="::", allow_insecure=True)
    assert ipv6.local_url(8765) == "ws://[::1]:8765"
    assert ipv6.dial_back_url(8765) == "ws://[::1]:8765"
    for host in ("0.0.0.0", ""):  # "" listens on IPv4 and IPv6
        ipv4 = CloudConfig(auth_secret=SECRET, host=host, allow_insecure=True)
        assert ipv4.dial_back_url(8765) == "ws://127.0.0.1:8765"


def test_the_player_token_only_travels_in_clear_text_on_request() -> None:
    with pytest.raises(ConfigError, match="the Player token"):
        CloudConfig(dev=True, player_cloud_url="ws://10.0.0.5:8765")
    trusted = CloudConfig(dev=True, allow_insecure=True, player_cloud_url="ws://10.0.0.5:8765")
    assert trusted.dial_back_url(1) == "ws://10.0.0.5:8765"
    assert CloudConfig(dev=True, player_cloud_url="ws://localhost:9000").dial_back_url(1)
    with pytest.raises(ConfigError, match="invalid cloud URL"):
        CloudConfig(dev=True, player_cloud_url="http://10.0.0.5:8765")


def test_flags_and_environment_fill_the_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MESH_AUTH_SECRET", SECRET)
    monkeypatch.setenv("MESH_PORT", "9100")
    monkeypatch.setenv("MESH_COMMAND_TTL", "1.5")
    monkeypatch.setenv("MESH_MAX_SESSIONS", "4")
    config = CloudConfig.from_args(["--heartbeat-timeout", "9", "--player-bind-host", "10.0.0.5"])
    assert (config.port, config.command_ttl, config.max_sessions) == (9100, 1.5, 4)
    assert config.heartbeat_timeout == 9.0
    assert config.player_bind_host == "10.0.0.5"
    assert config.auth_secret == SECRET
    assert not config.dev
    assert CloudConfig.from_args(["--port", "9200"]).port == 9200  # a flag beats the environment


def test_the_secret_has_no_flag_and_dev_mode_is_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ConfigError):
        CloudConfig.from_args([])
    with pytest.raises(SystemExit):
        CloudConfig.from_args(["--auth-secret", SECRET])
    assert CloudConfig.from_args(["--dev"]).dev
    monkeypatch.setenv("MESH_DEV", "true")
    assert CloudConfig.from_args([]).dev
    monkeypatch.setenv("MESH_PORT", "not-a-number")
    with pytest.raises(ConfigError, match="MESH_PORT"):
        CloudConfig.from_args([])


# ------------------------------------------------------- Player settings, checked at start


def keep_main_off_the_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stop ``main`` from changing the log handlers, Ctrl+Break handling and the file limit."""
    monkeypatch.setattr(cloud_main, "setup_logging", lambda level=None: None)
    monkeypatch.setattr(cloud_main, "interrupt_on_break", lambda: None)
    monkeypatch.setattr(cloud_main, "ensure_open_files", lambda config: None)


def start(monkeypatch: pytest.MonkeyPatch, argv: list[str]) -> tuple[int, bool]:
    """Run ``main`` with ``argv``. Return its exit code and whether it went on to serve."""
    served: list[CloudConfig] = []

    async def serve(config: CloudConfig) -> None:
        served.append(config)

    keep_main_off_the_process(monkeypatch)
    monkeypatch.setattr(cloud_main, "_run", serve)
    return cloud_main.main(argv), bool(served)


def test_a_port_that_is_taken_stops_the_server_at_startup(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    keep_main_off_the_process(monkeypatch)
    with socket.socket() as other_program:
        other_program.bind(("127.0.0.1", 0))
        other_program.listen()
        port = other_program.getsockname()[1]
        code = cloud_main.main(["--dev", "--host", "127.0.0.1", "--port", str(port)])
    assert code == cloud_main.EXIT_CONFIG
    [line] = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert line.getMessage().startswith(f"cannot serve on 127.0.0.1:{port}: ")
    assert line.exc_info is None  # one line that names the cause, no traceback


def test_a_relative_ca_bundle_reaches_the_players_as_an_absolute_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A Player starts in the project root, where the operator's relative path leads nowhere.
    trustme.CA().cert_pem.write_to_path(str(tmp_path / "ca.pem"))
    monkeypatch.chdir(tmp_path)
    argv = ["--dev", "--tls-ca", "ca.pem", "--player-cloud-url", "wss://cloud.example:8765"]
    config = CloudConfig.from_args(argv)
    assert config.tls_ca is not None
    assert os.path.isabs(config.tls_ca)
    assert os.path.samefile(config.tls_ca, tmp_path / "ca.pem")
    launcher = subprocess_launcher(config, 8765)
    assert isinstance(launcher, SubprocessPlayerLauncher)
    player_environment = launcher._environment(PlayerSpec("session-1", "jetbot-01", "token"))
    assert player_environment["MESH_TLS_CA"] == config.tls_ca


@pytest.mark.parametrize("content", [None, "", "this is no certificate"])
def test_a_ca_bundle_that_does_not_load_stops_the_server_at_startup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    content: str | None,
) -> None:
    path = tmp_path / "ca.pem"
    if content is not None:
        path.write_text(content)
    assert start(monkeypatch, ["--dev", "--tls-ca", str(path)]) == (cloud_main.EXIT_CONFIG, False)
    assert "cannot load the CA bundle" in caplog.text


@pytest.mark.parametrize("bind_host", ["0.0.0.0", "*"])
def test_a_wildcard_player_bind_host_without_an_advertise_host_stops_the_server_at_startup(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, bind_host: str
) -> None:
    argv = ["--dev", "--player-bind-host", bind_host]
    assert start(monkeypatch, argv) == (cloud_main.EXIT_CONFIG, False)
    assert "wildcard address" in caplog.text
    assert "--player-advertise-host" in caplog.text
    advertised = [*argv, "--player-advertise-host", "cloud.example"]
    assert start(monkeypatch, advertised) == (cloud_main.EXIT_OK, True)


def test_an_ipv6_player_bind_host_is_refused_at_startup_with_its_own_reason(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    assert start(monkeypatch, ["--dev", "--player-bind-host", "::1"]) == (
        cloud_main.EXIT_CONFIG,
        False,
    )
    assert "IPv6" in caplog.text
    assert "wildcard" not in caplog.text


def test_a_ca_bundle_for_players_that_dial_back_over_ws_stops_the_server_at_startup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # Every Player refuses --tls-ca with a ws:// URL, so every session would fail.
    path = tmp_path / "ca.pem"
    trustme.CA().cert_pem.write_to_path(str(path))
    argv = ["--dev", "--tls-ca", str(path)]
    assert start(monkeypatch, argv) == (cloud_main.EXIT_CONFIG, False)
    assert "--tls-ca" in caplog.text
    assert "ws://" in caplog.text
    secure = [*argv, "--player-cloud-url", "wss://cloud.example:8765"]
    assert start(monkeypatch, secure) == (cloud_main.EXIT_OK, True)


@pytest.mark.parametrize(
    ("name", "value", "explanation"),
    [
        ("MESH_PLAYER_WARNING_THRESHOLD", "warm", "MESH_PLAYER_WARNING_THRESHOLD must be a number"),
        ("MESH_PLAYER_CRITICAL_THRESHOLD", "nan", "thresholds must be finite numbers"),
        ("MESH_PLAYER_WARNING_THRESHOLD", "45", "must be below the critical threshold"),
        ("MESH_QUIET_HEARTBEATS", "sometimes", "MESH_QUIET_HEARTBEATS must be a boolean"),
    ],
)
def test_a_player_setting_that_every_player_refuses_stops_the_server_at_startup(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    name: str,
    value: str,
    explanation: str,
) -> None:
    monkeypatch.setenv(name, value)
    assert start(monkeypatch, ["--dev"]) == (cloud_main.EXIT_CONFIG, False)
    assert explanation in caplog.text


def test_player_settings_that_a_player_accepts_let_the_server_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MESH_PLAYER_WARNING_THRESHOLD", "35")
    monkeypatch.setenv("MESH_PLAYER_CRITICAL_THRESHOLD", "45.5")
    monkeypatch.setenv("MESH_QUIET_HEARTBEATS", "1")
    assert start(monkeypatch, ["--dev"]) == (cloud_main.EXIT_OK, True)


# ----------------------------------------------------------------- flags and their variables


@pytest.mark.parametrize(
    ("variable", "value", "argv", "setting", "expected"),
    [
        ("MESH_PORT", "abc", ["--dev", "--port", "9100"], "port", 9100),
        ("MESH_COMMAND_TTL", "soon", ["--dev", "--command-ttl", "1.5"], "command_ttl", 1.5),
        ("MESH_DEV", "sometimes", ["--dev"], "dev", True),
        ("MESH_ALLOW_INSECURE", "maybe", ["--dev", "--no-allow-insecure"], "allow_insecure", False),
        ("MESH_LOG_LEVEL", "LOUD", ["--dev", "--log-level", "DEBUG"], "log_level", "DEBUG"),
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
    monkeypatch.setenv(variable, value)
    assert getattr(CloudConfig.from_args(argv), setting) == expected


def test_the_help_works_whatever_the_environment_holds(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("PORT", "COMMAND_TTL", "DEV", "ALLOW_INSECURE", "PLAYER_CLOUD_URL", "LOG_LEVEL"):
        monkeypatch.setenv(f"MESH_{name}", "nonsense")
    with pytest.raises(SystemExit) as exc_info:
        cloud_main.main(["--help"])
    assert exc_info.value.code == 0
    text = " ".join(capsys.readouterr().out.split())
    # Each flag reads MESH_<FLAG_NAME>, and the help shows the default the program has.
    assert "the environment variable MESH_<FLAG_NAME>" in text
    assert "--port PORT default 8765" in text
    assert "--command-ttl COMMAND_TTL default 3.0" in text
    assert "--dev, --no-dev run without authentication" in text
    assert "--allow-insecure, --no-allow-insecure allow a non loopback" in text
    assert "(default:" not in text  # Python 3.10 appends it to a BooleanOptionalAction


@pytest.mark.parametrize(
    ("variable", "value", "argv"),
    [
        ("MESH_PORT", "abc", ["--dev"]),
        ("MESH_DEV", "sometimes", []),
        ("MESH_PLAYER_CLOUD_URL", "nonsense", ["--dev"]),
        ("MESH_LOG_LEVEL", "LOUD", ["--dev"]),
    ],
)
def test_a_malformed_variable_without_its_flag_stops_the_server_and_is_named(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    variable: str,
    value: str,
    argv: list[str],
) -> None:
    monkeypatch.setenv(variable, value)
    assert start(monkeypatch, argv) == (cloud_main.EXIT_CONFIG, False)
    assert variable in caplog.text


@pytest.mark.parametrize(
    ("variable", "flag", "setting"),
    [
        ("MESH_DEV", "--no-dev", "dev"),
        ("MESH_ALLOW_INSECURE", "--no-allow-insecure", "allow_insecure"),
    ],
)
def test_a_no_flag_turns_off_what_its_variable_turns_on(
    monkeypatch: pytest.MonkeyPatch, variable: str, flag: str, setting: str
) -> None:
    monkeypatch.setenv(variable, "1")
    monkeypatch.setenv(SECRET_ENV, SECRET)  # the server needs it once --no-dev is given
    assert getattr(CloudConfig.from_args([flag]), setting) is False


# ---------------------------------------------------------------------------- token helper


def test_the_token_helper_prints_the_token_and_nothing_else(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("MESH_AUTH_SECRET", SECRET)
    assert tokens.main(["robot", "jetbot-01"]) == tokens.EXIT_OK
    captured = capsys.readouterr()
    assert captured.out == derive_token(SECRET, Role.ROBOT, "jetbot-01") + "\n"
    assert captured.err == ""
    assert tokens.main(["user", "alice"]) == tokens.EXIT_OK
    assert capsys.readouterr().out.strip() == derive_token(SECRET, Role.USER, "alice")


def test_the_token_helper_creates_a_secret_the_server_accepts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert tokens.main(["secret"]) == tokens.EXIT_OK
    first = capsys.readouterr().out.strip()
    assert tokens.main(["secret"]) == tokens.EXIT_OK
    second = capsys.readouterr().out.strip()
    assert first != second
    assert CloudConfig(auth_secret=first).auth_enabled


def test_the_token_helper_reports_a_missing_secret_and_bad_ids(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert tokens.main(["robot", "jetbot-01"]) == tokens.EXIT_USAGE
    assert "MESH_AUTH_SECRET is not set" in capsys.readouterr().err
    monkeypatch.setenv("MESH_AUTH_SECRET", "too-short")
    assert tokens.main(["robot", "jetbot-01"]) == tokens.EXIT_USAGE
    assert f"at least {MIN_SECRET_CHARS} characters" in capsys.readouterr().err
    monkeypatch.setenv("MESH_AUTH_SECRET", SECRET)
    assert tokens.main(["robot"]) == tokens.EXIT_USAGE
    assert "a robot id is required" in capsys.readouterr().err
    assert tokens.main(["robot", "not a valid id"]) == tokens.EXIT_USAGE
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "invalid robot id" in captured.err
    with pytest.raises(SystemExit):
        tokens.main(["player", "anything"])  # Players get one time tokens, never derived ones


# -------------------------------------------------------------------------------- lifeline


class PipeStdin:
    """Stands in for ``sys.stdin`` of a Player: the read end of a pipe."""

    def __init__(self) -> None:
        self.read_fd, self.write_fd = os.pipe()

    def isatty(self) -> bool:
        return False

    def fileno(self) -> int:
        return self.read_fd

    def close(self) -> None:
        for descriptor in (self.read_fd, self.write_fd):
            with contextlib.suppress(OSError):
                os.close(descriptor)


async def test_the_lifeline_watcher_fires_when_the_parent_end_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stdin = PipeStdin()
    monkeypatch.setattr("sys.stdin", stdin)
    closed = asyncio.Event()
    forced: list[int] = []
    exited = threading.Event()

    def force_exit(code: int) -> None:
        forced.append(code)
        exited.set()

    loop = asyncio.get_running_loop()
    try:
        thread = watch_lifeline(loop, closed.set, grace=0.05, force_exit=force_exit)
        assert thread is not None
        assert thread.daemon
        os.write(stdin.write_fd, b"ignored")  # data on the lifeline means nothing
        await asyncio.sleep(0.05)
        assert not closed.is_set()

        os.close(stdin.write_fd)  # the cloud service closed its end, or died
        await asyncio.wait_for(closed.wait(), 2.0)
        # A Player that is still alive after the grace period is forced out.
        await asyncio.to_thread(exited.wait, 2.0)
        assert forced == [EXIT_FORCED]
    finally:
        stdin.close()


class SlowStream(io.StringIO):
    """A stderr that takes every line, each after a moment."""

    def write(self, text: str) -> int:
        time.sleep(0.05)
        return super().write(text)


async def test_the_forced_exit_waits_for_its_last_line_on_a_slow_stderr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stdin = PipeStdin()
    monkeypatch.setattr("sys.stdin", stdin)
    # The wait for the line is bounded. This machine may be slow, so the bound here is wide.
    monkeypatch.setattr("cloud_service.player.__main__.LAST_LINE_TIMEOUT", GENEROUS)
    stderr = SlowStream()
    slow = logging.StreamHandler(stderr)
    logging.getLogger("player").addHandler(slow)
    written_at_exit: list[str] = []
    exited = threading.Event()

    def force_exit(code: int) -> None:
        written_at_exit.append(stderr.getvalue())
        exited.set()

    loop = asyncio.get_running_loop()
    try:
        thread = watch_lifeline(loop, lambda: None, grace=0.05, force_exit=force_exit)
        assert thread is not None
        os.close(stdin.write_fd)  # the cloud service died
        assert await asyncio.to_thread(exited.wait, 2.0)
        assert "exiting now" in written_at_exit[0]  # the line says why the Player ended
    finally:
        logging.getLogger("player").removeHandler(slow)
        stdin.close()


class UnreadableStdin(PipeStdin):
    """A ``sys.stdin`` whose descriptor cannot be read: the write end of its pipe."""

    def fileno(self) -> int:
        return self.write_fd


async def test_a_lifeline_that_cannot_be_read_stops_the_player_like_a_closed_one(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="player")
    stdin = UnreadableStdin()
    monkeypatch.setattr("sys.stdin", stdin)
    closed = asyncio.Event()
    forced: list[int] = []
    exited = threading.Event()

    def force_exit(code: int) -> None:
        forced.append(code)
        exited.set()

    loop = asyncio.get_running_loop()
    try:
        thread = watch_lifeline(loop, closed.set, grace=0.05, force_exit=force_exit)
        assert thread is not None
        await asyncio.wait_for(closed.wait(), 2.0)  # the read fails at once
        await asyncio.to_thread(exited.wait, 2.0)
        assert forced == [EXIT_FORCED]
        # The same line as for a closed lifeline. Nothing waits for it, so it may come late.
        await eventually(lambda: "lifeline closed" in caplog.text, what="the first line")
    finally:
        stdin.close()


async def test_a_stderr_that_takes_no_output_holds_up_neither_the_stop_nor_the_forced_exit(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    # The Player inherits the Cloud Service's stderr. Once the Cloud Service is gone, nothing
    # but the lifeline ends a Player whose writes to that stderr block.
    caplog.set_level(logging.INFO, logger="player")
    stdin = PipeStdin()
    monkeypatch.setattr("sys.stdin", stdin)
    stderr = StalledStream()
    stalled = logging.StreamHandler(stderr)
    logging.getLogger("player").addHandler(stalled)
    closed = asyncio.Event()
    forced: list[int] = []
    exited = threading.Event()

    def force_exit(code: int) -> None:
        forced.append(code)
        exited.set()

    loop = asyncio.get_running_loop()
    try:
        thread = watch_lifeline(loop, closed.set, grace=0.05, force_exit=force_exit)
        assert thread is not None
        os.close(stdin.write_fd)  # the cloud service died
        assert await asyncio.to_thread(exited.wait, 2.0), "a stalled stderr held up the exit"
        assert closed.is_set()  # the runtime was asked to stop as well
        assert forced == [EXIT_FORCED]
        assert stderr.getvalue() == ""  # no line got through meanwhile
        # The lines were only late: they follow once stderr takes output again.
        stderr.resume()
        lines = ("lifeline closed", "exiting now")
        await eventually(lambda: all(line in stderr.getvalue() for line in lines), what="lines")
        await asyncio.to_thread(thread.join, 2.0)
    finally:
        stderr.resume()
        logging.getLogger("player").removeHandler(stalled)
        stdin.close()


async def test_a_log_line_that_gets_no_thread_is_lost_and_the_exit_still_comes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stdin = PipeStdin()
    monkeypatch.setattr("sys.stdin", stdin)
    start = threading.Thread.start

    def start_no_log_thread(thread: threading.Thread) -> None:
        if thread.name == LIFELINE_LOG_THREAD:
            raise RuntimeError("can't start new thread")  # as at the system's thread limit
        start(thread)

    monkeypatch.setattr(threading.Thread, "start", start_no_log_thread)
    closed = asyncio.Event()
    forced: list[int] = []
    exited = threading.Event()

    def force_exit(code: int) -> None:
        forced.append(code)
        exited.set()

    loop = asyncio.get_running_loop()
    try:
        thread = watch_lifeline(loop, closed.set, grace=0.05, force_exit=force_exit)
        assert thread is not None
        os.close(stdin.write_fd)  # the cloud service died
        assert await asyncio.to_thread(exited.wait, 2.0), "a lost log line held up the exit"
        assert closed.is_set()
        assert forced == [EXIT_FORCED]
    finally:
        stdin.close()


async def test_no_lifeline_without_a_parent_pipe(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()

    class Terminal(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr("sys.stdin", Terminal())
    assert watch_lifeline(loop, lambda: None) is None  # started by hand in a terminal
    monkeypatch.setattr("sys.stdin", io.StringIO())  # no file descriptor behind it
    assert watch_lifeline(loop, lambda: None) is None
    monkeypatch.setattr("sys.stdin", None)
    assert watch_lifeline(loop, lambda: None) is None
