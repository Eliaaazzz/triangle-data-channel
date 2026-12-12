"""Cloud service configuration.

Precedence: command line flag, then ``MESH_*`` environment variable, then default.
The auth secret is read from the environment only.
"""

from __future__ import annotations

import argparse
import os
import ssl
from collections.abc import Sequence
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from cloud_service.player.processing import (
    DEFAULT_CRITICAL_THRESHOLD,
    DEFAULT_WARNING_THRESHOLD,
    Thresholds,
)
from common.auth import MIN_SECRET_CHARS, SECRET_ENV
from common.config import (
    BOOLEAN,
    CLOUD_URL,
    DEFAULT_BIND_HOST,
    DEFAULT_CLOUD_HOST,
    DEFAULT_CLOUD_PORT,
    DEFAULT_LOG_LEVEL,
    ENV_PREFIX,
    INTEGER,
    LOG_LEVEL,
    LOG_LEVELS,
    NUMBER,
    TEXT,
    FromEnv,
    Switch,
    env_bool,
    env_float,
    env_str,
    environment_help,
    is_loopback,
    require_positive,
    require_private_transport,
    resolve_environment,
)
from common.errors import ConfigError
from common.hosts import advertised_host

# The loopback address that reaches a listener on a wildcard address. asyncio sets IPV6_V6ONLY
# on an IPv6 listener, so one on "::" takes IPv6 clients only. "" listens on both families.
_LOOPBACK_OF_WILDCARD = {"0.0.0.0": DEFAULT_CLOUD_HOST, "": DEFAULT_CLOUD_HOST, "::": "::1"}
# Open files this process holds besides its connections: the listening socket, the event
# loop, the standard streams.
_OPEN_FILES_BASE = 64
# Open files one Player process costs this process: its lifeline pipe and the handle that
# waits for its exit.
_OPEN_FILES_PER_PLAYER = 4


@dataclass(frozen=True)
class CloudConfig:
    """Every tunable of the cloud service. Defaults follow docs/DESIGN.md."""

    host: str = DEFAULT_CLOUD_HOST
    port: int = DEFAULT_CLOUD_PORT
    log_level: str = DEFAULT_LOG_LEVEL

    # Security (docs/DESIGN.md section 10)
    auth_secret: str | None = field(default=None, repr=False)
    dev: bool = False
    allow_insecure: bool = False
    tls_cert: str | None = None
    tls_key: str | None = None
    tls_ca: str | None = None  # CA the Player uses to verify this server (private CAs only)

    # Robot liveness
    heartbeat_interval: float = 1.0
    heartbeat_timeout: float = 3.0
    offline_retention: float = 30.0

    # Connection handling
    auth_timeout: float = 5.0
    member_send_timeout: float = 1.0
    ping_interval: float = 5.0
    ping_timeout: float = 5.0
    max_connections: int = 256

    # Session setup and teardown
    player_start_timeout: float = 10.0
    session_setup_timeout: float = 10.0
    player_stop_timeout: float = 3.0
    max_sessions: int = 16

    # Mesh settings sent to every session member in the session offer
    status_interval: float = 1.0
    handshake_interval: float = 0.1
    peer_timeout: float = 3.0
    command_ttl: float = 3.0

    # Player processes
    player_bind_host: str = DEFAULT_BIND_HOST
    player_advertise_host: str | None = None
    player_cloud_url: str | None = None

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` for any setting the service cannot run with."""
        # Every timing must be a finite number above zero.
        for name in (
            "heartbeat_interval",
            "heartbeat_timeout",
            "offline_retention",
            "auth_timeout",
            "member_send_timeout",
            "ping_interval",
            "ping_timeout",
            "player_start_timeout",
            "session_setup_timeout",
            "player_stop_timeout",
            "status_interval",
            "handshake_interval",
            "peer_timeout",
            "command_ttl",
        ):
            require_positive(name, getattr(self, name))
        # Both capacity limits must be finite and above zero as well.
        for name in ("max_connections", "max_sessions"):
            require_positive(name, getattr(self, name))
        # Check the port range. Port 0 lets the operating system pick a free port.
        if not 0 <= self.port <= 65535:
            raise ConfigError(f"port must be between 0 and 65535, got {self.port}")
        # A timeout no longer than its interval would expire between two healthy messages.
        if self.heartbeat_timeout <= self.heartbeat_interval:
            raise ConfigError("heartbeat_timeout must be greater than heartbeat_interval")
        if self.peer_timeout <= self.status_interval:
            raise ConfigError("peer_timeout must be greater than status_interval")
        # TLS needs both files, or neither.
        if bool(self.tls_cert) != bool(self.tls_key):
            raise ConfigError("TLS needs both a certificate and a key")
        self._check_authentication()
        # A listener that other machines can reach needs TLS, unless ``allow_insecure`` is set.
        if not is_loopback(self.host) and not self.tls_enabled and not self.allow_insecure:
            raise ConfigError(
                f"refusing to listen on {self.host or 'all interfaces'} without TLS: "
                "pass --tls-cert and --tls-key, or --allow-insecure on a trusted network"
            )
        self._check_player_settings()

    def _check_player_settings(self) -> None:
        """Check the settings that every Player gets, and make the CA path absolute for them.

        A setting that a Player refuses would fail every session with ``PLAYER_SPAWN_FAILED``.
        """
        if self.player_cloud_url:
            # The Player presents its one time token to this URL.
            require_private_transport(
                self.player_cloud_url, self.allow_insecure, "the Player token"
            )
        if self.tls_ca:
            # A Player starts in the project root, so it needs a path that works from there.
            object.__setattr__(self, "tls_ca", _load_ca_bundle(self.tls_ca))
            if urlsplit(self.dial_back_url(0)).scheme != "wss":
                # A client refuses --tls-ca with a ws:// URL, so every Player would exit.
                raise ConfigError(
                    "--tls-ca is for Players that dial back over wss://, and these dial back "
                    "over ws://: serve TLS with --tls-cert and --tls-key, set a wss:// "
                    "--player-cloud-url, or drop --tls-ca"
                )
        try:
            # The rules that a Robot and a User apply to their own hosts.
            advertised_host(self.player_bind_host, self.player_advertise_host)
        except ConfigError as exc:
            raise ConfigError(
                f"Player {exc}. The flags are --player-bind-host and --player-advertise-host"
            ) from exc

    def _check_authentication(self) -> None:
        """Authentication is on unless the operator asked for dev mode on this machine only."""
        # Dev mode turns authentication off, so it refuses a secret and any listener that other
        # machines can reach.
        if self.dev:
            if self.auth_secret:
                raise ConfigError(
                    f"--dev turns authentication off, and {SECRET_ENV} is set: remove one of them"
                )
            if not is_loopback(self.host):
                raise ConfigError(
                    "--dev runs without authentication and only listens on a loopback "
                    f"address, got {self.host or 'all interfaces'}: set {SECRET_ENV}"
                )
        # Otherwise a secret is required, and it must be long enough to resist guessing.
        elif not self.auth_secret:
            raise ConfigError(
                f"no auth secret: set {SECRET_ENV}, or pass --dev to run without authentication"
            )
        elif len(self.auth_secret) < MIN_SECRET_CHARS:
            raise ConfigError(
                f"{SECRET_ENV} is too short to resist guessing: use at least "
                f"{MIN_SECRET_CHARS} characters, for example from "
                "python -m cloud_service.tokens secret"
            )

    @property
    def tls_enabled(self) -> bool:
        """True when both a certificate and a key are set."""
        return bool(self.tls_cert and self.tls_key)

    @property
    def auth_enabled(self) -> bool:
        """True unless dev mode (``--dev``) turned authentication off."""
        return not self.dev

    @property
    def open_files_needed(self) -> int:
        """Open files of this process at full capacity (see ``common.limits``)."""
        # Robots and users, and the control connection of one Player per session.
        connections = self.max_connections + self.max_sessions
        players = _OPEN_FILES_PER_PLAYER * self.max_sessions
        return _OPEN_FILES_BASE + connections + players

    @property
    def local_host(self) -> str:
        """Host that reaches the control plane from this machine."""
        return _LOOPBACK_OF_WILDCARD.get(self.host, self.host)

    def local_url(self, port: int) -> str:
        """URL that reaches the control plane on ``port`` from this machine."""
        scheme = "wss" if self.tls_enabled else "ws"
        host = self.local_host
        if ":" in host:  # an IPv6 literal needs brackets inside a URL
            host = f"[{host}]"
        return f"{scheme}://{host}:{port}"

    def dial_back_url(self, port: int) -> str:
        """URL a Player uses to reach the control plane: the override, or the local URL."""
        return self.player_cloud_url or self.local_url(port)

    @classmethod
    def from_args(cls, argv: Sequence[str] | None = None) -> CloudConfig:
        """Build the configuration from ``argv`` and the ``MESH_*`` variables.

        A flag wins over its variable, which wins over the default. The secret comes from
        ``MESH_AUTH_SECRET`` only. The variables that pass to every Player are checked too.
        """
        args = resolve_environment(build_parser().parse_args(argv))
        config = cls(auth_secret=env_str("AUTH_SECRET"), **vars(args))
        _check_player_environment()
        return config


def _load_ca_bundle(path: str) -> str:
    """Return ``path`` made absolute, once it loads as a CA bundle. Raise ``ConfigError`` if not."""
    absolute = os.path.abspath(path)
    try:
        ssl.create_default_context(cafile=absolute)
    except (OSError, ssl.SSLError) as exc:
        raise ConfigError(f"cannot load the CA bundle {path!r}: {exc}") from exc
    return absolute


def _check_player_environment() -> None:
    """Read the settings that pass to every Player, with the calls of ``PlayerConfig.from_env``.

    A value that a Player refuses would end every session with ``PLAYER_SPAWN_FAILED``. The
    service refuses it at startup.
    """
    try:
        Thresholds(
            warning=env_float("PLAYER_WARNING_THRESHOLD", DEFAULT_WARNING_THRESHOLD),
            critical=env_float("PLAYER_CRITICAL_THRESHOLD", DEFAULT_CRITICAL_THRESHOLD),
        )
        env_bool("QUIET_HEARTBEATS", False)
    except ConfigError as exc:
        raise ConfigError(f"every Player would refuse its settings: {exc}") from exc


def build_parser() -> argparse.ArgumentParser:
    """Command line interface of ``python -m cloud_service``."""
    defaults = CloudConfig(dev=True)
    parser = argparse.ArgumentParser(
        prog="python -m cloud_service",
        description="Control plane: robot registry, session setup and Player supervision.\n"
        f"Every flag also reads the environment variable {ENV_PREFIX}<FLAG_NAME>.",
        epilog=environment_help(ENVIRONMENT_ONLY),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    _add_listen_arguments(parser, defaults)
    _add_security_arguments(parser)
    _add_timing_arguments(parser, defaults)
    _add_player_arguments(parser, defaults)
    return parser


# The settings of this program that have no flag. The last three are passed on to every Player.
ENVIRONMENT_ONLY = {
    SECRET_ENV: "the secret every token is derived from",
    f"{ENV_PREFIX}PLAYER_WARNING_THRESHOLD": "a Player reports readings at or above this value "
    f"as warning (default {DEFAULT_WARNING_THRESHOLD:g})",
    f"{ENV_PREFIX}PLAYER_CRITICAL_THRESHOLD": "a Player reports readings at or above this value "
    f"as critical (default {DEFAULT_CRITICAL_THRESHOLD:g})",
    f"{ENV_PREFIX}QUIET_HEARTBEATS": "1 keeps the periodic status heartbeats out of the "
    "output of the Players",
}


def _add_listen_arguments(parser: argparse.ArgumentParser, d: CloudConfig) -> None:
    """Add the flags for the listen address, the log level and the two capacity limits."""
    # Each default is a ``FromEnv``: the flag wins, then its ``MESH_*`` variable, then the default
    # in ``d``.
    group = parser.add_argument_group("listen")
    group.add_argument("--host", default=FromEnv("HOST", TEXT, d.host), help="default %(default)s")
    group.add_argument(
        "--port", type=int, default=FromEnv("PORT", INTEGER, d.port), help="default %(default)s"
    )
    group.add_argument(
        "--log-level",
        default=FromEnv("LOG_LEVEL", LOG_LEVEL, d.log_level),
        choices=LOG_LEVELS,
        help="default %(default)s",
    )
    # The two capacity limits. All connections together are capped at their sum.
    group.add_argument(
        "--max-connections",
        type=int,
        default=FromEnv("MAX_CONNECTIONS", INTEGER, d.max_connections),
        help="robots and users connected at once, default %(default)s",
    )
    group.add_argument(
        "--max-sessions",
        type=int,
        default=FromEnv("MAX_SESSIONS", INTEGER, d.max_sessions),
        help="sessions, and so Player processes, alive at once, default %(default)s",
    )


def _add_security_arguments(parser: argparse.ArgumentParser) -> None:
    """Add ``--dev``, ``--allow-insecure`` and the TLS files. The auth secret has no flag."""
    group = parser.add_argument_group(
        "security", f"The auth secret is read from {SECRET_ENV} and has no flag."
    )
    # Both switches also have a ``--no-`` form, which wins over a variable that turned them on.
    group.add_argument(
        "--dev",
        action=Switch,
        default=FromEnv("DEV", BOOLEAN, False),
        help="run without authentication, for local development on a loopback address, default off",
    )
    group.add_argument(
        "--allow-insecure",
        action=Switch,
        default=FromEnv("ALLOW_INSECURE", BOOLEAN, False),
        help="allow a non loopback listen address without TLS, default off",
    )
    # A certificate and a key turn TLS on. ``--tls-ca`` only travels to the Players.
    group.add_argument("--tls-cert", default=FromEnv("TLS_CERT"), help="server certificate (PEM)")
    group.add_argument("--tls-key", default=FromEnv("TLS_KEY"), help="server private key (PEM)")
    group.add_argument(
        "--tls-ca",
        default=FromEnv("TLS_CA"),
        help="CA bundle the Player uses to verify this server, for private CAs",
    )


def _add_timing_arguments(parser: argparse.ArgumentParser, d: CloudConfig) -> None:
    """Add a float flag, in seconds, for each timing an operator may tune."""
    group = parser.add_argument_group("timing (seconds)")
    # Flag and ``CloudConfig`` field of each timing.
    for flag, name in (
        ("--heartbeat-interval", "heartbeat_interval"),
        ("--heartbeat-timeout", "heartbeat_timeout"),
        ("--offline-retention", "offline_retention"),
        ("--auth-timeout", "auth_timeout"),
        ("--player-start-timeout", "player_start_timeout"),
        ("--session-setup-timeout", "session_setup_timeout"),
        ("--player-stop-timeout", "player_stop_timeout"),
        ("--status-interval", "status_interval"),
        ("--handshake-interval", "handshake_interval"),
        ("--peer-timeout", "peer_timeout"),
        ("--command-ttl", "command_ttl"),
    ):
        # An absent flag reads ``MESH_`` plus the field name in capitals.
        default = FromEnv(name.upper(), NUMBER, getattr(d, name))
        group.add_argument(flag, type=float, default=default, help="default %(default)s")


def _add_player_arguments(parser: argparse.ArgumentParser, d: CloudConfig) -> None:
    """Add the flags for each Player's bind host, advertised host and dial back URL."""
    # Every value reaches each Player through its environment.
    group = parser.add_argument_group("player processes")
    group.add_argument(
        "--player-bind-host",
        default=FromEnv("PLAYER_BIND_HOST", TEXT, d.player_bind_host),
        help="interface each Player's pub/sub server binds, default %(default)s",
    )
    group.add_argument(
        "--player-advertise-host",
        default=FromEnv("PLAYER_ADVERTISE_HOST"),
        help="address robots and users dial to reach a Player, required with a wildcard "
        "bind host, default: the bind host",
    )
    # ``CloudConfig`` checks the URL, so a bad one stops the service at startup.
    group.add_argument(
        "--player-cloud-url",
        default=FromEnv("PLAYER_CLOUD_URL", CLOUD_URL),
        help="URL Players use to dial back to this server, default: the --host address, "
        "or loopback for a wildcard host",
    )
