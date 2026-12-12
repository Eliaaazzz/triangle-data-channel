"""Configuration helpers shared by every entry point.

Precedence everywhere: command line flag, then environment variable, then default.
Environment variables use the ``MESH_`` prefix. Secrets are read from the environment only,
because command line arguments are visible in process listings.

The argparse default of a flag that has a variable is a ``FromEnv``. ``parse_args`` puts the
value of each flag on the command line in its place, and ``resolve_environment`` then reads
the variables of the flags that were absent. So a flag wins over its variable, malformed or
not, and ``--help`` reads no variable at all.
"""

from __future__ import annotations

import argparse
import ipaddress
import math
import os
import textwrap
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Generic, TypeVar
from urllib.parse import urlsplit

from common.errors import ConfigError

T = TypeVar("T")
D = TypeVar("D")

ENV_PREFIX = "MESH_"

DEFAULT_CLOUD_HOST = "127.0.0.1"
DEFAULT_CLOUD_PORT = 8765
DEFAULT_CLOUD_URL = f"ws://{DEFAULT_CLOUD_HOST}:{DEFAULT_CLOUD_PORT}"
DEFAULT_BIND_HOST = "127.0.0.1"
DEFAULT_LOG_LEVEL = "INFO"
# The levels that --log-level and MESH_LOG_LEVEL accept.
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
# The widest line of a help text: one column short of the classic terminal.
HELP_WIDTH = 79

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


@dataclass(frozen=True)
class Kind(Generic[T]):
    """How the text of a variable becomes a value."""

    # Raises ValueError or ConfigError for a text it cannot read.
    parse: Callable[[str], T]
    # Ends the sentence "MESH_<NAME> must be ...", which reports such a text.
    expected: str


def _boolean(text: str) -> bool:
    """Read ``text`` as a boolean, in any case and with surrounding spaces ignored.

    Raise ValueError for a word in neither ``_TRUE`` nor ``_FALSE``.
    """
    lowered = text.strip().lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise ValueError(f"no boolean: {text!r}")


def _log_level(text: str) -> str:
    """Read ``text`` as one of ``LOG_LEVELS``, in any case and with surrounding spaces ignored, and
    return it in capitals. Raise ValueError for any other text.
    """
    level = text.strip().upper()
    if level not in LOG_LEVELS:
        raise ValueError(f"no log level: {text!r}")
    return level


TEXT = Kind(str, "text")
INTEGER = Kind(int, "an integer")
NUMBER = Kind(float, "a number")
# 1, true, yes and on, or 0, false, no and off, in any case.
BOOLEAN = Kind(_boolean, "a boolean")
# One of LOG_LEVELS in any case, read in capitals.
LOG_LEVEL = Kind(_log_level, "one of " + ", ".join(LOG_LEVELS))


def env_str(name: str, default: str | None = None) -> str | None:
    """Read ``MESH_<name>``. Empty values count as unset."""
    value = os.environ.get(ENV_PREFIX + name)
    return value if value else default


def read_env(name: str, kind: Kind[T], default: D) -> T | D:
    """``MESH_<name>`` read as ``kind``, or ``default`` if the variable is unset or empty.

    A text that ``kind`` cannot read raises ``ConfigError``, which names the variable.
    """
    raw = env_str(name)
    if raw is None:
        return default
    try:
        return kind.parse(raw)
    except (ValueError, ConfigError) as exc:
        raise ConfigError(f"{ENV_PREFIX}{name} must be {kind.expected}, got {raw!r}") from exc


def env_float(name: str, default: float) -> float:
    """Read ``MESH_<name>`` as a number, or return ``default`` if it is unset or empty.

    A malformed value raises ``ConfigError``.
    """
    return read_env(name, NUMBER, default)


def env_int(name: str, default: int) -> int:
    """Read ``MESH_<name>`` as an integer, or return ``default`` if it is unset or empty.

    A malformed value raises ``ConfigError``.
    """
    return read_env(name, INTEGER, default)


def env_bool(name: str, default: bool) -> bool:
    """Read ``MESH_<name>`` as a boolean, or return ``default`` if it is unset or empty.

    It accepts 1, true, yes and on, or 0, false, no and off, in any case. Any other value raises
    ``ConfigError``.
    """
    return read_env(name, BOOLEAN, default)


@dataclass(frozen=True)
class FromEnv:
    """The argparse default of a flag that has a variable: ``MESH_<name>``, read as ``kind``.

    It stays in the parsed arguments when the flag is absent, until ``resolve_environment``
    reads the variable. ``fallback`` is the value when the variable is unset or empty.
    """

    name: str
    kind: Kind[Any] = TEXT
    fallback: object = None

    def __str__(self) -> str:
        """The fallback: what ``%(default)s`` shows in a help text."""
        return str(self.fallback)

    def read(self) -> object:
        """The value of the variable, or the fallback. ``ConfigError`` if it is malformed."""
        return read_env(self.name, self.kind, self.fallback)


def resolve(value: object) -> object:
    """``value``, or what it reads if it is a ``FromEnv``."""
    return value.read() if isinstance(value, FromEnv) else value


def resolve_environment(args: argparse.Namespace) -> argparse.Namespace:
    """A copy of ``args`` in which each ``FromEnv`` is replaced by what it reads.

    ``parse_args`` replaces the default of every flag given on the command line, so only
    the variables of absent flags are read. A malformed one raises ``ConfigError``.
    """
    return argparse.Namespace(**{key: resolve(value) for key, value in vars(args).items()})


class Switch(argparse.BooleanOptionalAction):
    """A flag that turns a setting on, and its ``--no-`` form that turns it off.

    Some Python versions append "(default: ...)" to the help of a BooleanOptionalAction,
    3.10 among them. A switch keeps its help as written, so ``--help`` reads the same on
    every version.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        """Create the action, then put back the help text as the caller wrote it."""
        super().__init__(*args, **kwargs)
        self.help = kwargs.get("help")


# The setting behind ``--quiet`` of the Robot and of ``connect``.
QUIET_HEARTBEATS = FromEnv("QUIET_HEARTBEATS", BOOLEAN, False)


def environment_help(settings: Mapping[str, str]) -> str:
    """Text for the end of a ``--help``: the settings that have no flag, by variable name.

    The parsers print this text as written, so it wraps its own lines.
    """
    if not settings:
        return ""
    width = max(map(len, settings))
    lines = ["settings without a flag (environment only):"]
    for name, text in settings.items():
        lines += textwrap.wrap(
            text,
            width=HELP_WIDTH,
            initial_indent=f"  {name:<{width}}  ",
            subsequent_indent=" " * (width + 4),
        )
    return "\n".join(lines)


def require_positive(name: str, value: float) -> float:
    """Reject zero, negative, infinite and NaN settings early, with the setting's name.

    A bool is refused too: Python counts ``True`` as the integer 1.
    """
    if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
        raise ConfigError(f"{name} must be a finite number greater than zero, got {value}")
    return value


# This list stays short and apart from the one in ``common.protocol.validate_tcp_endpoint``.
# That rule asks whether a name may be loopback and says yes for every name a hosts file maps
# to it. This rule asks whether a host is certainly local and says yes only then. Each one
# errs towards refusing: a no here demands TLS (``require_private_transport``), rejects
# ``--dev`` and keeps a member's loopback endpoint out of a session.
_LOCAL_NAMES = {"localhost"}


def is_loopback(host: str) -> bool:
    """True if ``host`` can only be reached from this machine.

    An IPv4 mapped IPv6 address (``::ffff:127.0.0.1``) is judged by the IPv4 address inside it:
    a listener on a dual stack socket reports its IPv4 clients that way, and Python 3.11 does
    not call such an address loopback.
    """
    if host.lower() in _LOCAL_NAMES:
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return address.is_loopback


def parse_cloud_url(url: str) -> tuple[str, str]:
    """Return ``(scheme, host)`` of a control plane URL. Raise ``ConfigError`` if it is unusable."""
    try:
        parts = urlsplit(url)
        host, _ = parts.hostname, parts.port  # reading the port validates it
    except ValueError as exc:
        raise ConfigError(f"invalid cloud URL {url!r}: {exc}") from exc
    scheme = parts.scheme.lower()
    if scheme not in ("ws", "wss") or not host:
        raise ConfigError(f"invalid cloud URL {url!r}: expected ws://host:port or wss://host:port")
    return scheme, host


def _cloud_url(text: str) -> str:
    """Return ``text`` unchanged if ``parse_cloud_url`` accepts it, and raise ``ConfigError``
    otherwise. As the parser of the ``CLOUD_URL`` kind, it makes a malformed ``MESH_CLOUD_URL`` fail
    with a message that names the variable.
    """
    parse_cloud_url(text)
    return text


CLOUD_URL = Kind(_cloud_url, "a ws://host:port or wss://host:port URL")

_TLS_ADVICE = "use a wss:// URL, or pass --allow-insecure on a trusted network"


def _clear_text_host(url: str, allow_insecure: bool) -> str | None:
    """The host of ``url`` if it is ``ws://`` to another machine and nobody allowed that."""
    scheme, host = parse_cloud_url(url)
    if scheme == "ws" and not is_loopback(host) and not allow_insecure:
        return host
    return None


def require_private_transport(url: str, allow_insecure: bool, what: str = "a token") -> None:
    """Refuse to send a secret in clear text to another machine.

    ``ws://`` to a loopback address stays on this machine. Anything else needs ``wss://``,
    or the operator's explicit word that the network is trusted.
    """
    host = _clear_text_host(url, allow_insecure)
    if host is not None:
        raise ConfigError(f"refusing to send {what} to {host} without TLS: {_TLS_ADVICE}")


@dataclass(frozen=True)
class ClientNetworkConfig:
    """Network settings every control plane client needs (Robot, User, Player)."""

    cloud_url: str = DEFAULT_CLOUD_URL
    bind_host: str = DEFAULT_BIND_HOST
    advertise_host: str | None = None
    tls_ca: str | None = None
    log_level: str = DEFAULT_LOG_LEVEL
    # Allows ws:// to another machine, with or without a token. For trusted networks only.
    allow_insecure: bool = False

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` at once for a ``cloud_url`` that ``parse_cloud_url`` refuses."""
        parse_cloud_url(self.cloud_url)

    def require_private_transport(self, secret: str | None) -> None:
        """Raise ``ConfigError`` for ``ws://`` to another machine, with a token or without.

        The cloud service tells each member which keys to trust, so whoever answers on such a
        URL can introduce keys of its own and drive the motors. With ``secret`` the message
        names the token, which would also cross the network in clear text.
        """
        if secret:
            require_private_transport(self.cloud_url, self.allow_insecure)
        host = _clear_text_host(self.cloud_url, self.allow_insecure)
        if host is not None:
            raise ConfigError(
                f"refusing to take session keys from {host} without TLS: {_TLS_ADVICE}"
            )

    @classmethod
    def from_env(cls) -> ClientNetworkConfig:
        """The settings from their variables, or their defaults."""
        return cls(**{name: setting.read() for name, setting in _NETWORK.items()})


# The variables behind the fields of ``ClientNetworkConfig``. The network flags default to them.
_NETWORK = {
    "cloud_url": FromEnv("CLOUD_URL", CLOUD_URL, DEFAULT_CLOUD_URL),
    "bind_host": FromEnv("BIND_HOST", TEXT, DEFAULT_BIND_HOST),
    "advertise_host": FromEnv("ADVERTISE_HOST"),
    "tls_ca": FromEnv("TLS_CA"),
    "log_level": FromEnv("LOG_LEVEL", LOG_LEVEL, DEFAULT_LOG_LEVEL),
    "allow_insecure": FromEnv("ALLOW_INSECURE", BOOLEAN, False),
}


def add_network_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the flags behind ``ClientNetworkConfig``. Each one defaults to its variable."""
    # Group the flags under the ``network`` heading of ``--help``.
    group = parser.add_argument_group("network")
    # The control plane: the WebSocket URL of the Cloud Service.
    group.add_argument(
        "--cloud-url",
        default=_NETWORK["cloud_url"],
        help=f"cloud service WebSocket URL (env {ENV_PREFIX}CLOUD_URL, default %(default)s)",
    )
    # The data plane: the interface this program's pub/sub server binds, and the host its peers dial
    # to reach it.
    group.add_argument(
        "--bind-host",
        default=_NETWORK["bind_host"],
        help="interface this entity's pub/sub server binds "
        f"(env {ENV_PREFIX}BIND_HOST, default %(default)s)",
    )
    group.add_argument(
        "--advertise-host",
        default=_NETWORK["advertise_host"],
        help="address peers dial to reach this pub/sub server, required when binding a "
        f"wildcard address (env {ENV_PREFIX}ADVERTISE_HOST, default: the bind host)",
    )
    # How the control plane connection is secured: a CA bundle that verifies a ``wss://`` server,
    # and the switch that allows clear text ``ws://`` to another machine on a trusted network.
    group.add_argument(
        "--tls-ca",
        default=_NETWORK["tls_ca"],
        help=f"CA bundle used to verify a wss:// cloud service (env {ENV_PREFIX}TLS_CA)",
    )
    group.add_argument(
        "--allow-insecure",
        action=Switch,
        default=_NETWORK["allow_insecure"],
        help="allow ws:// to another machine, with or without a token, for trusted networks "
        f"(env {ENV_PREFIX}ALLOW_INSECURE, default off)",
    )
    # On the command line the level must be one of ``LOG_LEVELS``, in capitals. Its variable accepts
    # any case.
    group.add_argument(
        "--log-level",
        default=_NETWORK["log_level"],
        choices=LOG_LEVELS,
        help=f"log verbosity (env {ENV_PREFIX}LOG_LEVEL, default %(default)s)",
    )


def network_config_from_args(args: argparse.Namespace) -> ClientNetworkConfig:
    """The network settings of ``args``. Each one whose flag was absent comes from its variable."""
    return ClientNetworkConfig(**{name: resolve(getattr(args, name)) for name in _NETWORK})
