"""Configuration for the User client and CLI.

Precedence: command line flag, then ``MESH_*`` environment variable, then default.
Authentication tokens come from ``MESH_TOKEN`` only.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field

from common.config import (
    ENV_PREFIX,
    LOG_LEVELS,
    QUIET_HEARTBEATS,
    TEXT,
    ClientNetworkConfig,
    FromEnv,
    Switch,
    add_network_arguments,
    env_bool,
    env_float,
    env_str,
    network_config_from_args,
    require_positive,
    resolve_environment,
)
from common.errors import ConfigError, ProtocolError
from common.topics import validate_id

DEFAULT_USER_ID = "operator"
DEFAULT_REQUEST_TIMEOUT = 5.0
# Must exceed the cloud service setup timeouts, which sum to 20 s.
DEFAULT_CONNECT_TIMEOUT = 30.0
DEFAULT_ARM_WAIT_TIMEOUT = 2.0
DEFAULT_STOP_RETRY_INTERVAL = 0.2
DEFAULT_STOP_CONFIRM_TIMEOUT = 3.0
DEFAULT_QUIET_HEARTBEATS = False


_TIMINGS = {
    "request_timeout": DEFAULT_REQUEST_TIMEOUT,
    "connect_timeout": DEFAULT_CONNECT_TIMEOUT,
    "arm_wait_timeout": DEFAULT_ARM_WAIT_TIMEOUT,
    "stop_retry_interval": DEFAULT_STOP_RETRY_INTERVAL,
    "stop_confirm_timeout": DEFAULT_STOP_CONFIRM_TIMEOUT,
}
_TIMING_HELP = {
    "request_timeout": "seconds to wait for an answer from the cloud service",
    "connect_timeout": "seconds to wait for a session to become active",
    "arm_wait_timeout": "seconds a drive command waits for the robot to report armed",
    "stop_retry_interval": "seconds between repeats of a stop the robot has not confirmed",
    "stop_confirm_timeout": "seconds to wait for the robot to confirm a stop",
}
# The settings of this program that have no flag.
ENVIRONMENT_ONLY = {
    f"{ENV_PREFIX}TOKEN": "this operator's token. A secret never travels on a command line",
    f"{ENV_PREFIX}QUIET_HEARTBEATS": "1 hides the periodic status heartbeats, like --quiet",
    **{
        f"{ENV_PREFIX}{name.upper()}": f"{text} (default {_TIMINGS[name]:g})"
        for name, text in _TIMING_HELP.items()
    },
}


def _validate_positive_finite(name: str, value: float) -> float:
    """Return ``value`` as a float if it is a finite number above zero.

    Raise ``ConfigError`` for anything else, a bool included.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number, got {value!r}")
    return require_positive(name, float(value))


def _timings_from_env() -> dict[str, float]:
    """The timing settings, each from ``MESH_<NAME>`` or its default."""
    return {name: env_float(name.upper(), default) for name, default in _TIMINGS.items()}


@dataclass(frozen=True)
class UserConfig:
    """Validated settings for ``UserClient`` and the operator CLI."""

    user_id: str = DEFAULT_USER_ID
    network: ClientNetworkConfig = field(default_factory=ClientNetworkConfig)
    token: str | None = field(default=None, repr=False)
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT
    arm_wait_timeout: float = DEFAULT_ARM_WAIT_TIMEOUT
    stop_retry_interval: float = DEFAULT_STOP_RETRY_INTERVAL
    stop_confirm_timeout: float = DEFAULT_STOP_CONFIRM_TIMEOUT
    quiet_heartbeats: bool = DEFAULT_QUIET_HEARTBEATS

    def __post_init__(self) -> None:
        """Check the user id, the timings and the cloud URL.

        Raise ``ConfigError`` for an invalid user id, a timing that is no positive finite number, or
        ``ws://`` to another machine without ``allow_insecure``.
        """
        try:
            validate_id(self.user_id, "user id")
        except ProtocolError as exc:
            raise ConfigError(str(exc)) from exc
        for name in _TIMINGS:
            _validate_positive_finite(name, getattr(self, name))
        self.network.require_private_transport(self.token)

    @classmethod
    def from_env(cls) -> UserConfig:
        """Build configuration from ``MESH_*`` environment variables and defaults."""
        return cls(
            user_id=env_str("USER_ID", DEFAULT_USER_ID) or DEFAULT_USER_ID,
            network=ClientNetworkConfig.from_env(),
            token=env_str("TOKEN"),
            quiet_heartbeats=env_bool("QUIET_HEARTBEATS", DEFAULT_QUIET_HEARTBEATS),
            **_timings_from_env(),
        )

    @classmethod
    def from_args(cls, args: argparse.Namespace) -> UserConfig:
        """Build configuration from parsed CLI arguments and environment variables.

        A setting whose flag is absent comes from its variable, or else from its default.
        """
        # ``list`` has no --quiet, so there the variable alone decides.
        settings = resolve_environment(
            argparse.Namespace(**{"quiet": QUIET_HEARTBEATS, **vars(args)})
        )
        return cls(
            user_id=settings.user_id,
            network=network_config_from_args(settings),
            token=env_str("TOKEN"),
            quiet_heartbeats=settings.quiet,
            **_timings_from_env(),
        )


def add_user_arguments(parser: argparse.ArgumentParser, *, suppress_defaults: bool = False) -> None:
    """Add user identity and network flags to ``parser``.

    ``suppress_defaults`` keeps subparsers from overwriting values parsed on the root parser.
    """
    user_default: object = (
        argparse.SUPPRESS if suppress_defaults else FromEnv("USER_ID", TEXT, DEFAULT_USER_ID)
    )
    group = parser.add_argument_group("user")
    group.add_argument(
        "--user-id",
        default=user_default,
        help=f"operator identifier (env {ENV_PREFIX}USER_ID, default {DEFAULT_USER_ID})",
    )
    if suppress_defaults:
        _add_suppressed_network_arguments(parser)
    else:
        add_network_arguments(parser)


def _add_suppressed_network_arguments(parser: argparse.ArgumentParser) -> None:
    """The network flags again, so they also work after the subcommand name."""
    # Every flag here defaults to ``argparse.SUPPRESS``. When it is absent after the subcommand, the
    # value parsed before the subcommand stays.
    group = parser.add_argument_group("network", "Same flags as before the subcommand.")
    for flag in ("--cloud-url", "--bind-host", "--advertise-host", "--tls-ca"):
        group.add_argument(flag, default=argparse.SUPPRESS, help="see the top level help")
    # The switch also adds its ``--no-allow-insecure`` form.
    group.add_argument(
        "--allow-insecure",
        action=Switch,
        default=argparse.SUPPRESS,
        help="see the top level help",
    )
    # The log level keeps its choices, so a wrong level after the subcommand is refused too.
    group.add_argument(
        "--log-level",
        default=argparse.SUPPRESS,
        choices=LOG_LEVELS,
        help="see the top level help",
    )
