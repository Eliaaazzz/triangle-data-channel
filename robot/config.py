"""Robot configuration and reconnect timing."""

from __future__ import annotations

import argparse
import math
import random
from collections.abc import Sequence
from dataclasses import dataclass, field

from common.config import (
    ENV_PREFIX,
    NUMBER,
    QUIET_HEARTBEATS,
    ClientNetworkConfig,
    FromEnv,
    Switch,
    add_network_arguments,
    env_str,
    environment_help,
    network_config_from_args,
    require_positive,
    resolve_environment,
)
from common.errors import ConfigError, ProtocolError
from common.topics import validate_id
from robot.jetbot import FULL_SPEED
from robot.sensor import DEFAULT_NOISE, DEFAULT_VALUE

DEFAULT_TICK = 0.05
DEFAULT_SPEED = 0.5
# The settings of this program that have no flag.
ENVIRONMENT_ONLY = {
    f"{ENV_PREFIX}TOKEN": "this robot's token. A secret never travels on a command line",
}
# The longest motion lease this robot accepts from a session offer, in seconds. The cloud
# service proposes the lease. The robot is the one that moves, so it has the last word.
DEFAULT_MAX_COMMAND_TTL = 10.0
# The shortest time between two sensor samples, in seconds. A shorter one makes the sampler
# spin, and one close to zero overflows its schedule arithmetic.
MIN_SENSOR_INTERVAL = 0.01


def positive(name: str, value: float) -> float:
    """``value`` if it is a finite number above zero. Raise ``ConfigError`` otherwise."""
    return require_positive(name, value)


@dataclass(frozen=True)
class BackoffPolicy:
    """Reconnect timing.

    The wait starts at ``initial`` seconds and is multiplied by ``factor`` with each attempt, up to
    ``maximum``. Each wait then varies at random by up to ``jitter`` times itself.
    """

    initial: float = 0.5
    maximum: float = 10.0
    factor: float = 2.0
    jitter: float = 0.2

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` for a value the backoff cannot use.

        Both waits must be finite and above zero, the factor finite and at least 1, and the jitter
        in [0, 1].
        """
        positive("backoff initial", self.initial)
        positive("backoff maximum", self.maximum)
        if not math.isfinite(self.factor) or self.factor < 1:
            raise ConfigError("backoff factor must be finite and at least one")
        if not 0 <= self.jitter <= 1:
            raise ConfigError("backoff jitter must be between zero and one")

    def delay(self, attempt: int, rng: random.Random) -> float:
        """The length in seconds of wait number ``attempt``, counted from 0, jitter included.

        A power too large for a float counts as ``maximum``.
        """
        try:
            base = min(self.initial * self.factor**attempt, self.maximum)
        except OverflowError:
            base = self.maximum
        return base * rng.uniform(1 - self.jitter, 1 + self.jitter)


@dataclass(frozen=True)
class RobotConfig:
    """Every setting of one Robot process, checked when it is built."""

    robot_id: str
    network: ClientNetworkConfig = field(default_factory=ClientNetworkConfig)
    token: str | None = field(default=None, repr=False)
    sensor_interval: float = 1.0
    sensor_value: float = DEFAULT_VALUE
    sensor_noise: float = DEFAULT_NOISE
    default_speed: float = DEFAULT_SPEED
    watchdog_tick: float = DEFAULT_TICK
    register_timeout: float = 5.0
    # How long to keep retrying while the cloud service still holds an older registration
    # of this id. It must exceed the heartbeat timeout of the cloud service.
    duplicate_grace: float = 5.0
    max_command_ttl: float = DEFAULT_MAX_COMMAND_TTL
    backoff: BackoffPolicy = field(default_factory=BackoffPolicy)
    # Log plain status heartbeats at DEBUG. Everything else received is always logged at INFO.
    quiet_heartbeats: bool = False

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` for any setting the robot cannot run with."""
        # The robot id goes into every topic name, so it must pass the id rule.
        try:
            validate_id(self.robot_id, "robot id")
        except ProtocolError as exc:
            raise ConfigError(str(exc)) from exc
        # Timings must be finite numbers above zero.
        for name in (
            "sensor_interval",
            "watchdog_tick",
            "register_timeout",
            "duplicate_grace",
            "max_command_ttl",
        ):
            positive(name, getattr(self, name))
        # A shorter sensor interval would make the sampler spin.
        if self.sensor_interval < MIN_SENSOR_INTERVAL:
            raise ConfigError(
                f"sensor_interval must be at least {MIN_SENSOR_INTERVAL:g} s, "
                f"got {self.sensor_interval}"
            )
        # Refuse plain ws:// to another machine unless ``allow_insecure`` is set. Whoever answers
        # there could introduce keys and drive the motors.
        self.network.require_private_transport(self.token)
        # The default speed and the simulated sensor need usable numbers.
        if not 0 < self.default_speed <= FULL_SPEED:
            raise ConfigError("default_speed must be in (0, 1]")
        if not math.isfinite(self.sensor_noise) or self.sensor_noise < 0:
            raise ConfigError("sensor_noise must be finite and nonnegative")
        if not math.isfinite(self.sensor_value):
            raise ConfigError("sensor_value must be finite")

    @classmethod
    def from_args(cls, argv: Sequence[str] | None = None) -> RobotConfig:
        """Build the settings from ``argv`` and the ``MESH_*`` variables.

        A flag wins over its variable, which wins over the default. The token comes from
        ``MESH_TOKEN`` only. Raise ``ConfigError`` for a missing robot id or a bad value.
        """
        args = resolve_environment(build_parser().parse_args(argv))
        if not args.robot_id:
            raise ConfigError(
                f"a robot id is required: pass --robot-id or set {ENV_PREFIX}ROBOT_ID"
            )
        return cls(
            robot_id=args.robot_id,
            network=network_config_from_args(args),
            token=env_str("TOKEN"),
            quiet_heartbeats=args.quiet,
            **{name: getattr(args, name) for name in _SETTING_HELP},
        )


# The numeric settings that have a flag, with the text ``--help`` shows for each.
_SETTING_HELP = {
    "sensor_interval": f"seconds between sensor samples, at least {MIN_SENSOR_INTERVAL:g}",
    "sensor_value": "the reading the simulated sensor reports",
    "sensor_noise": "largest random offset added to each reading",
    "default_speed": "motor speed for commands that carry none, in (0, 1]",
    "duplicate_grace": "seconds to keep retrying while the cloud service still holds "
    "an older registration of this id; keep it above the cloud's heartbeat timeout",
    "max_command_ttl": "longest motion lease, in seconds, this robot accepts from a session offer",
}


def build_parser() -> argparse.ArgumentParser:
    """Command line interface of ``python -m robot``."""
    # The help ends with the settings that only a variable sets, such as the token.
    parser = argparse.ArgumentParser(
        prog="python -m robot",
        description="Run a Robot in the teleoperation mesh.",
        epilog=environment_help(ENVIRONMENT_ONLY),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    # Each default is a ``FromEnv``: the variable is read only when the flag is absent.
    parser.add_argument(
        "--robot-id",
        default=FromEnv("ROBOT_ID"),
        help=f"unique id of this robot (env {ENV_PREFIX}ROBOT_ID)",
    )
    # ``--quiet`` also has a ``--no-quiet`` form, which wins over ``MESH_QUIET_HEARTBEATS``.
    parser.add_argument(
        "--quiet",
        action=Switch,
        default=QUIET_HEARTBEATS,
        help="do not print the periodic status heartbeats of the peers "
        f"(env {ENV_PREFIX}QUIET_HEARTBEATS, default off)",
    )
    # A float flag for each setting in ``_SETTING_HELP``. It defaults to its variable, then to the
    # field default of ``RobotConfig``.
    for name, text in _SETTING_HELP.items():
        default = getattr(RobotConfig, name)
        parser.add_argument(
            "--" + name.replace("_", "-"),
            type=float,
            default=FromEnv(name.upper(), NUMBER, default),
            help=f"{text} (env {ENV_PREFIX}{name.upper()}, default {default})",
        )
    # Then the network flags, which the User's program has too.
    add_network_arguments(parser)
    return parser
