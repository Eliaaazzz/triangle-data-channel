"""Robot configuration and reconnect timing."""

from __future__ import annotations

import argparse
import math
import random
from collections.abc import Sequence
from dataclasses import dataclass, field

from common.config import (
    ENV_PREFIX,
    ClientNetworkConfig,
    add_network_arguments,
    env_bool,
    env_float,
    env_str,
    environment_help,
    network_config_from_args,
    require_positive,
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
    initial: float = 0.5
    maximum: float = 10.0
    factor: float = 2.0
    jitter: float = 0.2

    def __post_init__(self) -> None:
        positive("backoff initial", self.initial)
        positive("backoff maximum", self.maximum)
        if not math.isfinite(self.factor) or self.factor < 1:
            raise ConfigError("backoff factor must be finite and at least one")
        if not 0 <= self.jitter <= 1:
            raise ConfigError("backoff jitter must be between zero and one")

    def delay(self, attempt: int, rng: random.Random) -> float:
        try:
            base = min(self.initial * self.factor**attempt, self.maximum)
        except OverflowError:
            base = self.maximum
        return base * rng.uniform(1 - self.jitter, 1 + self.jitter)


@dataclass(frozen=True)
class RobotConfig:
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
        try:
            validate_id(self.robot_id, "robot id")
        except ProtocolError as exc:
            raise ConfigError(str(exc)) from exc
        for name in (
            "sensor_interval",
            "watchdog_tick",
            "register_timeout",
            "duplicate_grace",
            "max_command_ttl",
        ):
            positive(name, getattr(self, name))
        if self.sensor_interval < MIN_SENSOR_INTERVAL:
            raise ConfigError(
                f"sensor_interval must be at least {MIN_SENSOR_INTERVAL:g} s, "
                f"got {self.sensor_interval}"
            )
        self.network.require_private_transport(self.token)
        if not 0 < self.default_speed <= FULL_SPEED:
            raise ConfigError("default_speed must be in (0, 1]")
        if not math.isfinite(self.sensor_noise) or self.sensor_noise < 0:
            raise ConfigError("sensor_noise must be finite and nonnegative")
        if not math.isfinite(self.sensor_value):
            raise ConfigError("sensor_value must be finite")

    @classmethod
    def from_args(cls, argv: Sequence[str] | None = None) -> RobotConfig:
        args = build_parser().parse_args(argv)
        if not args.robot_id:
            raise ConfigError(
                f"a robot id is required: pass --robot-id or set {ENV_PREFIX}ROBOT_ID"
            )
        values = {}
        for name in _SETTING_HELP:
            value = getattr(args, name)
            values[name] = env_float(name.upper(), getattr(cls, name)) if value is None else value
        return cls(
            robot_id=args.robot_id,
            network=network_config_from_args(args),
            token=env_str("TOKEN"),
            quiet_heartbeats=args.quiet,
            **values,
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
    parser = argparse.ArgumentParser(
        prog="python -m robot",
        description="Run a Robot in the teleoperation mesh.",
        epilog=environment_help(ENVIRONMENT_ONLY),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--robot-id",
        default=env_str("ROBOT_ID"),
        help=f"unique id of this robot (env {ENV_PREFIX}ROBOT_ID)",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        default=env_bool("QUIET_HEARTBEATS", False),
        help="do not print the periodic status heartbeats of the peers "
        f"(env {ENV_PREFIX}QUIET_HEARTBEATS)",
    )
    for name, text in _SETTING_HELP.items():
        default = getattr(RobotConfig, name)
        parser.add_argument(
            "--" + name.replace("_", "-"),
            type=float,
            help=f"{text} (env {ENV_PREFIX}{name.upper()}, default {default})",
        )
    add_network_arguments(parser)
    return parser
