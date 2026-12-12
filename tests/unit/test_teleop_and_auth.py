"""Command payload contract, robot status parsing, token derivation, env config."""

from __future__ import annotations

import argparse

import pytest

from common import config
from common.auth import (
    MIN_SECRET_CHARS,
    derive_token,
    new_one_time_token,
    new_secret,
    tokens_match,
    verify_token,
)
from common.errors import ConfigError
from common.protocol import MAX_SHOWN_CHARS
from common.teleop import (
    REJECT_INVALID_COMMAND,
    REJECT_INVALID_SPEED,
    REJECT_STALE_EPOCH,
    Command,
    CommandError,
    RobotStatus,
    parse_command,
    robot_status_fields,
)
from common.topics import Role


def test_stop_serializes_exactly_as_in_the_brief() -> None:
    """A stop command is written as the single field ``command`` with the value ``stop``."""
    assert Command("stop").to_payload() == {"command": "stop"}


def test_motion_command_carries_speed_and_epoch_when_set() -> None:
    """A motion command carries its speed and its epoch in the payload when they are set."""
    assert Command("forward", speed=0.5, epoch=3).to_payload() == {
        "command": "forward",
        "speed": 0.5,
        "epoch": 3,
    }


@pytest.mark.parametrize("name", ["forward", "backward", "left", "right", "stop"])
def test_bare_commands_from_the_brief_are_valid(name: str) -> None:
    """Each command name is valid with no other field, and every name except ``stop`` counts as
    motion.
    """
    command = parse_command({"command": name})
    assert command == Command(name)
    assert command.is_motion is (name != "stop")


def test_parse_round_trip() -> None:
    """A command parsed from its own payload equals the original command."""
    command = Command("left", speed=1.0, epoch=7)
    assert parse_command(command.to_payload()) == command


def test_a_renewal_says_so_on_the_wire_and_a_first_command_does_not() -> None:
    """A renewal marks itself in the payload, and a first command carries no such mark."""
    renewal = Command("forward", epoch=3, renewal=True)
    assert renewal.to_payload() == {"command": "forward", "epoch": 3, "renewal": True}
    assert parse_command(renewal.to_payload()) == renewal
    assert "renewal" not in Command("forward", epoch=3).to_payload()
    assert parse_command({"command": "forward", "renewal": False}) == Command("forward")
    # No field of a stop is read, so none can turn it into a rejected command.
    assert parse_command({"command": "stop", "renewal": "yes"}) == Command("stop")


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ({}, REJECT_INVALID_COMMAND),
        ({"command": "fly"}, REJECT_INVALID_COMMAND),
        ({"command": 3}, REJECT_INVALID_COMMAND),
        ({"command": "forward", "speed": 0}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": -0.1}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": 1.01}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": "fast"}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": True}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": 10**400}, REJECT_INVALID_SPEED),
        ({"command": "forward", "speed": float("nan")}, REJECT_INVALID_SPEED),
        ({"command": "forward", "epoch": -1}, REJECT_STALE_EPOCH),
        ({"command": "forward", "epoch": "1"}, REJECT_STALE_EPOCH),
        ({"command": "forward", "epoch": True}, REJECT_STALE_EPOCH),
        ({"command": "forward", "renewal": 1}, REJECT_INVALID_COMMAND),
        ({"command": "forward", "renewal": "true"}, REJECT_INVALID_COMMAND),
    ],
)
def test_invalid_commands_are_rejected_with_a_reason(payload: dict, reason: str) -> None:
    """A command with a malformed field is rejected with the reason that fits that field."""
    with pytest.raises(CommandError) as info:
        parse_command(payload)
    assert info.value.reason == reason


@pytest.mark.parametrize(
    "payload",
    [
        {"command": "\U000e0001" * 16_000},
        {"command": "forward", "speed": "s" * 65_000},
        {"command": "forward", "epoch": ["e"] * 20_000},
    ],
    ids=["command", "speed", "epoch"],
)
def test_a_rejection_quotes_only_the_start_of_what_the_peer_sent(payload: dict) -> None:
    """A rejection quotes only the start of what the peer sent, so its detail stays small enough to
    publish.
    """
    # The Robot publishes the detail in its status. A frame over 64 KiB is never sent, so a
    # detail that quoted the whole value would lose the rejection.
    with pytest.raises(CommandError) as info:
        parse_command(payload)
    assert info.value.detail.isprintable()
    assert len(info.value.detail) <= MAX_SHOWN_CHARS + 120


def test_robot_status_round_trip() -> None:
    """Status fields that the Robot writes read back as the same ``RobotStatus``."""
    fields = robot_status_fields(
        moving=True, armed=True, epoch=2, command="forward", left=0.5, right=0.5
    )
    status = RobotStatus.from_payload({"entity": "robot", **fields, "hears": ["user"]})
    assert status == RobotStatus(
        state="moving", armed=True, epoch=2, command="forward", left=0.5, right=0.5
    )
    assert status is not None
    assert status.moving


def test_robot_status_reads_event_fields() -> None:
    """``RobotStatus`` reads the event fields of a status message: the event, its reason and the
    number of the command.
    """
    # A status payload that carries the fields of a safety stop.
    status = RobotStatus.from_payload(
        {
            "entity": "robot",
            "state": "idle",
            "armed": True,
            "epoch": 4,
            "event": "safety_stop",
            "reason": "lease_expired",
            "command_seq": 9,
        }
    )
    # The event fields are read, and the state idle means the robot is not moving.
    assert status is not None
    assert (status.event, status.reason, status.command_seq) == ("safety_stop", "lease_expired", 9)
    assert not status.moving


@pytest.mark.parametrize(
    "payload",
    [
        {"entity": "player", "state": "online"},
        {"entity": "robot"},
        {"entity": "robot", "state": "idle", "armed": "yes", "epoch": 1},
        {"entity": "robot", "state": "idle", "armed": True, "epoch": True},
    ],
)
def test_robot_status_ignores_other_payloads(payload: dict) -> None:
    """A payload that is not a complete robot status reads as ``None``."""
    assert RobotStatus.from_payload(payload) is None


@pytest.mark.parametrize(
    "unusable",
    [10**400, -(10**400), "0.5", None, True, [0.5], {"v": 1}],
    ids=["huge", "huge-negative", "string", "null", "boolean", "array", "object"],
)
def test_a_motor_value_that_is_no_usable_number_reads_as_zero(unusable: object) -> None:
    """A motor value that is not a usable number reads as zero.

    Examples are a huge integer, text, null, a boolean, an array and an object.
    """
    # An integer with 400 digits does not fit a float: float() raises OverflowError for it.
    payload = {
        "entity": "robot",
        "state": "idle",
        "armed": True,
        "epoch": 1,
        "motors": {"left": unusable, "right": 0.25},
    }
    status = RobotStatus.from_payload(payload)
    assert status is not None
    assert (status.left, status.right) == (0.0, 0.25)


def test_a_large_integer_that_fits_a_float_is_kept() -> None:
    """A large integer that fits a float keeps its value."""
    payload = {"entity": "robot", "state": "idle", "armed": True, "epoch": 1}
    status = RobotStatus.from_payload({**payload, "motors": {"left": 3, "right": 10**300}})
    assert status is not None
    assert (status.left, status.right) == (3.0, 1e300)


def test_tokens_are_per_identity() -> None:
    """A token is valid only for the secret, role and identity it was made for, and a missing, empty
    or non ASCII token is refused.
    """
    secret = "s3cret"
    robot_token = derive_token(secret, Role.ROBOT, "jetbot-01")
    assert verify_token(secret, Role.ROBOT, "jetbot-01", robot_token)
    assert not verify_token(secret, Role.ROBOT, "jetbot-02", robot_token)
    assert not verify_token(secret, Role.USER, "jetbot-01", robot_token)
    assert not verify_token("other", Role.ROBOT, "jetbot-01", robot_token)
    assert not verify_token(secret, Role.ROBOT, "jetbot-01", None)
    assert not verify_token(secret, Role.ROBOT, "jetbot-01", "")
    assert not verify_token(secret, Role.ROBOT, "jetbot-01", "café")


def test_one_time_tokens_are_unique_and_compared_safely() -> None:
    """One time tokens are long and differ from each other.

    ``tokens_match`` compares them in constant time and refuses a missing value.
    """
    first, second = new_one_time_token(), new_one_time_token()
    assert first != second
    assert len(first) >= 32
    assert tokens_match(first, first)
    assert not tokens_match(first, second)
    assert not tokens_match(None, first)
    assert not tokens_match(first, None)


def test_env_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """The environment helpers read ``MESH_`` variables as float, integer, boolean and text, and
    fall back to the default when a variable is missing or empty.
    """
    monkeypatch.setenv("MESH_SOME_FLOAT", "2.5")
    monkeypatch.setenv("MESH_SOME_INT", "7")
    monkeypatch.setenv("MESH_SOME_BOOL", "Yes")
    monkeypatch.setenv("MESH_EMPTY", "")
    assert config.env_float("SOME_FLOAT", 1.0) == 2.5
    assert config.env_int("SOME_INT", 1) == 7
    assert config.env_bool("SOME_BOOL", False) is True
    assert config.env_str("EMPTY", "fallback") == "fallback"
    assert config.env_float("MISSING", 1.5) == 1.5
    assert config.env_bool("MISSING", True) is True


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1", True),
        ("true", True),
        ("YES", True),
        (" On ", True),
        ("0", False),
        ("false", False),
        ("NO", False),
        (" Off ", False),
    ],
)
def test_a_boolean_variable_reads_each_spelling_of_on_and_off(
    monkeypatch: pytest.MonkeyPatch, text: str, expected: bool
) -> None:
    """A boolean variable accepts each spelling of on and off, in any case and with spaces around
    it.
    """
    monkeypatch.setenv("MESH_SOME_BOOL", text)
    # The default is the opposite value, so only the variable can give the expected one.
    assert config.env_bool("SOME_BOOL", not expected) is expected


@pytest.mark.parametrize(
    ("name", "value", "reader"),
    [
        ("BAD_FLOAT", "abc", lambda: config.env_float("BAD_FLOAT", 1.0)),
        ("BAD_INT", "1.5", lambda: config.env_int("BAD_INT", 1)),
        ("BAD_BOOL", "maybe", lambda: config.env_bool("BAD_BOOL", False)),
    ],
)
def test_env_helpers_reject_malformed_values(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str, reader
) -> None:
    """A malformed value makes the helper raise a ``ConfigError`` that names the variable."""
    monkeypatch.setenv(f"MESH_{name}", value)
    with pytest.raises(ConfigError, match=name):
        reader()


def test_require_positive() -> None:
    """``require_positive`` returns a positive number and refuses zero."""
    assert config.require_positive("interval", 0.5) == 0.5
    with pytest.raises(ConfigError):
        config.require_positive("interval", 0)


def test_true_is_refused_where_a_positive_number_belongs() -> None:
    """``True`` is refused where a positive number belongs."""
    # Python counts True as the integer 1, so a flag in a number's place looked valid.
    with pytest.raises(ConfigError, match="interval"):
        config.require_positive("interval", True)


def test_network_arguments_default_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """The network arguments take their defaults from the ``MESH_`` variables when their flags are
    absent.
    """
    monkeypatch.setenv("MESH_CLOUD_URL", "ws://cloud.example:9000")
    monkeypatch.setenv("MESH_BIND_HOST", "0.0.0.0")
    monkeypatch.setenv("MESH_ADVERTISE_HOST", "10.0.0.5")
    parser = argparse.ArgumentParser()
    config.add_network_arguments(parser)
    parsed = config.network_config_from_args(parser.parse_args(["--log-level", "DEBUG"]))
    assert parsed == config.ClientNetworkConfig(
        cloud_url="ws://cloud.example:9000",
        bind_host="0.0.0.0",
        advertise_host="10.0.0.5",
        tls_ca=None,
        log_level="DEBUG",
    )


def test_a_log_level_variable_may_be_in_any_case_and_a_wrong_one_is_named(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The log level variable may be written in any case, and a
    wrong value is named in the error.
    """
    parser = argparse.ArgumentParser()
    config.add_network_arguments(parser)
    monkeypatch.setenv("MESH_LOG_LEVEL", "debug")
    assert config.network_config_from_args(parser.parse_args([])).log_level == "DEBUG"
    monkeypatch.setenv("MESH_LOG_LEVEL", "LOUD")
    expected = "MESH_LOG_LEVEL must be one of DEBUG, INFO, WARNING, ERROR, got 'LOUD'"
    with pytest.raises(ConfigError, match=expected):
        config.network_config_from_args(parser.parse_args([]))


def test_a_flag_default_reads_its_variable_only_when_the_flag_is_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The default of a flag reads its variable only when the flag is absent."""
    parser = argparse.ArgumentParser()
    # A ``--count`` flag whose default comes from ``MESH_COUNT``, with 7 as the fallback.
    count = config.FromEnv("COUNT", config.INTEGER, 7)
    parser.add_argument("--count", type=int, default=count, help="default %(default)s")
    # A malformed variable is ignored when the flag is given, and the help shows the fallback.
    monkeypatch.setenv("MESH_COUNT", "many")
    assert config.resolve_environment(parser.parse_args(["--count", "3"])).count == 3
    assert "default 7" in parser.format_help()
    # Without the flag the malformed variable is an error.
    with pytest.raises(ConfigError, match="MESH_COUNT must be an integer, got 'many'"):
        config.resolve_environment(parser.parse_args([]))
    # A well formed variable gives its value, and an empty one counts as unset.
    monkeypatch.setenv("MESH_COUNT", "5")
    assert config.resolve_environment(parser.parse_args([])).count == 5
    monkeypatch.setenv("MESH_COUNT", "")  # an empty value counts as unset
    assert config.resolve_environment(parser.parse_args([])).count == 7


def test_a_switch_has_a_no_form_and_the_same_help_on_every_python_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A switch has a ``--no-`` form and shows the same help on every Python version."""
    parser = argparse.ArgumentParser()
    # A ``--dev`` switch whose default comes from ``MESH_DEV``.
    parser.add_argument(
        "--dev",
        action=config.Switch,
        default=config.FromEnv("DEV", config.BOOLEAN, False),
        help="run open, default off",
    )
    # The variable sets the default, and the flag and its ``--no-`` form override it.
    monkeypatch.setenv("MESH_DEV", "1")
    assert config.resolve_environment(parser.parse_args([])).dev is True
    assert config.resolve_environment(parser.parse_args(["--no-dev"])).dev is False
    assert config.resolve_environment(parser.parse_args(["--dev"])).dev is True
    # Python 3.10 appends "(default: ...)" to the help of a BooleanOptionalAction.
    assert parser.format_help().rstrip().endswith("--dev, --no-dev  run open, default off")


@pytest.mark.parametrize(
    "extras",
    [{"speed": "fast"}, {"speed": -1}, {"epoch": -5}, {"epoch": "old"}, {"speed": 10**400}],
)
def test_a_stop_is_never_refused_for_what_else_the_message_says(extras: dict) -> None:
    """A stop is accepted whatever else the message says."""
    assert parse_command({"command": "stop", **extras}) == Command("stop")


def test_a_failed_stop_travels_in_the_status_as_a_fault() -> None:
    """A failed stop travels in the status as a fault, and a healthy status carries no fault."""
    # A status written after a stop failed: the robot still moves and reports the fault.
    fields = robot_status_fields(
        moving=True, armed=True, epoch=3, command="stop", left=0.0, right=0.0, fault="stop_failed"
    )
    assert fields["fault"] == "stop_failed"
    # The fault reads back from the payload.
    status = RobotStatus.from_payload({"entity": "robot", **fields})
    assert status is not None
    assert (status.moving, status.fault) == (True, "stop_failed")
    # A healthy status carries no fault field and reads back with no fault.
    healthy = robot_status_fields(
        moving=False, armed=True, epoch=3, command="stop", left=0.0, right=0.0
    )
    assert "fault" not in healthy
    parsed = RobotStatus.from_payload({"entity": "robot", **healthy})
    assert parsed is not None
    assert parsed.fault is None


def test_a_generated_secret_is_long_enough_and_never_repeats() -> None:
    """A generated secret has at least ``MIN_SECRET_CHARS`` characters, and two calls give different
    secrets.
    """
    first, second = new_secret(), new_secret()
    assert first != second
    assert len(first) >= MIN_SECRET_CHARS
