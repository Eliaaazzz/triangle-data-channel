"""The topic matrix must match the table in the brief."""

from __future__ import annotations

import pytest

from common.errors import ProtocolError
from common.protocol import MAX_SHOWN_CHARS
from common.topics import (
    Role,
    Topic,
    can_publish,
    can_receive,
    parse_topic,
    topic_name,
    topics_from,
    validate_id,
)

R, U, P = Role.ROBOT, Role.USER, Role.PLAYER


def test_topic_names_follow_the_brief() -> None:
    """A topic name has the form ``robot/<id>/<suffix>`` for each of the four topics."""
    assert topic_name("jetbot-01", Topic.SENSOR) == "robot/jetbot-01/sensor"
    assert topic_name("jetbot-01", Topic.COMMAND) == "robot/jetbot-01/command"
    assert topic_name("jetbot-01", Topic.PROCESSED) == "robot/jetbot-01/processed"
    assert topic_name("jetbot-01", Topic.STATUS) == "robot/jetbot-01/status"


@pytest.mark.parametrize(
    ("topic", "publishers"),
    [
        (Topic.SENSOR, {R}),
        (Topic.COMMAND, {U}),
        (Topic.PROCESSED, {P}),
        (Topic.STATUS, {R, U, P}),
    ],
)
def test_publishers(topic: Topic, publishers: set[Role]) -> None:
    """Each topic has the right publishers: the robot for sensor, the user for command, the Player
    for processed, and everyone for status.
    """
    assert {role for role in Role if can_publish(role, topic)} == publishers


@pytest.mark.parametrize(
    ("subscriber", "publisher", "expected"),
    [
        (P, R, {Topic.SENSOR, Topic.STATUS}),
        (U, R, {Topic.SENSOR, Topic.STATUS}),
        (R, U, {Topic.COMMAND, Topic.STATUS}),
        (P, U, {Topic.STATUS}),
        (U, P, {Topic.PROCESSED, Topic.STATUS}),
        (R, P, {Topic.STATUS}),
    ],
)
def test_each_directed_link_carries_the_right_topics(
    subscriber: Role, publisher: Role, expected: set[Topic]
) -> None:
    """Each directed link between two roles carries exactly the topics that the table allows."""
    assert topics_from(subscriber, publisher) == expected


def test_every_directed_link_carries_something() -> None:
    """The triangle needs traffic on all six directed links."""
    for subscriber in Role:
        for publisher in Role:
            if subscriber is not publisher:
                assert topics_from(subscriber, publisher)


def test_nobody_receives_its_own_messages() -> None:
    """No role accepts a message that it published itself."""
    for role in Role:
        for topic in Topic:
            assert not can_receive(role, role, topic)


def test_only_the_robot_accepts_commands_and_only_from_the_user() -> None:
    """Only the robot accepts commands, and it accepts them from the user alone."""
    accepted = {
        (subscriber, publisher)
        for subscriber in Role
        for publisher in Role
        if can_receive(subscriber, publisher, Topic.COMMAND)
    }
    assert accepted == {(R, U)}


def test_parse_topic_round_trip() -> None:
    """``parse_topic`` turns a full topic name back into the robot id and the topic."""
    assert parse_topic("robot/jetbot-01/status") == ("jetbot-01", Topic.STATUS)


@pytest.mark.parametrize(
    "name", ["", "robot/x", "robot/x/unknown", "other/x/sensor", "robot/x/sensor/extra"]
)
def test_parse_topic_rejects_malformed_names(name: str) -> None:
    """A name with the wrong shape, an unknown suffix or another prefix raises ``ProtocolError``."""
    with pytest.raises(ProtocolError):
        parse_topic(name)


@pytest.mark.parametrize(
    "name",
    ["robot/r1/sensor" + "\U000e0001" * 16_000, "robot/r1/sensor/" + "x" * 65_000],
    ids=["unknown topic", "malformed topic"],
)
def test_a_bad_topic_name_is_quoted_in_a_few_dozen_characters(name: str) -> None:
    """An error about a bad topic name quotes only the start of the name, and the message stays
    printable. A peer picks the name, so it could be huge.
    """
    # The publishing peer chooses the topic frame, and a frame passes the subscription filter
    # when it starts with a subscribed topic.
    with pytest.raises(ProtocolError) as info:
        parse_topic(name)
    text = str(info.value)
    assert text.isprintable()
    assert len(text) <= MAX_SHOWN_CHARS + 120


@pytest.mark.parametrize("value", ["jetbot-01", "a", "Robot_7.b", "0abc", "x" * 64])
def test_validate_id_accepts_safe_identifiers(value: str) -> None:
    """A safe identifier is returned unchanged.

    It has 1 to 64 letters, digits, underscores, dots or dashes, and starts with a letter or digit.
    """
    assert validate_id(value, "robot id") == value


@pytest.mark.parametrize(
    "value", ["", "a/b", "a b", "../x", "robot/*/status", "-lead", "x" * 65, None, 7, "a\n"]
)
def test_validate_id_rejects_unsafe_identifiers(value: object) -> None:
    """An identifier that is empty, holds a separator, a wildcard, a space or a line break, starts
    with a dash or a dot, or has more than 64 characters raises ``ProtocolError``, and so does a
    value that is no string.
    """
    with pytest.raises(ProtocolError):
        validate_id(value, "robot id")


@pytest.mark.parametrize(
    "value",
    ["\U000e0001" * 16_000, "x" * 65_000, ["x"] * 20_000],
    ids=["longest escape", "long", "array"],
)
def test_an_invalid_id_is_quoted_in_a_few_dozen_characters(value: object) -> None:
    """An error about an invalid identifier quotes only its first characters, and the message stays
    printable.
    """
    # A peer chooses the id, and the error goes back to it and into the log.
    with pytest.raises(ProtocolError) as info:
        validate_id(value, "robot id")
    text = str(info.value)
    assert text.isprintable()
    assert len(text) <= MAX_SHOWN_CHARS + 120
    assert text.startswith("invalid robot id ")
