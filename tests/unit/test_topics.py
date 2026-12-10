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
    assert topics_from(subscriber, publisher) == expected


def test_every_directed_link_carries_something() -> None:
    """The triangle needs traffic on all six directed links."""
    for subscriber in Role:
        for publisher in Role:
            if subscriber is not publisher:
                assert topics_from(subscriber, publisher)


def test_nobody_receives_its_own_messages() -> None:
    for role in Role:
        for topic in Topic:
            assert not can_receive(role, role, topic)


def test_only_the_robot_accepts_commands_and_only_from_the_user() -> None:
    accepted = {
        (subscriber, publisher)
        for subscriber in Role
        for publisher in Role
        if can_receive(subscriber, publisher, Topic.COMMAND)
    }
    assert accepted == {(R, U)}


def test_parse_topic_round_trip() -> None:
    assert parse_topic("robot/jetbot-01/status") == ("jetbot-01", Topic.STATUS)


@pytest.mark.parametrize(
    "name", ["", "robot/x", "robot/x/unknown", "other/x/sensor", "robot/x/sensor/extra"]
)
def test_parse_topic_rejects_malformed_names(name: str) -> None:
    with pytest.raises(ProtocolError):
        parse_topic(name)


@pytest.mark.parametrize(
    "name",
    ["robot/r1/sensor" + "\U000e0001" * 16_000, "robot/r1/sensor/" + "x" * 65_000],
    ids=["unknown topic", "malformed topic"],
)
def test_a_bad_topic_name_is_quoted_in_a_few_dozen_characters(name: str) -> None:
    # The publishing peer chooses the topic frame, and a frame passes the subscription filter
    # when it starts with a subscribed topic.
    with pytest.raises(ProtocolError) as info:
        parse_topic(name)
    text = str(info.value)
    assert text.isprintable()
    assert len(text) <= MAX_SHOWN_CHARS + 120


@pytest.mark.parametrize("value", ["jetbot-01", "a", "Robot_7.b", "0abc", "x" * 64])
def test_validate_id_accepts_safe_identifiers(value: str) -> None:
    assert validate_id(value, "robot id") == value


@pytest.mark.parametrize(
    "value", ["", "a/b", "a b", "../x", "robot/*/status", "-lead", "x" * 65, None, 7, "a\n"]
)
def test_validate_id_rejects_unsafe_identifiers(value: object) -> None:
    with pytest.raises(ProtocolError):
        validate_id(value, "robot id")


@pytest.mark.parametrize(
    "value",
    ["\U000e0001" * 16_000, "x" * 65_000, ["x"] * 20_000],
    ids=["longest escape", "long", "array"],
)
def test_an_invalid_id_is_quoted_in_a_few_dozen_characters(value: object) -> None:
    # A peer chooses the id, and the error goes back to it and into the log.
    with pytest.raises(ProtocolError) as info:
        validate_id(value, "robot id")
    text = str(info.value)
    assert text.isprintable()
    assert len(text) <= MAX_SHOWN_CHARS + 120
    assert text.startswith("invalid robot id ")
