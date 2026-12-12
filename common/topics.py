"""Topics and the publish/subscribe matrix from the brief, stored as data.

The matrix is read in three places (docs/DESIGN.md section 6.1):

- subscribe: which topics a node asks each peer for,
- publish: which topics a role may send,
- receive: which topics a node accepts from each peer.

Assumption: the brief's requirement that the Player receives data that the User publishes
is served by the ``status`` topic. It is the only topic on which the matrix lets the Player
hear the User. The CLI command ``say <text>`` publishes a note there.

Assumption: the topic table decides who may command the Robot. The goal section of the brief
has the Robot exchange data with both the User and the Player and apply the commands it
gets. The table names only the User as publisher of ``command``, and this code follows
the table: the Robot takes commands from the User alone and hears the Player on ``status``.
A compromised Player therefore cannot move the robot (docs/DESIGN.md section 6.2).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from enum import Enum

from common.errors import ProtocolError
from common.protocol import _shown


class Role(str, Enum):
    """The three corners of the triangle."""

    ROBOT = "robot"
    USER = "user"
    PLAYER = "player"


class Topic(str, Enum):
    """Topic suffixes. The full name is ``robot/{robot_id}/{suffix}``."""

    SENSOR = "sensor"
    COMMAND = "command"
    PROCESSED = "processed"
    STATUS = "status"


_EVERYONE = frozenset(Role)

# Topic -> roles allowed to publish it.
PUBLISHERS: Mapping[Topic, frozenset[Role]] = {
    Topic.SENSOR: frozenset({Role.ROBOT}),
    Topic.COMMAND: frozenset({Role.USER}),
    Topic.PROCESSED: frozenset({Role.PLAYER}),
    Topic.STATUS: _EVERYONE,
}

# Topic -> roles that subscribe to it.
SUBSCRIBERS: Mapping[Topic, frozenset[Role]] = {
    Topic.SENSOR: frozenset({Role.PLAYER, Role.USER}),
    Topic.COMMAND: frozenset({Role.ROBOT}),
    Topic.PROCESSED: frozenset({Role.USER}),
    Topic.STATUS: _EVERYONE,
}

TOPIC_PREFIX = "robot"

# Identifiers become part of topic names, so separators and wildcards are excluded.
_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")


def validate_id(value: object, kind: str) -> str:
    """Return ``value`` if it is a safe robot or user identifier, else raise ``ProtocolError``.

    The message quotes the start of ``value`` only: a peer chooses it, and the message goes
    back to that peer and into the log.
    """
    if not isinstance(value, str) or not _ID_PATTERN.fullmatch(value):
        raise ProtocolError(
            f"invalid {kind} {_shown(value)}: use 1 to 64 characters from letters, digits, "
            "'_', '.' and '-', starting with a letter or digit"
        )
    return value


def topic_name(robot_id: str, topic: Topic) -> str:
    """Full topic name, for example ``robot/jetbot-01/sensor``."""
    return f"{TOPIC_PREFIX}/{robot_id}/{topic.value}"


def parse_topic(name: str) -> tuple[str, Topic]:
    """Split a full topic name into ``(robot_id, topic)``. Raise ``ProtocolError`` if malformed.

    The publishing peer chooses the name, so a message quotes only its start.
    """
    parts = name.split("/")
    if len(parts) != 3 or parts[0] != TOPIC_PREFIX:
        raise ProtocolError(f"malformed topic {_shown(name)}")
    try:
        return parts[1], Topic(parts[2])
    except ValueError as exc:
        raise ProtocolError(f"unknown topic {_shown(name)}") from exc


def can_publish(role: Role, topic: Topic) -> bool:
    """True if ``role`` may publish ``topic``."""
    return role in PUBLISHERS[topic]


def can_receive(subscriber: Role, publisher: Role, topic: Topic) -> bool:
    """True if ``subscriber`` should accept ``topic`` when it arrives from ``publisher``."""
    return (
        subscriber != publisher
        and publisher in PUBLISHERS[topic]
        and subscriber in SUBSCRIBERS[topic]
    )


def topics_from(subscriber: Role, publisher: Role) -> frozenset[Topic]:
    """Topics that ``subscriber`` takes from ``publisher``. Used to set link subscriptions."""
    return frozenset(t for t in Topic if can_receive(subscriber, publisher, t))
