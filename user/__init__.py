"""User package: control plane client, session safety logic, and operator CLI."""

from __future__ import annotations

from user.client import UserClient
from user.config import UserConfig
from user.session import (
    EVENT_CLOSED,
    EVENT_COMMAND_EXECUTED,
    EVENT_COMMAND_REJECTED,
    EVENT_MOTION_CANCELLED,
    EVENT_PEER_LOST,
    EVENT_PEER_RECOVERED,
    EVENT_SAFETY_STOP,
    MAX_NOTE_CHARS,
    SessionEvent,
    SessionNotReady,
    UserSession,
)

__all__ = [
    "EVENT_CLOSED",
    "EVENT_COMMAND_EXECUTED",
    "EVENT_COMMAND_REJECTED",
    "EVENT_MOTION_CANCELLED",
    "EVENT_PEER_LOST",
    "EVENT_PEER_RECOVERED",
    "EVENT_SAFETY_STOP",
    "MAX_NOTE_CHARS",
    "SessionEvent",
    "SessionNotReady",
    "UserClient",
    "UserConfig",
    "UserSession",
]
