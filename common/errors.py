"""Error codes, close reasons and exception types shared by every component."""

from __future__ import annotations

from enum import Enum


class ErrorCode(str, Enum):
    """Codes carried by the control plane ``error`` message. See docs/DESIGN.md section 5."""

    BAD_REQUEST = "BAD_REQUEST"
    UNAUTHORIZED = "UNAUTHORIZED"
    UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION"
    DUPLICATE_ROBOT_ID = "DUPLICATE_ROBOT_ID"
    ROBOT_NOT_FOUND = "ROBOT_NOT_FOUND"
    ROBOT_OFFLINE = "ROBOT_OFFLINE"
    ROBOT_BUSY = "ROBOT_BUSY"
    USER_BUSY = "USER_BUSY"
    PLAYER_SPAWN_FAILED = "PLAYER_SPAWN_FAILED"
    PEER_SETUP_FAILED = "PEER_SETUP_FAILED"
    SESSION_SETUP_TIMEOUT = "SESSION_SETUP_TIMEOUT"
    SESSION_NOT_FOUND = "SESSION_NOT_FOUND"
    CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"
    SERVER_SHUTDOWN = "SERVER_SHUTDOWN"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class CloseReason(str, Enum):
    """Why a session ended. Carried by ``session_closed``."""

    USER_REQUESTED = "user_requested"
    USER_DISCONNECTED = "user_disconnected"
    ROBOT_DISCONNECTED = "robot_disconnected"
    ROBOT_HEARTBEAT_TIMEOUT = "robot_heartbeat_timeout"
    PLAYER_EXITED = "player_exited"
    SETUP_FAILED = "setup_failed"
    SERVER_SHUTDOWN = "server_shutdown"


class MeshError(Exception):
    """Base class for every error raised by this project."""


class ConfigError(MeshError):
    """A setting is missing, malformed or unsafe."""


class ProtocolError(MeshError):
    """A message could not be decoded or failed validation."""


class ChannelClosed(MeshError):
    """The control channel is closed. No further messages will arrive."""


class ControlConnectError(MeshError):
    """The control channel could not be opened."""


class MessageTooLarge(MeshError):
    """A frame exceeds the transport's size limit and was not sent."""


class TopicPermissionError(MeshError):
    """A role tried to publish a topic the topic matrix does not allow."""


class CloudError(MeshError):
    """The cloud service answered a request with an ``error`` message."""

    def __init__(self, code: str, message: str) -> None:
        """Keep the reply's ``code`` as plain text, and its ``message``.

        The exception reads ``code: message``.
        """
        # The wire code. From Python 3.11 an f-string shows a member of ``ErrorCode`` as
        # ``ErrorCode.NAME``.
        code = str(getattr(code, "value", code))
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
