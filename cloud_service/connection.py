"""One control plane connection, as the cloud service sees it."""

from __future__ import annotations

import asyncio
import itertools
import logging
from dataclasses import dataclass, field

from common.control import ControlChannel
from common.errors import ChannelClosed
from common.protocol import Message
from common.tasks import wait_for
from common.topics import Role

_ids = itertools.count(1)
_logger = logging.getLogger("cloud.connection")


@dataclass(eq=False)
class Connection:
    """State of one authenticated peer. Compared by identity, never by value."""

    channel: ControlChannel
    kind: Role | None = None
    identity: str = ""  # robot id, user id, or the session id for a Player
    public_key: str = ""
    session_id: str | None = None
    number: int = field(default_factory=lambda: next(_ids))
    closed: bool = False

    @property
    def label(self) -> str:
        kind = self.kind.value if self.kind else "unauthenticated"
        return f"{kind}:{self.identity or '?'}#{self.number}"

    async def send(self, message: Message) -> None:
        """Send or raise ``ChannelClosed``."""
        await self.channel.send(message)

    async def try_send(self, message: Message, timeout: float) -> bool:
        """Send without ever raising or blocking for long. Return False if it did not go out.

        Used during teardown, where one stalled or vanished peer must never delay the
        notification of the others (docs/DESIGN.md section 8).
        """
        try:
            await wait_for(self.channel.send(message), timeout)
        except ChannelClosed:
            return False
        except asyncio.TimeoutError:
            _logger.warning("%s: send of %s timed out", self.label, message.TYPE)
            return False
        return True

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the underlying channel. Idempotent, never raises."""
        if self.closed:
            return
        self.closed = True
        try:
            await self.channel.close(code, reason)
        except Exception as exc:
            _logger.debug("%s: error while closing: %s", self.label, exc)
