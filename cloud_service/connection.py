"""One control plane connection, as the cloud service sees it."""

from __future__ import annotations

import asyncio
import itertools
import logging
from dataclasses import dataclass, field

from common.control import ControlChannel
from common.errors import ChannelClosed
from common.protocol import Message
from common.tasks import Teardown, wait_for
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
    closed: bool = False  # true from the moment the close begins
    _close_code: int = field(default=1000, init=False, repr=False)
    _close_reason: str = field(default="", init=False, repr=False)
    _closing: Teardown = field(init=False, repr=False)

    def __post_init__(self) -> None:
        """Create the close that every caller of ``close`` shares."""
        # A caller that is cancelled must not leave the channel half closed.
        self._closing = Teardown(self._close_channel, name=f"connection-{self.number}-close")

    @property
    def label(self) -> str:
        """Name for log lines: role, identity and number, as in ``robot:jetbot-01#3``."""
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
        """Close the underlying channel. Idempotent, never raises.

        The first caller's ``code`` and ``reason`` are used. Every caller returns once the
        channel is closed. A caller that is cancelled does not interrupt the close (see
        ``common.tasks.Teardown``).
        """
        if not self.closed:
            self.closed = True
            self._close_code, self._close_reason = code, reason
        await self._closing()

    async def _close_channel(self) -> None:
        """Close the channel with the first caller's code and reason.

        An error is logged at DEBUG and goes no further.
        """
        try:
            await self.channel.close(self._close_code, self._close_reason)
        except Exception as exc:
            _logger.debug("%s: error while closing: %s", self.label, exc)
