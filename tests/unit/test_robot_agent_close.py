"""``RobotAgent.close`` against a control message that arrives in the turn that cancels its wait.

The file also guards the cleanup of the rig: a regression in ``close`` fails one test in
bounded time and never hangs the run.
"""

from __future__ import annotations

import asyncio
import contextlib
import threading
from collections.abc import Callable

import pytest

from common.control import ControlChannel
from common.protocol import Message, PeerDescriptor, SessionOffer, SessionReady
from common.topics import Role
from robot.safety import WATCHDOG_NAME
from tests.helpers import FAST, ROBOT_ID, eventually
from tests.unit.test_robot_agent import CLOSE_WAIT, TTL, Rig, running

# The bound of a close that the test expects to fail.
SHORT_WAIT = 0.05


class OfferMeetsCloseChannel(ControlChannel):
    """A channel whose receive of a session offer completes although a close cancelled it.

    A message and a cancellation can meet in one turn of the event loop. The receive then
    returns the message and the cancellation does nothing. This channel makes the first
    offer meet the shutdown that ``start_close`` begins.
    """

    def __init__(self, inner: ControlChannel, start_close: Callable[[], None]) -> None:
        """Wrap ``inner`` and remember the function that starts the close of the robot."""
        self._inner = inner
        self._start_close = start_close

    async def send(self, message: Message) -> None:
        """Pass the message on to the wrapped channel."""
        await self._inner.send(message)

    async def receive(self) -> Message:
        """Receive from the wrapped channel.

        For a session offer, start the close, give it one turn of the event loop to cancel this
        receive, and return the offer all the same.
        """
        message = await self._inner.receive()
        if isinstance(message, SessionOffer):
            self._start_close()
            # The shutdown runs during this turn and cancels the receive. The offer is
            # already in hand, so it wins.
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.sleep(0)
        return message

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Close the wrapped channel."""
        await self._inner.close(code, reason)


def robot_offer(rig: Rig) -> SessionOffer:
    """A ``session_offer`` for the robot of ``rig``, as the cloud service would send it."""
    transport = rig.harness.transport
    # The offer lists the user and the Player as peers, each with a new key and no endpoint yet.
    return SessionOffer(
        session_id="session-in-the-closing-turn",
        robot_id=ROBOT_ID,
        role=Role.ROBOT.value,
        peers={
            role.value: PeerDescriptor(transport.new_identity().public_key, None)
            for role in (Role.USER, Role.PLAYER)
        },
        status_interval=FAST.status_interval,
        handshake_interval=FAST.handshake_interval,
        peer_timeout=FAST.peer_timeout,
        command_ttl=TTL,
    )


async def offer_in_the_closing_turn(rig: Rig) -> asyncio.Task[None]:
    """Register, send an offer that meets the shutdown, and return the task that closes."""
    closes: list[asyncio.Task[None]] = []

    def start_close() -> None:
        """Begin closing the robot agent in a new task and keep that task."""
        closes.append(asyncio.create_task(rig.agent.close()))

    rig.wrap_channel = lambda channel: OfferMeetsCloseChannel(channel, start_close)
    await rig.register()
    await rig.cloud.send(robot_offer(rig))
    await eventually(lambda: bool(closes), what="the shutdown that the offer meets")
    return closes[0]


async def test_close_returns_when_an_offer_meets_it_and_the_cloud_service_never_reads() -> None:
    """``close`` returns when a session offer meets it, even when a ``session_ready`` would never
    get out, because the robot does not try to answer that offer.
    """
    # The offer wins the race against the cancellation, and the send of session_ready would
    # never end. A robot that began to close starts no session, so close() has nothing to wait for.
    async with running(stall=SessionReady) as rig:
        closing = await offer_in_the_closing_turn(rig)
        await asyncio.wait_for(closing, CLOSE_WAIT)
        assert rig.run.done()
        assert not rig.stalled.is_set()  # the robot never tried to answer the offer
        assert rig.harness.network.node_count == 0


async def test_a_robot_that_began_to_close_answers_no_offer_that_meets_the_close() -> None:
    """A robot that began to close sends neither ``session_ready`` nor ``session_failed`` for an
    offer that meets the close.
    """
    async with running() as rig:
        closing = await offer_in_the_closing_turn(rig)
        await asyncio.wait_for(closing, CLOSE_WAIT)
        await asyncio.wait_for(rig.cloud.closed.wait(), CLOSE_WAIT)  # all its messages arrived
        assert rig.cloud.pending() == []  # no session_ready and no session_failed
        assert rig.harness.network.node_count == 0


async def test_the_rig_cleanup_fails_in_bounded_time_when_the_agent_never_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The cleanup of the rig fails within a short time when the agent never closes.

    It cancels the task that runs the agent and leaves no watchdog thread running.
    """
    # Build a rig that gives ``close`` only a short time.
    rig = Rig()
    rig.close_wait = SHORT_WAIT
    try:
        await rig.register()

        async def never_closes() -> None:
            """Wait forever, like a close that hangs."""
            await asyncio.Event().wait()

        # Replace the ``close`` of the agent with one that never ends.
        monkeypatch.setattr(rig.agent, "close", never_closes)
        # The cleanup of the rig fails with an error that says the close did not return, and it does
        # so in bounded time.
        with pytest.raises(AssertionError, match="did not return"):
            await asyncio.wait_for(rig.close(), CLOSE_WAIT)
        assert rig.run.done()  # the cleanup cancelled the task that runs the agent
        assert all(th.name != WATCHDOG_NAME for th in threading.enumerate())
    # Cancel what is left and close the harness, so the test leaves nothing running.
    finally:
        rig.run.cancel()
        await asyncio.gather(rig.run, return_exceptions=True)
        await rig.harness.close()
