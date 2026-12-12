"""Control channel (in memory) and request and response correlation."""

from __future__ import annotations

import asyncio
import logging

import pytest

from common.control import (
    ControlChannel,
    ControlClient,
    MemoryChannel,
    websocket_connector,
)
from common.errors import ChannelClosed, CloudError, ConfigError, ProtocolError
from common.protocol import (
    ConnectRobot,
    Error,
    Heartbeat,
    HeartbeatAck,
    ListRobots,
    Message,
    RobotList,
    SessionActive,
    SessionClosed,
)
from tests.helpers import UnreadFailures, eventually
from tests.system import StallingChannel

# The bound of a wait that the test expects to finish. A slow CI machine needs the margin.
WAIT = 5.0
# The timeout of a request, and how long its send is held back. The send ends a second before
# the deadline, which leaves room for a busy machine.
BUDGET = 1.5
SLOW_SEND = 0.5


async def test_messages_cross_the_pair_through_the_codec() -> None:
    """A message sent on one end of a memory channel arrives equal on the other end, in both
    directions, after passing through the real message codec. Each end names the other as its
    remote.
    """
    client, server = MemoryChannel.pair()
    await client.send(Heartbeat(seq=7))
    assert await server.receive() == Heartbeat(seq=7)
    await server.send(HeartbeatAck(seq=7))
    assert await client.receive() == HeartbeatAck(seq=7)
    assert client.remote == "memory:server"


async def test_closing_one_end_closes_both() -> None:
    """Closing one end of a memory channel closes both ends, and closing twice is harmless."""
    client, server = MemoryChannel.pair()
    # Send one message, then close from one end twice.
    await client.send(Heartbeat(seq=1))
    await client.close()
    await client.close()  # idempotent
    # Both ends report closed, and every later send and receive raises ``ChannelClosed``.
    assert client.closed
    assert server.closed
    with pytest.raises(ChannelClosed):
        await client.send(Heartbeat(seq=2))
    with pytest.raises(ChannelClosed):
        await server.send(Heartbeat(seq=2))
    with pytest.raises(ChannelClosed):
        await server.send_raw("{}")  # the raw frames that tests send are refused as well
    with pytest.raises(ChannelClosed):
        await client.receive()


async def test_a_blocked_receiver_wakes_when_the_peer_closes() -> None:
    """A task that waits in ``receive`` wakes with ``ChannelClosed`` as soon as the other end
    closes.
    """
    client, server = MemoryChannel.pair()
    waiting = asyncio.create_task(server.receive())
    await asyncio.sleep(0.01)
    await client.close()
    with pytest.raises(ChannelClosed):
        await waiting
    with pytest.raises(ChannelClosed):
        await server.receive()


async def test_messages_sent_before_the_close_are_still_delivered() -> None:
    """A message sent before a close is still delivered. The closure is reported after it."""
    client, server = MemoryChannel.pair()
    await client.send(Heartbeat(seq=1))
    await client.close()
    assert await server.receive() == Heartbeat(seq=1)
    with pytest.raises(ChannelClosed):
        await server.receive()  # the closure comes after the message
    await server.close()


async def test_malformed_frame_raises_and_the_channel_stays_usable() -> None:
    """A frame that is not valid JSON raises ``ProtocolError`` on receive, and the next valid
    message still arrives.
    """
    client, server = MemoryChannel.pair()
    await client.send_raw("{not json")
    await client.send(Heartbeat(seq=2))
    with pytest.raises(ProtocolError):
        await server.receive()
    assert await server.receive() == Heartbeat(seq=2)


class FakeCloud:
    """The server end of a channel, scripted by each test."""

    def __init__(self) -> None:
        """Connect a started ``ControlClient`` to a memory channel, and record every message that
        the client passes to its push handler.
        """
        self.client_channel, self.channel = MemoryChannel.pair()
        self.pushes: list[Message] = []
        self.client = ControlClient(self.client_channel, on_push=self._on_push)
        self.client.start()

    async def _on_push(self, message: Message) -> None:
        """Record one message that the client passed to its push handler."""
        self.pushes.append(message)


async def test_reply_is_matched_to_its_request() -> None:
    """A reply is matched to its request by ``req_id`` and returned to the caller."""
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent = await cloud.channel.receive()
    assert isinstance(sent, ListRobots)
    await cloud.channel.send(RobotList(req_id=sent.req_id, robots=[]))
    assert await request == RobotList(req_id=sent.req_id, robots=[])
    await cloud.client.close()


async def test_replies_may_arrive_out_of_order() -> None:
    """Replies that arrive in a different order than their
    requests still go to the right request.
    """
    cloud = FakeCloud()
    first = asyncio.create_task(
        cloud.client.request(lambda rid: ConnectRobot(req_id=rid, robot_id="a"), timeout=1.0)
    )
    second = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent_first = await cloud.channel.receive()
    sent_second = await cloud.channel.receive()
    assert sent_first.req_id != sent_second.req_id
    await cloud.channel.send(RobotList(req_id=sent_second.req_id))
    await cloud.channel.send(SessionActive(session_id="s", req_id=sent_first.req_id))
    assert isinstance(await second, RobotList)
    assert await first == SessionActive(session_id="s", req_id=sent_first.req_id)
    await cloud.client.close()


async def test_error_reply_raises_cloud_error_with_its_code() -> None:
    """An ``Error`` reply makes the request raise ``CloudError`` with the code and message of the
    error.
    """
    cloud = FakeCloud()
    request = asyncio.create_task(
        cloud.client.request(lambda rid: ConnectRobot(req_id=rid, robot_id="ghost"), timeout=1.0)
    )
    sent = await cloud.channel.receive()
    await cloud.channel.send(
        Error(code="ROBOT_NOT_FOUND", message="no robot named ghost", req_id=sent.req_id)
    )
    with pytest.raises(CloudError) as info:
        await request
    assert info.value.code == "ROBOT_NOT_FOUND"
    assert "ghost" in info.value.message
    await cloud.client.close()


async def test_every_message_reaches_the_push_handler_before_the_request_returns() -> None:
    """The push handler sees every message, a reply included, before the request that the reply
    answers returns.
    """
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=1.0))
    sent = await cloud.channel.receive()
    await cloud.channel.send(SessionClosed(session_id="s", reason="server_shutdown"))
    await cloud.channel.send(RobotList(req_id=sent.req_id))
    reply = await request
    assert cloud.pushes == [SessionClosed(session_id="s", reason="server_shutdown"), reply]
    await cloud.client.close()


async def test_request_times_out_and_a_late_reply_is_harmless() -> None:
    """A request without a reply raises ``asyncio.TimeoutError``, and a reply that comes later does
    no harm.
    """
    cloud = FakeCloud()
    with pytest.raises(asyncio.TimeoutError):
        await cloud.client.request(ListRobots, timeout=0.05)
    sent = await cloud.channel.receive()
    await cloud.channel.send(RobotList(req_id=sent.req_id))
    await eventually(lambda: len(cloud.pushes) == 1)
    assert cloud.client._pending == {}
    await cloud.client.close()


async def test_a_send_blocked_past_the_deadline_ends_the_request_and_closes_the_channel() -> None:
    """A send that stays blocked past the deadline ends the request with a timeout, and the client
    closes the channel.
    """
    # Build a client over a channel that holds back the request on its way out.
    channel, server = StallingChannel.pair()
    channel.hold_on = ListRobots  # the send never finishes, as on a full write buffer
    client = ControlClient(channel)
    client.start()
    # Send a request with a short timeout and wait for it to end.
    request = asyncio.create_task(client.request(ListRobots, timeout=0.05))
    done, _ = await asyncio.wait({request}, timeout=WAIT)
    assert done, "the request waited for its send past the deadline"
    with pytest.raises(asyncio.TimeoutError):
        request.result()
    # The held send was given up, nothing is pending, and the client closed the channel.
    assert channel.abandoned == 1
    assert client._pending == {}
    # The request can still go out later. A closed connection makes its outcome known.
    assert client.is_closed
    assert server.closed


async def test_a_slow_send_leaves_the_reply_only_the_rest_of_the_timeout() -> None:
    """The time that a slow send takes counts against the timeout, so the reply gets only what is
    left of it.
    """
    # Build a client over a channel that holds back the request on its way out.
    channel, server = StallingChannel.pair()
    channel.hold_on = ListRobots
    client = ControlClient(channel)
    client.start()
    # Send a request with a long timeout and wait until its send is held.
    request = asyncio.create_task(client.request(ListRobots, timeout=BUDGET))
    await asyncio.wait_for(channel.holding.wait(), WAIT)
    # Note the latest deadline of the request, keep its send held for a while, then let the send go.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + BUDGET  # the request began earlier, so its deadline is no later
    await asyncio.sleep(SLOW_SEND)
    channel.release.set()
    sent = await asyncio.wait_for(server.receive(), WAIT)
    # The reply comes after the deadline, though less than a whole timeout after the send.
    await asyncio.sleep(deadline + SLOW_SEND / 2 - loop.time())
    await server.send(RobotList(req_id=sent.req_id))
    # The request times out, because the slow send used up part of its time. The connection stays
    # open, since the send finished.
    done, _ = await asyncio.wait({request}, timeout=WAIT)
    assert done
    with pytest.raises(asyncio.TimeoutError):
        request.result()
    assert not client.is_closed  # the send finished, so the connection stays
    await client.close()


async def test_a_close_during_a_send_leaves_no_failure_that_nobody_reads(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A close that comes during an unfinished send leaves no failure that nobody reads, which
    asyncio would otherwise log.
    """
    # Watch for failures that asyncio logs as never retrieved.
    unread = UnreadFailures(caplog)
    # Build a client over a channel that holds back the request sends.
    channel, _server = StallingChannel.pair()
    channel.hold_on = ListRobots
    client = ControlClient(channel)
    client.start()
    # The first send times out, and its request closes the client. The close fails the
    # future of the second request, whose send has not finished.
    first = asyncio.create_task(client.request(ListRobots, timeout=0.05))
    second = asyncio.create_task(client.request(ListRobots, timeout=WAIT))
    # Wait for the first request to time out, which closes the client.
    await asyncio.wait({first}, timeout=WAIT)
    assert first.done(), "the first request waited for its send past the deadline"
    with pytest.raises(asyncio.TimeoutError):
        first.result()  # it ended once its close was complete
    channel.release.set()  # the second send goes on and finds the channel closed
    # The second request, whose send had not finished, fails with ``ChannelClosed`` and does not
    # hang.
    await asyncio.wait({second}, timeout=WAIT)
    assert second.done(), "the second request outlived the close"
    with pytest.raises(ChannelClosed):
        second.result()
    # Drop the references to the failed requests, then check that nobody left a failure unread.
    del first, second  # their errors refer to the frames that hold the futures
    assert await unread.collected() == []


async def test_pending_requests_fail_when_the_channel_closes() -> None:
    """When the channel closes under a pending request, the request fails with ``ChannelClosed`` and
    later requests are refused.
    """
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=5.0))
    await cloud.channel.receive()
    await cloud.channel.close()
    with pytest.raises(ChannelClosed):
        await request
    await asyncio.wait_for(cloud.client.wait_closed(), 1.0)
    assert cloud.client.is_closed
    with pytest.raises(ChannelClosed):
        await cloud.client.request(ListRobots, timeout=1.0)
    await cloud.client.close()


async def test_closing_the_client_fails_pending_requests() -> None:
    """Closing the client fails every pending request with ``ChannelClosed``."""
    cloud = FakeCloud()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=5.0))
    await cloud.channel.receive()
    await cloud.client.close()
    with pytest.raises(ChannelClosed):
        await request
    assert cloud.client.is_closed


async def test_a_failing_push_handler_does_not_stop_the_reader() -> None:
    """A push handler that raises does not stop the reader, so later messages still reach the
    handler.
    """
    client_channel, server = MemoryChannel.pair()
    # Collect what the handler sees. Its first call raises, as a bug in the handler would.
    seen: list[Message] = []

    async def on_push(message: Message) -> None:
        """Record the message and fail on the first one, as a bug in a handler would."""
        seen.append(message)
        if len(seen) == 1:
            raise RuntimeError("handler bug")

    client = ControlClient(client_channel, on_push=on_push)
    client.start()
    # Send two messages. The reader survives the failure on the first and delivers the second.
    await server.send(HeartbeatAck(seq=1))
    await server.send(HeartbeatAck(seq=2))
    await eventually(lambda: len(seen) == 2)
    await client.close()


async def test_malformed_messages_from_the_server_are_skipped() -> None:
    """A message with an unknown type is skipped, and the next valid message still arrives."""
    cloud = FakeCloud()
    await cloud.channel.send_raw('{"type":"no_such_type"}')
    await cloud.channel.send(HeartbeatAck(seq=3))
    await eventually(lambda: cloud.pushes == [HeartbeatAck(seq=3)])
    await cloud.client.close()


async def test_send_passes_straight_through() -> None:
    """``ControlClient.send`` hands the message to the channel without waiting for a reply."""
    cloud = FakeCloud()
    await cloud.client.send(Heartbeat(seq=9))
    assert await cloud.channel.receive() == Heartbeat(seq=9)
    await cloud.client.close()


def readers() -> list[asyncio.Task]:
    """The reader tasks of control clients that are running right now."""
    return [task for task in asyncio.all_tasks() if task.get_name() == "control-reader"]


async def test_starting_a_client_twice_keeps_one_reader() -> None:
    """Starting a client twice leaves one reader task, and closing the client ends it."""
    cloud = FakeCloud()  # started once already
    cloud.client.start()
    assert len(readers()) == 1
    await cloud.channel.send(HeartbeatAck(seq=1))
    await eventually(lambda: cloud.pushes == [HeartbeatAck(seq=1)])
    await cloud.client.close()
    assert readers() == []


async def test_a_client_without_a_push_handler_still_gets_its_replies(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A client with no push handler still delivers replies, and a message that nobody takes causes
    no logged error.
    """
    client_channel, server = MemoryChannel.pair()
    client = ControlClient(client_channel)
    client.start()
    request = asyncio.create_task(client.request(ListRobots, timeout=WAIT))
    sent = await server.receive()
    await server.send(SessionClosed(session_id="s", reason="server_shutdown"))  # nobody takes it
    await server.send(RobotList(req_id=sent.req_id))
    assert await asyncio.wait_for(request, WAIT) == RobotList(req_id=sent.req_id)
    await client.close()
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []  # no failed handler


async def test_a_push_handler_that_finds_the_channel_closed_ends_the_reader() -> None:
    """A push handler that raises ``ChannelClosed`` ends the reader, and the pending request fails
    with that error.
    """
    # The handler of a push answers on the channel, and the answer finds it closed.
    client_channel, server = MemoryChannel.pair()

    async def on_push(message: Message) -> None:
        """Fail the way a handler does when its answer finds the channel closed."""
        raise ChannelClosed("the answer to the push could not be sent")

    # Start a client with this handler and put a request in flight.
    client = ControlClient(client_channel, on_push=on_push)
    client.start()
    request = asyncio.create_task(client.request(ListRobots, timeout=WAIT))
    await server.receive()
    # The server pushes a message and the handler fails with ``ChannelClosed``. That ends the reader
    # and fails the request with the same error.
    await server.send(SessionClosed(session_id="s", reason="server_shutdown"))
    with pytest.raises(ChannelClosed, match="could not be sent"):
        await asyncio.wait_for(request, WAIT)
    # The client reports itself closed and no reader is left.
    await asyncio.wait_for(client.wait_closed(), WAIT)
    assert readers() == []
    await client.close()


async def test_a_reply_that_arrives_just_before_the_close_still_answers_its_request() -> None:
    """A reply that arrives together with the closure still answers its request, and the reader ends
    without an error.
    """
    cloud = FakeCloud()
    (reader,) = readers()
    request = asyncio.create_task(cloud.client.request(ListRobots, timeout=WAIT))
    sent = await cloud.channel.receive()
    await cloud.channel.send(RobotList(req_id=sent.req_id))
    # The reader takes the reply and the closure in one turn, before the request resumes.
    await cloud.channel.close()
    assert await asyncio.wait_for(request, WAIT) == RobotList(req_id=sent.req_id)
    # The reader ended without an error, so it left the answered request alone.
    await asyncio.wait_for(cloud.client.wait_closed(), WAIT)
    await asyncio.wait_for(asyncio.wait({reader}), WAIT)
    assert reader.exception() is None
    await cloud.client.close()


async def test_memory_channel_delivers_what_was_sent_before_a_remote_close() -> None:
    """A memory channel delivers what the peer sent before it closed, and then keeps reporting the
    closure.
    """
    client, server = MemoryChannel.pair()
    # The server sends one message and closes at once.
    await server.send(Error(code="UNAUTHORIZED", message="no"))
    await server.close()
    # The client sees the closure, still reads the message, and then gets ``ChannelClosed`` on every
    # later read.
    assert client.closed
    assert isinstance(await client.receive(), Error)
    with pytest.raises(ChannelClosed):
        await client.receive()
    with pytest.raises(ChannelClosed):
        await client.receive()  # and it keeps reporting the closure
    # The client cannot send any more. Closing it again is harmless, and the end that closed first
    # reads nothing more.
    with pytest.raises(ChannelClosed):
        await client.send(Heartbeat(seq=1))
    await client.close()  # closing after the peer did is harmless
    with pytest.raises(ChannelClosed):
        await server.receive()  # the side that closed reads nothing more


class BrokenCloseChannel(ControlChannel):
    """A channel whose ``close`` raises ``error``, or never returns if ``error`` is None.

    The channel it wraps stays open, so the reader of a client keeps waiting on it.
    """

    def __init__(self, inner: ControlChannel, error: Exception | None) -> None:
        """Wrap ``inner`` and note the error that ``close`` will raise, if there is one."""
        self._inner = inner
        self._error = error
        self.closing = asyncio.Event()  # set once ``close`` was called

    async def send(self, message: Message) -> None:
        """Pass the message to the wrapped channel."""
        await self._inner.send(message)

    async def receive(self) -> Message:
        """Wait on the wrapped channel for the next message."""
        return await self._inner.receive()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """Record that a close began, then raise the chosen error or wait forever."""
        self.closing.set()
        if self._error is not None:
            raise self._error
        await asyncio.Event().wait()


class BrokenCloseCloud:
    """A started client with one request in flight, over a channel that cannot close."""

    def __init__(self, error: Exception | None) -> None:
        """Start a client on a ``BrokenCloseChannel`` and begin one ``ListRobots`` request.

        Closing the channel raises ``error``, or hangs when ``error`` is None.
        """
        inner, self.server = MemoryChannel.pair()
        self.channel = BrokenCloseChannel(inner, error)
        self.client = ControlClient(self.channel)
        self.client.start()
        self.request = asyncio.create_task(self.client.request(ListRobots, timeout=2 * WAIT))

    async def on_the_wire(self) -> None:
        """Return once the request was sent, so the client holds it as pending."""
        await asyncio.wait_for(self.server.receive(), WAIT)

    async def left_undone_by_close(self) -> list[str]:
        """What a finished ``close`` still leaves behind. Empty when it released everything."""
        await asyncio.wait({self.request}, timeout=WAIT)
        left = []
        if [t for t in asyncio.all_tasks() if t.get_name() == "control-reader"]:
            left.append("the control-reader task is alive")
        if not self.client.is_closed:
            left.append("the closed flag is not set")
        if not self.request.done():
            left.append("a pending request is not failed")
            self.request.cancel()
        elif not isinstance(self.request.exception(), ChannelClosed):
            left.append(f"a pending request ended with {self.request.exception()!r}")
        return left


async def test_an_error_of_the_channel_close_is_logged_and_does_not_leave_close(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An error that the channel raises while closing is written to the log at debug level.

    ``close`` still returns.
    """
    cloud = BrokenCloseCloud(OSError("socket close failed"))
    await cloud.on_the_wire()
    with caplog.at_level(logging.DEBUG, logger="mesh.control"):
        await asyncio.wait_for(cloud.client.close(), WAIT)
    assert "socket close failed" in caplog.text


@pytest.mark.parametrize(
    ("error", "outcome"),
    [(OSError("socket close failed"), None), (None, asyncio.CancelledError)],
    ids=["the channel close raises", "the close is cancelled"],
)
async def test_close_releases_the_reader_and_the_requests_on_every_path(
    error: Exception | None, outcome: type[BaseException] | None
) -> None:
    """However the close of the channel ends, with an error or with the caller giving up, ``close``
    still ends the reader, fails the pending requests and sets the closed flag.
    """
    # Start a client over a channel whose close is broken, and wait until its request is on the
    # wire.
    cloud = BrokenCloseCloud(error)
    await cloud.on_the_wire()
    # Start to close the client.
    closing = asyncio.create_task(cloud.client.close())
    # When the channel close hangs, the caller gives up while the channel is still closing.
    if error is None:
        await asyncio.wait_for(cloud.channel.closing.wait(), WAIT)
        closing.cancel()  # the caller gives up while the channel is still closing
    # Wait for the close to end and take its result.
    (result,) = await asyncio.wait_for(asyncio.gather(closing, return_exceptions=True), WAIT)
    # The reader is gone, the closed flag is set and the pending request has failed.
    assert await cloud.left_undone_by_close() == []
    # A channel error does not leave ``close``, so it returns normally. A cancelled close still
    # reaches the caller, after the release.
    if outcome is None:
        assert result is None
    else:
        assert isinstance(result, outcome)  # the cancellation reaches the caller after the release


async def test_a_channel_that_does_not_know_its_peer_names_it_unknown() -> None:
    """A channel that does not know its peer reports ``unknown`` as its remote name, so a log line
    about it still has a name.
    """
    # The cloud service puts this name into its log lines about the connection. The wrapper
    # keeps the ``remote`` of ``ControlChannel``, so it cannot pass on the name inside.
    inner, _server = MemoryChannel.pair()
    assert BrokenCloseChannel(inner, None).remote == "unknown"
    assert inner.remote == "memory:server"


def test_a_ca_bundle_for_a_ws_url_is_a_configuration_error() -> None:
    """A CA bundle for a plain ``ws://`` URL raises ``ConfigError``, because nothing on that
    connection is verified. Without a bundle the connector is built.
    """
    # Nothing on a ws:// connection is verified, so the bundle would give a false assurance.
    with pytest.raises(ConfigError, match="wss://"):
        websocket_connector("ws://127.0.0.1:8765", tls_ca="ca.pem")
    assert callable(websocket_connector("ws://127.0.0.1:8765"))
