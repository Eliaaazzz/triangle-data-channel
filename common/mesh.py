"""``MeshSession``: one entity's membership in the pub/sub mesh of one robot session.

It sits on a ``PubSubNode`` and adds everything that is the same for Robot, User and Player:

- the topic matrix on publish, subscribe and receive,
- the message envelope (sender, session, sequence number, timestamp),
- status heartbeats, peer liveness and mesh readiness,
- logging of every received message, which is how each entity prints what it receives.

Assumption: when the brief asks each entity to print the data it receives, that means one
log line per received message. The Player's lines appear on the output of the cloud
service that spawned it.

Reference: docs/DESIGN.md sections 4.4 and 6.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import math
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from common.errors import MeshError, MessageTooLarge, ProtocolError, TopicPermissionError
from common.logging_utils import entity_logger
from common.protocol import MAX_JSON_DEPTH, _shown, json_depth
from common.pubsub.base import PubSubNode
from common.tasks import TaskSet, Teardown, wait_for
from common.teleop import STATE_OFFLINE, STATE_ONLINE
from common.topics import (
    Role,
    Topic,
    can_publish,
    can_receive,
    parse_topic,
    topic_name,
    topics_from,
)


@dataclass(frozen=True)
class MeshTimings:
    """Intervals shared by all members of a session. The cloud service dictates them."""

    status_interval: float = 1.0
    handshake_interval: float = 0.1
    peer_timeout: float = 3.0

    def __post_init__(self) -> None:
        """Raise ValueError unless each of the three timings is a finite number above zero.

        A bool is refused too.
        """
        # A member takes these from the offer. Zero or NaN would spin its heartbeat loop.
        for name in ("status_interval", "handshake_interval", "peer_timeout"):
            value = getattr(self, name)
            number = isinstance(value, (int, float)) and not isinstance(value, bool)
            if not number or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a positive number, got {value!r}")


@dataclass(frozen=True)
class MeshMessage:
    """A validated message received from a peer."""

    topic: Topic
    topic_name: str
    sender: Role
    seq: int
    ts_ns: int
    payload: Mapping[str, Any]
    ref: int | None = None


@dataclass
class MeshStats:
    """Counters for tests, benchmarks and the link verification report."""

    sent: Counter[Topic] = field(default_factory=Counter)
    received: Counter[tuple[Role, Topic]] = field(default_factory=Counter)
    # Messages a peer sent that never arrived, detected from holes in the sequence numbers.
    gaps: Counter[tuple[Role, Topic]] = field(default_factory=Counter)
    # Frames discarded by validation (wrong sender, session, topic or shape).
    dropped: int = 0


@dataclass
class _Peer:
    """What this member knows about one peer: its key, its endpoint, whether it is alive and which
    members it reports hearing. ``last_seq`` holds the peer's last sequence number on each topic, to
    count lost messages.
    """

    role: Role
    public_key: str
    endpoint: str | None = None
    last_seen: float | None = None
    alive: bool = False
    was_lost: bool = False
    hears: frozenset[str] = frozenset()
    last_seq: dict[Topic, int] = field(default_factory=dict)


TopicHandler = Callable[[MeshMessage], "Awaitable[None] | None"]
PeerHandler = Callable[[Role], None]
StatusProvider = Callable[[], Mapping[str, Any]]


class MeshSession:
    """See the module docstring."""

    def __init__(
        self,
        *,
        role: Role,
        robot_id: str,
        session_id: str,
        node: PubSubNode,
        peers: Mapping[Role, str],
        timings: MeshTimings | None = None,
        label: str | None = None,
        quiet_heartbeats: bool = False,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Prepare this member's side of a session.

        ``peers`` maps each other member to its public key. Nothing binds or runs before ``start``.
        """
        # A member never lists itself among its peers.
        if role in peers:
            raise ValueError(f"{role.value} cannot be its own peer")
        # Who this member is, in which session, its timings, and the counters that tests and reports
        # read.
        self.role = role
        self.robot_id = robot_id
        self.session_id = session_id
        self.timings = timings or MeshTimings()
        self.stats = MeshStats()
        # The node, one record per peer, the clock that times peer silence, and the logging
        # settings.
        self._node = node
        self._peers = {r: _Peer(role=r, public_key=key) for r, key in peers.items()}
        self._clock = clock
        self._quiet_heartbeats = quiet_heartbeats
        self._logger = entity_logger(role.value, label or robot_id)
        # What the owner registers with ``on``, ``on_peer_lost``, ``on_peer_recovered`` and
        # ``set_status_provider``.
        self._handlers: dict[Topic, TopicHandler] = {}
        self._lost_handlers: list[PeerHandler] = []
        self._recovered_handlers: list[PeerHandler] = []
        self._status_provider: StatusProvider | None = None
        # The last sequence number used on each topic, for the envelope.
        self._sequence: Counter[Topic] = Counter()
        # ``_ready`` is set once every link is verified. ``_kick`` wakes the heartbeat loop early
        # when the set of peers heard changes.
        self._ready = asyncio.Event()
        self._kick = asyncio.Event()
        # The background loops, the lifecycle flags and the close that runs once.
        self._tasks = TaskSet(self._logger)
        self._started = False
        self._closed = False
        self._teardown = Teardown(self._shut_down, name=f"{role.value}-mesh-close")

    # ------------------------------------------------------------------ configuration

    def on(self, topic: Topic, handler: TopicHandler) -> None:
        """Register the handler for a topic. Handlers for one peer run in arrival order."""
        self._handlers[topic] = handler

    def on_peer_lost(self, handler: PeerHandler) -> None:
        """``handler(role)`` runs when a peer goes silent or says goodbye. It must not block."""
        self._lost_handlers.append(handler)

    def on_peer_recovered(self, handler: PeerHandler) -> None:
        """``handler(role)`` runs when a lost peer is heard again. It must not block."""
        self._recovered_handlers.append(handler)

    def set_status_provider(self, provider: StatusProvider) -> None:
        """``provider()`` returns extra fields merged into every status heartbeat."""
        self._status_provider = provider

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> str:
        """Bind the node with the peers' keys as its allowlist. Return the endpoint to advertise."""
        if self._started or self._closed:
            raise MeshError("mesh session was already started")
        endpoint = await self._node.start(
            authorized_keys=[peer.public_key for peer in self._peers.values()],
            on_message=self._on_frames,
        )
        self._started = True
        self._tasks.spawn(self._heartbeat_loop(), name=f"{self.role.value}-status-heartbeat")
        self._tasks.spawn(self._liveness_loop(), name=f"{self.role.value}-peer-liveness")
        return endpoint

    async def connect_peer(self, role: Role, endpoint: str) -> None:
        """Subscribe to the topics ``role`` may publish to this member. Idempotent."""
        peer = self._peers.get(role)
        if peer is None:
            raise ValueError(f"{role.value} is not a member of this session")
        if not self._started or self._closed:
            raise MeshError("mesh session is not running")
        if peer.endpoint is not None:
            return
        topics = [topic_name(self.robot_id, t) for t in topics_from(self.role, role)]
        await self._node.connect(
            peer_id=role.value, endpoint=endpoint, public_key=peer.public_key, topics=topics
        )
        peer.endpoint = endpoint

    async def close(self) -> None:
        """Say goodbye, stop the background tasks and release the node. Idempotent.

        Every caller returns once the node is released. A caller that is cancelled does not
        interrupt the teardown (see ``common.tasks.Teardown``).
        """
        await self._teardown()

    async def _shut_down(self) -> None:
        """Send the goodbye (an offline status) if the session started, then stop the loops and
        release the node. Each step runs even if the one before it fails.
        """
        try:
            if self._started:
                try:
                    # Peers react to this at once. Without it they would wait for peer_timeout.
                    await self.publish_status(state=STATE_OFFLINE)
                except Exception as exc:
                    self._logger.debug("could not publish the offline status: %s", exc)
        finally:
            self._closed = True
            try:
                await self._tasks.close()
            finally:
                await self._node.close()

    async def __aenter__(self) -> MeshSession:
        """Start the session and return it, for ``async with``."""
        await self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """Close the session when the ``async with`` block ends."""
        await self.close()

    # ------------------------------------------------------------------ readiness and liveness

    @property
    def ready(self) -> bool:
        """True once every peer has been heard and every peer has reported hearing us."""
        return self._ready.is_set()

    async def wait_ready(self, timeout: float | None = None) -> None:
        """Wait until ``ready`` is true.

        Raise ``asyncio.TimeoutError`` if a given ``timeout`` runs out first.
        """
        await wait_for(self._ready.wait(), timeout)

    def peer_alive(self, role: Role) -> bool:
        """True if ``role`` has been heard and has neither gone silent nor said goodbye since."""
        return self._peers[role].alive

    def peer_hears(self, role: Role) -> frozenset[str]:
        """The peers ``role`` listed in its latest status heartbeat."""
        return self._peers[role].hears

    def check_liveness(self) -> None:
        """Mark peers lost when they have been silent longer than ``peer_timeout``."""
        now = self._clock()
        for peer in self._peers.values():
            if peer.alive and peer.last_seen is not None:
                silent = now - peer.last_seen
                if silent > self.timings.peer_timeout:
                    self._mark_lost(peer, f"silent for {silent:.1f} s")

    # ------------------------------------------------------------------ publishing

    async def publish(
        self, topic: Topic, payload: Mapping[str, Any], *, ref: int | None = None
    ) -> int:
        """Publish ``payload`` on ``topic``. Return the sequence number used.

        ``ref`` is the sequence number of the message this one answers (section 6.3). A
        payload that cannot be encoded and a message the node refuses as too large use no
        number, so receivers count no lost message. A cancelled call keeps its number,
        because its message may have left.
        """
        # The topic matrix decides what this role may publish, and only a running session publishes.
        if not can_publish(self.role, topic):
            raise TopicPermissionError(f"{self.role.value} may not publish {topic.value}")
        if not self._started or self._closed:
            raise MeshError("mesh session is not running")
        body = json.dumps(payload).encode("utf-8")  # fails before a number is taken
        # Number the message per topic and build its envelope.
        self._sequence[topic] += 1
        seq = self._sequence[topic]
        header: dict[str, Any] = {
            "sender": self.role.value,
            "session": self.session_id,
            "seq": seq,
            "ts_ns": time.time_ns(),
        }
        if ref is not None:
            header["ref"] = ref
        # Send the topic, the header and the payload as three frames.
        try:
            await self._node.publish(
                topic_name(self.robot_id, topic),
                json.dumps(header, separators=(",", ":")).encode("utf-8"),
                body,
            )
        except MessageTooLarge:
            # The node refused before it sent anything: give the number back. That is only
            # possible while no later publish has taken the next one.
            if self._sequence[topic] == seq:
                self._sequence[topic] -= 1
            raise
        # Count the message once the node has taken it.
        self.stats.sent[topic] += 1
        return seq

    def last_sequence(self, topic: Topic) -> int:
        """The number of the last message published on ``topic``, 0 before the first.

        ``publish`` numbers a message when it is called, and a node sends in the order of
        the calls. A message with a higher number therefore left later.
        """
        return self._sequence[topic]

    async def publish_status(self, **fields: Any) -> int:
        """Publish a status message now. ``fields`` override the periodic ones."""
        return await self.publish(Topic.STATUS, self._status_payload(fields))

    def _status_payload(self, extra: Mapping[str, Any]) -> dict[str, Any]:
        """Build a status body: entity and state, then the provider's fields, then ``extra``.

        The state starts as ``online``, each part overrides the one before, and ``hears`` always
        lists the peers alive now.
        """
        body: dict[str, Any] = {"entity": self.role.value, "state": STATE_ONLINE}
        if self._status_provider is not None:
            body.update(self._status_provider())
        body.update(extra)
        body["hears"] = sorted(peer.role.value for peer in self._peers.values() if peer.alive)
        return body

    # ------------------------------------------------------------------ receiving

    async def _on_frames(self, peer_id: str, name: str, header: bytes, payload: bytes) -> None:
        """Check one message that the node delivered, count and log it, update the sender's liveness
        and run the topic's handler. A goodbye marks the sender lost, and any other message marks it
        alive.
        """
        # A closed session ignores late messages.
        if self._closed:
            return
        # A message that breaks a rule is counted, logged and dropped. The link goes on.
        try:
            message = self._decode(peer_id, name, header, payload)
        except ProtocolError as exc:
            self.stats.dropped += 1
            self._logger.warning("dropped a frame from %s on %s: %s", peer_id, name, exc)
            return
        # Count the message, add any messages lost before it to the gaps, and log it.
        peer = self._peers[message.sender]
        self.stats.received[(message.sender, message.topic)] += 1
        self._track_sequence(peer, message)
        self._log_received(message)
        # A status whose state is ``offline`` is a goodbye, and it marks the sender lost. Any other
        # message shows that the sender is alive.
        goodbye = message.topic is Topic.STATUS and message.payload.get("state") == STATE_OFFLINE
        if goodbye:
            # A goodbye is the orderly end of a peer and no cause for alarm.
            self._mark_lost(peer, "said goodbye", logging.INFO)
        else:
            self._mark_alive(peer)
            # A status also tells which members the sender hears.
            if message.topic is Topic.STATUS:
                self._absorb_hears(peer, message.payload)
        # Run the topic's handler. One that raises is logged, so a bad message cannot stop the link.
        handler = self._handlers.get(message.topic)
        if handler is not None:
            try:
                result = handler(message)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                self._logger.exception("handler for %s failed", message.topic.value)
        # Check readiness again: this message may have made every peer alive and hearing this
        # member.
        self._update_ready()

    def _decode(self, peer_id: str, name: str, header: bytes, payload: bytes) -> MeshMessage:
        """Turn the frames into a ``MeshMessage``.

        Raise ``ProtocolError`` at the first rule they break.
        """
        # The link names the sender, which must be a member of this session.
        try:
            sender = Role(peer_id)
        except ValueError as exc:
            raise ProtocolError(f"unknown peer {peer_id!r}") from exc
        if sender not in self._peers:
            raise ProtocolError(f"{peer_id} is not a member of this session")
        # The topic must belong to this robot, and the matrix must let the sender publish it to this
        # member.
        robot_id, topic = parse_topic(name)
        if robot_id != self.robot_id:
            raise ProtocolError(f"topic belongs to robot {_shown(robot_id)}")
        if not can_receive(self.role, sender, topic):
            raise ProtocolError(
                f"{sender.value} may not publish {topic.value} to {self.role.value}"
            )
        # Read the envelope from the header frame.
        head = _json_object(header, "header")
        # The link identifies the sender (section 6.2). The header must agree with it.
        if head.get("sender") != peer_id:
            raise ProtocolError(f"header names sender {_shown(head.get('sender'))}")
        if head.get("session") != self.session_id:
            raise ProtocolError("frame belongs to another session")
        # ``seq`` and ``ts_ns`` must be integers, and so must ``ref`` when present.
        seq, ts_ns, ref = head.get("seq"), head.get("ts_ns"), head.get("ref")
        if not _is_int(seq) or not _is_int(ts_ns) or (ref is not None and not _is_int(ref)):
            raise ProtocolError("header has malformed seq, ts_ns or ref")
        # Build the message. The payload must be a JSON object too.
        return MeshMessage(
            topic=topic,
            topic_name=name,
            sender=sender,
            seq=seq,
            ts_ns=ts_ns,
            payload=_json_object(payload, "payload"),
            ref=ref,
        )

    def _track_sequence(self, peer: _Peer, message: MeshMessage) -> None:
        """Add any hole in ``peer``'s sequence numbers on this topic to ``stats.gaps``.

        Then remember this message's number.
        """
        previous = peer.last_seq.get(message.topic)
        if previous is not None and message.seq > previous + 1:
            self.stats.gaps[(peer.role, message.topic)] += message.seq - previous - 1
        peer.last_seq[message.topic] = message.seq

    def _log_received(self, message: MeshMessage) -> None:
        """Log one line for a received message, at INFO.

        Plain heartbeats go to DEBUG in quiet mode.
        """
        payload = message.payload
        # A plain heartbeat is a status with no event, no note and no goodbye.
        heartbeat = (
            message.topic is Topic.STATUS
            and "event" not in payload
            and "note" not in payload
            and payload.get("state") != STATE_OFFLINE
        )
        # Quiet mode moves only the plain heartbeats to DEBUG.
        log = self._logger.debug if (heartbeat and self._quiet_heartbeats) else self._logger.info
        # One line per message: topic, sender, sequence number and the payload as JSON.
        log(
            "RECV %s from=%s seq=%d %s",
            message.topic_name,
            message.sender.value,
            message.seq,
            json.dumps(payload),
        )

    def _absorb_hears(self, peer: _Peer, payload: Mapping[str, Any]) -> None:
        """Remember which members ``peer`` says it hears.

        Entries that are not strings are skipped, and a missing or malformed list means nobody.
        """
        hears = payload.get("hears")
        listed = (
            frozenset(h for h in hears if isinstance(h, str))
            if isinstance(hears, list)
            else frozenset()
        )
        if listed != peer.hears:
            peer.hears = listed

    def _mark_alive(self, peer: _Peer) -> None:
        """Record that ``peer`` was just heard.

        A change to alive wakes the heartbeat loop, and a return after a loss runs the recovered
        handlers.
        """
        peer.last_seen = self._clock()
        if peer.alive:
            return
        peer.alive = True
        self._kick.set()  # our "hears" list changed: tell the mesh now
        if peer.was_lost:
            peer.was_lost = False
            self._logger.info("peer %s is back", peer.role.value)
            self._notify(self._recovered_handlers, peer.role)

    def _mark_lost(self, peer: _Peer, why: str, level: int = logging.WARNING) -> None:
        """Mark a live ``peer`` lost, wake the heartbeat loop and run the lost handlers.

        Its ``hears`` list is cleared.
        """
        if not peer.alive:
            return
        peer.alive = False
        peer.was_lost = True
        peer.hears = frozenset()
        self._kick.set()
        self._logger.log(level, "peer %s lost: %s", peer.role.value, why)
        self._notify(self._lost_handlers, peer.role)

    def _notify(self, handlers: list[PeerHandler], role: Role) -> None:
        """Call each handler with ``role``. One that raises is logged, and the rest still run."""
        for handler in handlers:
            try:
                handler(role)
            except Exception:
                self._logger.exception("peer handler failed for %s", role.value)

    def _update_ready(self) -> None:
        """Set ``ready`` once every peer is alive and lists this member in ``hears``.

        It logs that moment and stays set after it.
        """
        if self._ready.is_set():
            return
        me = self.role.value
        if all(peer.alive and me in peer.hears for peer in self._peers.values()):
            self._ready.set()
            self._logger.info(
                "mesh ready: links to and from %s verified",
                ", ".join(sorted(peer.role.value for peer in self._peers.values())),
            )

    # ------------------------------------------------------------------ background loops

    async def _heartbeat_loop(self) -> None:
        """Publish status heartbeats until the session closes.

        They go out every ``handshake_interval`` until the mesh is ready, then every
        ``status_interval``. A change in the peers heard sends one at once.
        """
        # The loop also ends on the closed flag, so it does not depend on the cancellation
        # alone (see ``common.tasks.wait_for``).
        while not self._closed:
            self._kick.clear()
            try:
                await self.publish_status()
            except MeshError as exc:
                self._logger.debug("status heartbeat skipped: %s", exc)
            timings = self.timings
            interval = timings.status_interval if self.ready else timings.handshake_interval
            # Wake early when the set of peers we hear changes.
            with contextlib.suppress(asyncio.TimeoutError):
                await wait_for(self._kick.wait(), interval)

    async def _liveness_loop(self) -> None:
        """Run ``check_liveness`` on a steady tick until the task is cancelled.

        The tick is a quarter of ``peer_timeout``, kept between 0.01 s and 0.25 s.
        """
        # The loop ends when its task is cancelled. Its only wait is asyncio.sleep, which
        # never loses a cancellation, and ``_shut_down`` cancels the task right after it sets
        # the closed flag, so a check of the flag here would never see it set.
        interval = max(min(self.timings.peer_timeout / 4, 0.25), 0.01)
        while True:
            await asyncio.sleep(interval)
            self.check_liveness()


def _is_int(value: object) -> bool:
    """True for an int. A bool is refused, though Python counts it as one."""
    return isinstance(value, int) and not isinstance(value, bool)


def _json_object(raw: bytes, what: str) -> dict[str, Any]:
    """Parse ``raw`` as a JSON object at most ``MAX_JSON_DEPTH`` levels deep.

    Raise ``ProtocolError`` that names ``what`` otherwise.
    """
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError, RecursionError) as exc:
        raise ProtocolError(f"{what} is not valid JSON") from exc
    if json_depth(value) > MAX_JSON_DEPTH:
        # The control plane's rule, so that no platform's parser limit decides.
        raise ProtocolError(f"{what} nests deeper than {MAX_JSON_DEPTH} levels")
    if not isinstance(value, dict):
        raise ProtocolError(f"{what} must be a JSON object")
    return value
