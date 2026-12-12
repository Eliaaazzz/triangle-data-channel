"""The test harness itself: it must drive any member through a full session."""

from __future__ import annotations

import asyncio
import threading

import pytest

from common.errors import ChannelClosed, ControlConnectError
from common.participant import MeshParticipant
from common.protocol import Heartbeat, Hello, Message, PlayerHello, Register
from common.topics import Role, Topic
from tests.harness import MemberHarness
from tests.helpers import eventually, worker_threads


class MinimalEntity:
    """The least an entity does: announce a key, then follow the session handshake."""

    def __init__(self, harness: MemberHarness, role: Role) -> None:
        """Create the key of the entity and start its run as a background task."""
        self.harness = harness
        self.role = role
        self.identity = harness.transport.new_identity()
        self.participant: MeshParticipant | None = None
        self.task = asyncio.create_task(self._run())

    def _announcement(self) -> Message:
        """The first control message the entity sends: ``register``, ``hello`` or ``player_hello``,
        depending on its role.
        """
        key = self.identity.public_key
        if self.role is Role.ROBOT:
            return Register(robot_id=self.harness.robot_id, instance_id="i", public_key=key)
        if self.role is Role.USER:
            return Hello(user_id="alice", public_key=key)
        return PlayerHello(session_id="s", token="t", public_key=key)

    async def _run(self) -> None:
        """Connect to the harness, announce the entity, then pass every control message to the
        participant until the connection closes.
        """
        # Open the control connection and build the participant that follows the session handshake.
        channel = await self.harness.connect()
        self.participant = MeshParticipant(
            role=self.role,
            label="entity",
            identity=self.identity,
            transport=self.harness.transport,
            send=channel.send,
        )
        # Announce the entity and send its first heartbeat, as a real entity does.
        await channel.send(self._announcement())
        await channel.send(Heartbeat(seq=1))
        # Hand every control message to the participant until the cloud side closes, then close the
        # participant.
        try:
            while True:
                await self.participant.handle(await channel.receive())
        except ChannelClosed:
            await self.participant.close()


@pytest.mark.parametrize("role", list(Role))
async def test_harness_brings_any_member_to_an_active_session(role: Role) -> None:
    """The harness brings a member of any role to an active session with the two other members, and
    ends it cleanly with every node released.
    """
    # Start the entity and read the announcement it sends first.
    harness = MemberHarness(role)
    entity = MinimalEntity(harness, role)
    cloud = await harness.accept()
    announcement = await cloud.expect(Message)
    # Run the session handshake the way the cloud service would.
    session = await harness.open_session(cloud, public_key=announcement.public_key)

    # The entity is active, its heartbeat reached the cloud end, and the harness plays the two other
    # members.
    assert entity.participant is not None
    await eventually(lambda: entity.participant.active)
    assert cloud.heartbeats == [Heartbeat(seq=1)]
    assert set(session.peers) == set(Role) - {role}
    assert harness.network.node_count == 3

    # A status that the entity publishes reaches both played members.
    mesh = entity.participant.session
    assert mesh is not None
    await mesh.publish_status(note="from the entity")
    for inbox in session.inbox.values():
        await eventually(lambda inbox=inbox: [e["note"] for e in inbox.events(role)] != [])

    # End the session and check that every node is released.
    await harness.close_session(cloud, session)
    await eventually(lambda: entity.participant.session is None)
    await harness.close()
    await asyncio.wait_for(entity.task, 2.0)
    assert harness.network.node_count == 0


async def test_harness_can_leave_a_session_unactivated() -> None:
    """With ``activate=False`` the session handshake completes and the entity never gets
    ``session_active``, so it stays inactive.
    """
    harness = MemberHarness(Role.ROBOT)
    entity = MinimalEntity(harness, Role.ROBOT)
    cloud = await harness.accept()
    register = await cloud.expect(Register)
    session = await harness.open_session(cloud, public_key=register.public_key, activate=False)
    assert entity.participant is not None
    await asyncio.sleep(0.05)
    assert not entity.participant.active
    assert session.user.ready
    await session.user.publish(Topic.COMMAND, {"command": "stop"})
    await harness.close()
    await asyncio.wait_for(entity.task, 2.0)


async def test_harness_can_refuse_connections() -> None:
    """The harness can refuse connections, counts every attempt, and accepts connections again when
    told to.
    """
    harness = MemberHarness(Role.ROBOT)
    harness.refuse_connections = True
    with pytest.raises(ControlConnectError):
        await harness.connect()
    assert harness.connect_attempts == 1
    harness.refuse_connections = False
    channel = await harness.connect()
    cloud = await harness.accept()
    await cloud.close()
    with pytest.raises(ChannelClosed):
        await channel.receive()
    await harness.close()


async def test_unacknowledged_heartbeats_are_recorded() -> None:
    """With ``ack_heartbeats`` off, the cloud end records the heartbeats and sends no
    acknowledgement.
    """
    harness = MemberHarness(Role.ROBOT)
    channel = await harness.connect()
    cloud = await harness.accept()
    cloud.ack_heartbeats = False
    await channel.send(Heartbeat(seq=1))
    await eventually(lambda: cloud.heartbeats == [Heartbeat(seq=1)])
    await asyncio.sleep(0.02)
    assert channel._inbox.empty()
    await harness.close()


def test_a_second_thread_with_a_known_name_counts_as_a_leak() -> None:
    """A second thread with the name of one already running shows up as a leak in
    ``worker_threads``.
    """
    release = threading.Event()
    twins = [threading.Thread(target=release.wait, name="leak-check-twin") for _ in range(2)]
    twins[0].start()
    try:
        baseline = worker_threads()
        twins[1].start()
        assert not worker_threads() <= baseline  # the leak checks compare like this
    finally:
        release.set()
        for thread in twins:
            if thread.ident is not None:  # started
                thread.join(5.0)
