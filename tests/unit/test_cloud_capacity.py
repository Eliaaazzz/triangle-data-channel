"""How many robots, users and Players the cloud service serves at once.

``max_connections`` counts robots and users once they have introduced themselves. A Player is
bounded by its session, so ``max_sessions`` counts Players. Before its introduction nobody knows
who a connection is: up to ``max_connections + max_sessions`` of them wait for theirs.
"""

from __future__ import annotations

from cloud_service.server import CLOSE_TRY_LATER
from common.errors import ErrorCode
from common.protocol import ConnectRobot, Hello, Register, SessionOffer, Welcome
from tests.helpers import ROBOT_ID, eventually
from tests.system import (
    ROBOT_KEY,
    USER_KEY,
    InProcessCloud,
    fast_cloud_config,
    scripted_robot,
    scripted_user,
)
from tests.unit.test_cloud_server import GatedCloseChannel, listed, refused

# Scripted robots send no heartbeats, so these tests use a timeout they never reach.
PATIENT = {"heartbeat_timeout": 30.0}


async def test_a_player_is_admitted_while_robots_and_users_fill_every_connection() -> None:
    """A Player gets in even when robots and users fill every connection, because Players count
    against ``max_sessions``.
    """
    async with InProcessCloud(fast_cloud_config(max_connections=2, max_sessions=4)) as cloud:
        robot = await scripted_robot(cloud)
        user = await scripted_user(cloud)
        await user.send(ConnectRobot(req_id="connect-1", robot_id=ROBOT_ID))
        # The offer names the Player's endpoint: the Player joined and started its node.
        offer = await user.expect(SessionOffer)
        assert offer.peers["player"].endpoint is not None
        await robot.expect(SessionOffer)


async def test_robots_and_users_beyond_the_limit_are_told_to_try_later() -> None:
    """A robot or a user that arrives when ``max_connections`` is reached gets a capacity error and
    a close that asks it to try later. Closing a connection frees a slot.
    """
    async with InProcessCloud(fast_cloud_config(max_connections=2, **PATIENT)) as cloud:
        # Fill both connection slots with a robot and a user.
        await scripted_robot(cloud)
        user = await scripted_user(cloud)
        # Try a new user and then a new robot while the cloud service is full.
        for introduction in (
            Hello(user_id="bob", public_key=USER_KEY),
            Register(robot_id="jetbot-02", instance_id="i-2", public_key=ROBOT_KEY),
        ):
            # Give each newcomer its own channel pair, which records how it is closed, and let a
            # close finish at once.
            client, server_end = GatedCloseChannel.pair("client", "cloud")
            client.close_gate.set()
            server_end.close_gate.set()
            extra = await cloud.scripted_on(client, server_end)
            # Introduce the newcomer. It gets a capacity error and is closed with the code that asks
            # it to try later.
            await extra.send(introduction)
            await refused(extra, ErrorCode.CAPACITY_EXCEEDED)
            assert server_end.close_calls == [(CLOSE_TRY_LATER, "CAPACITY_EXCEEDED")]
        # The refused robot is missing from the directory.
        assert await listed(user) == [(ROBOT_ID, "online", False)]  # jetbot-02 is not listed
        # Closing the user frees one slot, so a new user can join.
        await user.close()
        await eventually(lambda: cloud.server.connection_count == 1, what="slot freed")
        await scripted_user(cloud, "bob")  # the freed slot is usable


async def test_connections_wait_for_their_introduction_up_to_both_limits_together() -> None:
    """Up to ``max_connections`` plus ``max_sessions`` connections may wait for their introduction.

    The next one is refused, and those already waiting stay connected and can still introduce
    themselves.
    """
    config = fast_cloud_config(max_connections=2, max_sessions=1, **PATIENT)
    async with InProcessCloud(config) as cloud:
        waiting = [await cloud.scripted() for _ in range(3)]
        await eventually(lambda: cloud.server.connection_count == 3, what="three waiting")
        extra = await cloud.scripted()
        await refused(extra, ErrorCode.CAPACITY_EXCEEDED)
        assert not any(peer.closed.is_set() for peer in waiting)
        await waiting[0].send(Hello(user_id="alice", public_key=USER_KEY))
        await waiting[0].expect(Welcome)
