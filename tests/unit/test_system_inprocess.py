"""The whole system in one process: real cloud service, Robot, User and Player objects.

Only the wires are replaced (in memory control channels and pub/sub transport), so these
tests exercise every line of session logic and stay fast and deterministic. The same
scenarios run over real sockets and processes in ``tests/integration``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator

import pytest

from common import teleop
from common.control import Connector, ControlChannel
from common.errors import CloudError, ErrorCode
from common.protocol import SessionActive, SessionClosed
from common.topics import Role
from robot.agent import RobotAgent
from robot.config import BackoffPolicy, RobotConfig
from robot.jetbot import FakeJetBot
from tests.helpers import ROBOT_ID, eventually
from tests.system import InProcessCloud, StallingChannel, fast_cloud_config
from user.client import UserClient
from user.config import UserConfig
from user.session import (
    CANCEL_COMMAND_REJECTED,
    EVENT_MOTION_CANCELLED,
    SessionEvent,
    SessionNotReady,
)

WAIT = 3.0
# How long the cloud service waits for a send that a test holds back, before it gives up.
EXPIRES = 0.3


class Deployment:
    """One cloud service plus helpers that start robots and users against it."""

    def __init__(self, cloud: InProcessCloud) -> None:
        """Hold the cloud service and the robots, drivers and users that start against it, so
        ``close`` can stop them all.
        """
        self.cloud = cloud
        self.robots: dict[str, RobotAgent] = {}
        self.drivers: dict[str, FakeJetBot] = {}
        self.users: list[UserClient] = []
        self._runs: list[asyncio.Task[None]] = []

    async def robot(
        self, robot_id: str = ROBOT_ID, *, connect: Connector | None = None
    ) -> RobotAgent:
        """Start a Robot agent against the cloud service and return it once it is registered.

        ``connect`` replaces the way the robot reaches the cloud service.
        """
        # Use short timers, so the tests run fast.
        config = RobotConfig(
            robot_id,
            sensor_interval=0.05,
            watchdog_tick=0.005,
            backoff=BackoffPolicy(initial=0.01, maximum=0.05, jitter=0),
        )
        # Build the robot on a fake motor driver and the in memory data plane.
        driver = FakeJetBot()
        agent = RobotAgent(
            config,
            transport=self.cloud.network.transport(),
            connect=connect or self.cloud.connect,
            driver=driver,
        )
        # Keep the robot and its driver, run the agent as a background task and wait for its
        # registration.
        self.robots[robot_id], self.drivers[robot_id] = agent, driver
        self._runs.append(asyncio.create_task(agent.run(), name=f"robot-{robot_id}"))
        await agent.wait_registered(WAIT)
        return agent

    async def user(self, user_id: str = "alice") -> UserClient:
        """Start a User client against the cloud service and return it once it has introduced
        itself.
        """
        config = UserConfig(
            user_id=user_id, request_timeout=WAIT, connect_timeout=WAIT, arm_wait_timeout=WAIT
        )
        client = UserClient(
            config, transport=self.cloud.network.transport(), connect=self.cloud.connect
        )
        self.users.append(client)
        await client.start()
        return client

    async def close(self) -> None:
        """Close every user and robot, wait for the robot tasks
        to end and close the motor drivers.
        """
        for client in self.users:
            await client.close()
        for agent in self.robots.values():
            await agent.close()
        await asyncio.gather(*self._runs, return_exceptions=True)
        for driver in self.drivers.values():
            driver.close()


@pytest.fixture
async def deployment() -> AsyncIterator[Deployment]:
    """A cloud service in the test process with a ``Deployment`` to start robots and users against
    it. Everything is closed when the test ends.
    """
    async with InProcessCloud() as cloud:
        deployment = Deployment(cloud)
        try:
            yield deployment
        finally:
            await deployment.close()


@pytest.fixture
async def impatient() -> AsyncIterator[Deployment]:
    """A deployment whose cloud service gives up on a send to a member after ``EXPIRES``."""
    async with InProcessCloud(fast_cloud_config(member_send_timeout=EXPIRES)) as cloud:
        deployment = Deployment(cloud)
        try:
            yield deployment
        finally:
            await deployment.close()


def stalling_links(cloud: InProcessCloud, links: list[StallingChannel]) -> Connector:
    """A connector to ``cloud`` that adds the cloud's end of each new link to ``links``.

    The test holds back a type of message on a link by setting ``hold_on`` on that end.
    """

    async def connect() -> ControlChannel:
        """Open a new in memory link.

        The client end goes to the caller, and the cloud service's end is served and recorded in
        ``links``.
        """
        client, server_end = StallingChannel.pair("client", "cloud")
        links.append(server_end)
        cloud.serve(server_end)
        return client

    return connect


def last(driver: FakeJetBot) -> str | None:
    """Name of the last call the driver received, if any."""
    return driver.history[-1][0] if driver.history else None


def received(caplog: pytest.LogCaptureFixture, entity: str, fragment: str) -> list[str]:
    """Lines an entity printed for received data that contain ``fragment``."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name.startswith(entity)
        and record.getMessage().startswith("RECV")
        and fragment in record.getMessage()
    ]


async def test_an_honest_setup_never_sends_a_report_out_of_order(
    deployment: Deployment, caplog: pytest.LogCaptureFixture
) -> None:
    """A well behaved setup never makes the cloud service ignore a report as out of order, also for
    the Player, which is offered the session first and told its peers later.
    """
    await deployment.robot()
    user = await deployment.user()
    session = await user.connect_robot(ROBOT_ID)
    assert session.active  # the Player included, which is offered first and told its peers later
    ignored = [
        record.getMessage()
        for record in caplog.records
        if record.name == "cloud.sessions" and "ignoring" in record.getMessage()
    ]
    assert ignored == []


async def test_the_demo_scenario_of_the_brief(
    deployment: Deployment, caplog: pytest.LogCaptureFixture
) -> None:
    """The whole demo in one process.

    A user lists the robots and connects to one, the three programs exchange sensor data, a note and
    commands, and the user disconnects.
    """
    # Capture the INFO lines, where each program prints the data it receives. Then start one robot
    # and one user.
    caplog.set_level(logging.INFO)
    await deployment.robot()
    user = await deployment.user()

    # Requirement 3: the user lists robots and connects to one.
    listed = await user.list_robots()
    assert [(r.robot_id, r.status, r.busy) for r in listed] == [(ROBOT_ID, "online", False)]
    session = await user.connect_robot(ROBOT_ID)
    assert session.active
    assert [(r.busy, r.operator) for r in await user.list_robots()] == [(True, "alice")]

    # Requirement 5: the triangle. Every one of the six directed links carries traffic.
    await eventually(lambda: all(session.links().values()), what=f"links {session.links()}")

    # Robot publishes {"state": 25.5}. Player and User receive it.
    sensor = f"robot/{ROBOT_ID}/sensor from=robot"
    await eventually(lambda: bool(received(caplog, "user:", sensor)), what="sensor at user")
    await eventually(lambda: bool(received(caplog, "player:", sensor)), what="sensor at player")
    assert received(caplog, "user:", sensor)[0].endswith('{"state": 25.5}')

    # Player classifies the reading and publishes the result. User receives it.
    processed = f"robot/{ROBOT_ID}/processed from=player"
    await eventually(lambda: bool(received(caplog, "user:", processed)), what="processed")
    assert received(caplog, "user:", processed)[0].endswith('{"state": 25.5, "status": "normal"}')

    # User sends a note on the status topic. The Player receives it.
    await session.say("hello player")
    await eventually(
        lambda: bool(received(caplog, "player:", '"note": "hello player"')), what="note"
    )

    # User publishes commands. The Robot executes them through the JetBot style API.
    driver = deployment.drivers[ROBOT_ID]
    await session.drive(teleop.FORWARD)
    await eventually(lambda: last(driver) == teleop.FORWARD, what="forward")
    assert received(caplog, "robot:", '"command": "forward"')
    assert await session.stop()
    assert driver.history[-1] == (teleop.STOP, 0.0, 0.0)
    assert received(caplog, "robot:", '{"command": "stop"}')

    # Disconnect: the robot is free again and the Player is gone.
    await user.disconnect()
    assert session.closed
    await eventually(lambda: deployment.cloud.launcher.running == 0, what="player stopped")
    assert [(r.busy, r.operator) for r in await user.list_robots()] == [(False, None)]


async def test_connect_to_an_unknown_robot_is_refused(deployment: Deployment) -> None:
    """Connecting to a robot that is unknown fails with ``ROBOT_NOT_FOUND``, and no Player is
    started.
    """
    user = await deployment.user()
    with pytest.raises(CloudError) as error:
        await user.connect_robot("no-such-robot")
    assert error.value.code == ErrorCode.ROBOT_NOT_FOUND.value
    assert deployment.cloud.launcher.specs == []  # no Player was started for nothing


async def test_a_second_user_cannot_take_a_busy_robot(deployment: Deployment) -> None:
    """A second user cannot take a robot that is busy and gets ``ROBOT_BUSY``.

    After the first user disconnects, the second one can connect.
    """
    await deployment.robot()
    alice, bob = await deployment.user("alice"), await deployment.user("bob")
    await alice.connect_robot(ROBOT_ID)
    with pytest.raises(CloudError) as error:
        await bob.connect_robot(ROBOT_ID)
    assert error.value.code == ErrorCode.ROBOT_BUSY.value
    await alice.disconnect()
    session = await bob.connect_robot(ROBOT_ID)  # free again after the first session
    assert session.active


async def test_player_spawn_failure_reaches_the_user_and_frees_the_robot(
    deployment: Deployment,
) -> None:
    """When the Player cannot be started, the user gets ``PLAYER_SPAWN_FAILED`` and the robot is
    free for the next attempt.
    """
    await deployment.robot()
    user = await deployment.user()
    deployment.cloud.launcher.fail_to_start = True
    with pytest.raises(CloudError) as error:
        await user.connect_robot(ROBOT_ID)
    assert error.value.code == ErrorCode.PLAYER_SPAWN_FAILED.value
    assert [(r.status, r.busy) for r in await user.list_robots()] == [("online", False)]
    deployment.cloud.launcher.fail_to_start = False
    assert (await user.connect_robot(ROBOT_ID)).active  # the next attempt works


async def test_two_sessions_run_side_by_side_without_crosstalk(
    deployment: Deployment, caplog: pytest.LogCaptureFixture
) -> None:
    """Two sessions on two robots run side by side, and no command or sensor reading crosses from
    one to the other.
    """
    # Capture the INFO lines of received data, and start two robots and two users.
    caplog.set_level(logging.INFO)
    await deployment.robot("jetbot-01")
    await deployment.robot("jetbot-02")
    alice, bob = await deployment.user("alice"), await deployment.user("bob")
    # Connect each user to its own robot at the same time.
    first, second = await asyncio.gather(
        alice.connect_robot("jetbot-01"), bob.connect_robot("jetbot-02")
    )
    # Drive the first robot forward and the second one left, and wait until each driver has its
    # command.
    await first.drive(teleop.FORWARD)
    await second.drive(teleop.LEFT)
    one, two = deployment.drivers["jetbot-01"], deployment.drivers["jetbot-02"]
    await eventually(lambda: last(one) == teleop.FORWARD, what="robot 1 forward")
    await eventually(lambda: last(two) == teleop.LEFT, what="robot 2 left")
    # Check that no command crossed to the other robot, that each session has a Player of its own
    # and that no sensor data crossed to the other user.
    assert all(entry[0] != teleop.LEFT for entry in one.history)
    assert all(entry[0] != teleop.FORWARD for entry in two.history)
    assert deployment.cloud.launcher.running == 2  # one Player per session
    assert not received(caplog, "user:alice", "robot/jetbot-02/")
    assert not received(caplog, "user:bob", "robot/jetbot-01/")


async def test_user_vanishing_stops_the_robot_and_frees_it(deployment: Deployment) -> None:
    """When the user's control link drops without a goodbye, the robot stops and disarms, the Player
    stops and the robot is free again.
    """
    # Connect a user to a robot and drive forward.
    agent = await deployment.robot()
    user = await deployment.user()
    session = await user.connect_robot(ROBOT_ID)
    await session.drive(teleop.FORWARD)
    driver = deployment.drivers[ROBOT_ID]
    await eventually(lambda: last(driver) == teleop.FORWARD, what="forward")

    # The user process dies: no disconnect, no goodbye, the control link just drops.
    control = user._control
    assert control is not None
    await control.close()

    # The robot stops its motors and disarms, the Player stops and the cloud service frees the
    # robot.
    await eventually(lambda: last(driver) == teleop.STOP, what="motors stopped")
    await eventually(lambda: not agent.guard.snapshot().armed, what="robot disarmed")
    await eventually(lambda: deployment.cloud.launcher.running == 0, what="player stopped")
    record = deployment.cloud.server.registry.get(ROBOT_ID)
    assert record is not None
    assert record.session_id is None


async def test_robot_vanishing_ends_the_session_for_the_user(deployment: Deployment) -> None:
    """When the robot goes away, the session ends for the user, its Player stops, a later drive is
    refused and the robot is listed as offline.
    """
    agent = await deployment.robot()
    user = await deployment.user()
    session = await user.connect_robot(ROBOT_ID)
    await agent.close()
    assert await asyncio.wait_for(session.wait_closed(), WAIT)
    await eventually(lambda: deployment.cloud.launcher.running == 0, what="player stopped")
    with pytest.raises(SessionNotReady):
        await session.drive(teleop.FORWARD)
    listed = await user.list_robots()
    assert [(r.robot_id, r.status, r.busy) for r in listed] == [(ROBOT_ID, "offline", False)]


async def test_player_crash_ends_the_session_and_stops_the_robot(deployment: Deployment) -> None:
    """When the Player process crashes, the session closes with the reason ``player_exited`` and the
    robot stops its motors. The robot stays registered.
    """
    # Connect a user to a robot and drive forward.
    agent = await deployment.robot()
    user = await deployment.user()
    session = await user.connect_robot(ROBOT_ID)
    await session.drive(teleop.FORWARD)
    driver = deployment.drivers[ROBOT_ID]
    await eventually(lambda: last(driver) == teleop.FORWARD, what="forward")

    # Kill the Player process of the session.
    deployment.cloud.launcher.handles[0].kill()

    # The user hears that the session closed because the Player exited, and the robot stops and
    # disarms.
    assert await asyncio.wait_for(session.wait_closed(), WAIT) == "player_exited"
    await eventually(lambda: last(driver) == teleop.STOP, what="motors stopped")
    assert not agent.guard.snapshot().armed
    # The robot stayed registered, so a new session can start right away.
    assert (await user.connect_robot(ROBOT_ID)).active


async def test_cloud_shutdown_stops_players_and_leaves_robots_safe(
    deployment: Deployment,
) -> None:
    """When the cloud service shuts down, it stops its Players, the session closes with
    ``server_shutdown`` and the robot stops its motors.
    """
    # Connect a user to a robot and drive forward.
    agent = await deployment.robot()
    user = await deployment.user()
    session = await user.connect_robot(ROBOT_ID)
    await session.drive(teleop.FORWARD)
    driver = deployment.drivers[ROBOT_ID]
    await eventually(lambda: last(driver) == teleop.FORWARD, what="forward")

    # Shut the cloud service down while the robot moves.
    await deployment.cloud.server.close()

    # The Player is gone, the user hears the shutdown, and the robot stops and disarms.
    assert deployment.cloud.launcher.running == 0
    assert await asyncio.wait_for(session.wait_closed(), WAIT) == "server_shutdown"
    await eventually(lambda: last(driver) == teleop.STOP, what="motors stopped")
    assert not agent.guard.snapshot().armed


async def test_the_renewals_of_a_lost_command_start_no_motion_once_the_link_returns() -> None:
    """The renewals of a motion command that was lost in a short outage start no motion when the
    link returns. The robot refuses them, and the user's motion is cancelled.
    """
    # The outage is much shorter than the peer timeout, so the robot never notices it and
    # keeps its epoch. Only the renewal flag tells it that the motion never started.
    async with InProcessCloud(fast_cloud_config(command_ttl=0.3)) as cloud:
        deployment = Deployment(cloud)
        try:
            # Connect a user to a robot and wait until all six links of the triangle work.
            await deployment.robot()
            user = await deployment.user()
            session = await user.connect_robot(ROBOT_ID)
            await eventually(lambda: all(session.links().values()), what="all six links")
            # Listen to the events of the session, and find the user's and the robot's endpoints,
            # between which the commands travel.
            events: list[SessionEvent] = []
            session.add_listener(events.append)
            members = cloud.server.sessions.get(session.session_id).members
            path = (members[Role.USER].endpoint, members[Role.ROBOT].endpoint)

            # Block the path between the user and the robot while a forward command goes out, then
            # open it again.
            cloud.network.block(*path)
            await session.drive(teleop.FORWARD)  # it goes out, and it is lost
            await asyncio.sleep(0.25)  # the renewals of two intervals are lost as well
            cloud.network.unblock(*path)

            # The robot refuses a renewal for a command it never ran. The user's motion is
            # cancelled, and the robot never moved.
            await eventually(lambda: session.intent is None, what="the refusal of a renewal")
            cancelled = [(e.reason, e.detail) for e in events if e.kind == EVENT_MOTION_CANCELLED]
            assert cancelled == [(CANCEL_COMMAND_REJECTED, teleop.REJECT_NOT_RUNNING)]
            history = deployment.drivers[ROBOT_ID].history
            assert all(call[0] != teleop.FORWARD for call in history)
        finally:
            await deployment.close()


async def test_a_connect_fails_when_the_robot_is_not_told_it_is_active_and_a_retry_works(
    impatient: Deployment,
) -> None:
    """When the robot never hears that its session is active, the connect fails with
    ``PEER_SETUP_FAILED``. A retry works on the same link.
    """
    # Connect the robot through a link that the test can hold back, and start a user.
    cloud = impatient.cloud
    links: list[StallingChannel] = []
    agent = await impatient.robot(connect=stalling_links(cloud, links))
    user = await impatient.user()
    # Hold back the activation notice on the robot's link. The cloud service gives up waiting and
    # fails the connect.
    links[0].hold_on = SessionActive
    with pytest.raises(CloudError) as error:
        await user.connect_robot(ROBOT_ID)
    assert error.value.code == ErrorCode.PEER_SETUP_FAILED.value

    # The robot was told that the session closed, so it takes the next one on the same link.
    links[0].hold_on = None
    session = await user.connect_robot(ROBOT_ID)
    assert session.active
    # The robot armed, it kept its first link, and only the new Player runs.
    await eventually(lambda: agent.guard.snapshot().armed, what="robot armed")
    assert len(links) == 1
    await eventually(lambda: cloud.launcher.running == 1, what="only the new player runs")


async def test_a_robot_that_misses_session_closed_registers_again_and_can_be_connected(
    impatient: Deployment,
) -> None:
    """A robot that misses the ``SessionClosed`` notice loses its link, registers again on a new
    link and can be connected again.
    """
    # Connect the robot through links that the test can hold back, and open a session.
    cloud = impatient.cloud
    links: list[StallingChannel] = []
    agent = await impatient.robot(connect=stalling_links(cloud, links))
    user = await impatient.user()
    await user.connect_robot(ROBOT_ID)
    # Hold back the closing notice on the robot's link, then disconnect the user.
    links[0].hold_on = SessionClosed
    assert await user.disconnect()

    # The cloud service closes the link that missed the notice. The robot leaves the old
    # session, releases its mesh node and registers again on a new link.
    await eventually(lambda: len(links) == 2 and agent.registered, what="registered again")
    assert links[0].closed
    await eventually(lambda: cloud.network.node_count == 0, what="every mesh node released")
    await eventually(lambda: cloud.launcher.running == 0, what="the old player stopped")

    # Connect again. The session works on the new link, with three mesh nodes and a second Player.
    session = await user.connect_robot(ROBOT_ID)
    assert session.active
    assert cloud.network.node_count == 3
    assert (cloud.launcher.running, len(cloud.launcher.handles)) == (1, 2)
