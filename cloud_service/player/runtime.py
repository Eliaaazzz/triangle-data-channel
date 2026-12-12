"""Player runtime: join one session's mesh, classify sensor data, leave when it ends.

The Player is a control plane client like the Robot and the User. It dials back to the Cloud
Service, proves which session it belongs to with a one time token, and then follows the same
handshake as everybody else (``common.participant``).

Reference: docs/DESIGN.md sections 3.2 and 4.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass, field

from cloud_service.player import PLAYER_SESSION_ENV
from cloud_service.player.processing import (
    DEFAULT_CRITICAL_THRESHOLD,
    DEFAULT_WARNING_THRESHOLD,
    Thresholds,
    process,
)
from common.auth import PLAYER_TOKEN_ENV
from common.config import ClientNetworkConfig, env_bool, env_float
from common.control import Connector, ControlChannel
from common.errors import (
    ChannelClosed,
    ConfigError,
    ControlConnectError,
    MessageTooLarge,
    ProtocolError,
)
from common.logging_utils import entity_logger
from common.mesh import MeshMessage, MeshSession
from common.participant import MeshParticipant
from common.protocol import Error, Message, PlayerHello, SessionOffer
from common.pubsub.base import Transport
from common.tasks import Teardown
from common.topics import Role, Topic

EXIT_OK = 0
EXIT_CONFIG = 2
# The control connection could not be opened, or closed before the session ended.
EXIT_CONTROL_LOST = 3
# The Cloud Service answered with an error, for example an invalid token.
EXIT_REJECTED = 4


async def _close_if_opened(connecting: asyncio.Future[ControlChannel]) -> None:
    """Close the channel that ``connecting`` opened. Nothing to do if it opened none."""
    if connecting.done() and not connecting.cancelled() and connecting.exception() is None:
        await connecting.result().close()


@dataclass(frozen=True)
class PlayerConfig:
    """Settings of one Player process, read from the environment that the Cloud Service prepares."""

    session_id: str
    token: str = field(repr=False)
    network: ClientNetworkConfig = field(default_factory=ClientNetworkConfig)
    thresholds: Thresholds = field(default_factory=Thresholds)
    quiet_heartbeats: bool = False

    def __post_init__(self) -> None:
        """Raise ``ConfigError`` for settings a Player cannot run with.

        It needs a session id and a token, and refuses ws:// to another machine unless
        ``allow_insecure`` is set.
        """
        if not self.session_id or not self.token:
            raise ConfigError(
                "a Player is started by the Cloud Service, which sets "
                f"{PLAYER_SESSION_ENV} and {PLAYER_TOKEN_ENV}"
            )
        # The Cloud Service checks the same rule before it starts a Player. This second
        # check holds when a Player is started by anything else.
        self.network.require_private_transport(self.token)

    @classmethod
    def from_env(cls) -> PlayerConfig:
        """Read every setting from its ``MESH_*`` variable.

        Raise ``ConfigError`` for a bad value, or when the session id or the token is missing.
        """
        return cls(
            session_id=os.environ.get(PLAYER_SESSION_ENV, ""),
            token=os.environ.get(PLAYER_TOKEN_ENV, ""),
            network=ClientNetworkConfig.from_env(),
            thresholds=Thresholds(
                warning=env_float("PLAYER_WARNING_THRESHOLD", DEFAULT_WARNING_THRESHOLD),
                critical=env_float("PLAYER_CRITICAL_THRESHOLD", DEFAULT_CRITICAL_THRESHOLD),
            ),
            quiet_heartbeats=env_bool("QUIET_HEARTBEATS", False),
        )


class PlayerRuntime:
    """Serves exactly one session, then returns an exit code."""

    def __init__(self, config: PlayerConfig, *, transport: Transport, connect: Connector) -> None:
        """Create this Player's key pair and logger. Nothing connects before ``run``."""
        self._config = config
        self._transport = transport
        self._connect = connect
        self._identity = transport.new_identity()
        self._logger = entity_logger(Role.PLAYER.value, config.session_id)
        self._stop = asyncio.Event()
        self._end_reason: str | None = None
        self.processed = 0

    @property
    def public_key(self) -> str:
        """The CURVE public key that this Player announces in ``player_hello``."""
        return self._identity.public_key

    def stop(self) -> None:
        """Make ``run`` leave the session and return. Call it on the event loop thread."""
        self._stop.set()

    async def run(self) -> int:
        """Connect back to the Cloud Service, serve the session, and release everything.

        Return ``EXIT_OK`` when the session ends or a stop is requested, ``EXIT_CONTROL_LOST`` when
        the control connection fails, and ``EXIT_REJECTED`` when the Cloud Service answers with an
        error.
        """
        # Open the control connection, unless a stop request comes first.
        try:
            channel = await self._connect_or_stop()
        except ControlConnectError as exc:
            self._logger.error("cannot reach the cloud service: %s", exc)
            return EXIT_CONTROL_LOST
        if channel is None:
            self._logger.info("stop requested before the connection was open")
            return EXIT_OK
        # The Player joins the session through a ``MeshParticipant``, as the Robot and the User do,
        # with hooks of its own.
        participant = MeshParticipant(
            role=Role.PLAYER,
            label=self._config.session_id,
            identity=self._identity,
            transport=self._transport,
            send=channel.send,
            configure=self._configure,
            on_end=self._on_end,
            quiet_heartbeats=self._config.quiet_heartbeats,
            logger=self._logger,
        )
        # Leaving the mesh and closing the channel form one cleanup that a cancellation cannot cut
        # short.
        release = Teardown(
            lambda: self._release(participant, channel),
            name=f"player-release-{self._config.session_id}",
        )
        try:
            return await self._serve(channel, participant)
        finally:
            await release()  # a cancellation cannot stop it halfway

    async def _release(self, participant: MeshParticipant, channel: ControlChannel) -> None:
        """Leave the mesh, then close the control channel, also when leaving fails."""
        try:
            # Publishes the offline status, then releases the sockets and the auth thread.
            await participant.close()
        finally:
            await channel.close()

    async def _connect_or_stop(self) -> ControlChannel | None:
        """Open the control connection. Return None if a stop request comes first.

        A channel that opened and is not handed to the caller is closed on every path, a
        cancellation of the caller included.
        """
        # Race the connect against a stop request.
        connecting = asyncio.ensure_future(self._connect())
        stopping = asyncio.ensure_future(self._stop.wait())
        handed_over = False
        try:
            await asyncio.wait({connecting, stopping}, return_when=asyncio.FIRST_COMPLETED)
            # A stop request wins a tie. A channel that opened at the same moment is closed below.
            if stopping.done():
                return None
            handed_over = True
            return connecting.result()
        # Leave no task running, and close a channel that was not handed over.
        finally:
            stopping.cancel()
            connecting.cancel()  # does nothing once the connection is open
            await asyncio.gather(connecting, stopping, return_exceptions=True)
            if not handed_over:
                await _close_if_opened(connecting)  # it opened at the same moment: let go of it

    async def _serve(self, channel: ControlChannel, participant: MeshParticipant) -> int:
        """Introduce the Player, then serve the session until it ends, and return the exit code.

        Control messages go to the participant. A stop request, an ``error`` from the Cloud Service
        or a closed connection ends it early.
        """
        # The introduction names the session, proves it with the one time token, and announces this
        # Player's key.
        hello = PlayerHello(
            session_id=self._config.session_id,
            token=self._config.token,
            public_key=self._identity.public_key,
        )
        # One waiter for the stop request, shared by every receive below.
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            await channel.send(hello)
            # ``_on_end`` sets the end reason, which ends the loop once the session is over.
            while self._end_reason is None:
                message = await self._receive_or_stop(channel, stopping)
                if message is None:
                    self._logger.info("stop requested, leaving the session")
                    return EXIT_OK
                # An error from the Cloud Service, such as a refused token, is final.
                if isinstance(message, Error):
                    self._logger.error("cloud service error %s: %s", message.code, message.message)
                    return EXIT_REJECTED
                # A stop request never interrupts this call, so a session teardown that has
                # started always runs to its end.
                if not await participant.handle(message):
                    self._logger.debug("ignored unexpected %s", message.TYPE)
        # The control connection closed before the session ended.
        except ChannelClosed as exc:
            self._logger.warning("control connection lost: %s", exc)
            return EXIT_CONTROL_LOST
        # Cancel the stop request's waiter, so no task outlives this call.
        finally:
            stopping.cancel()
            await asyncio.gather(stopping, return_exceptions=True)
        return EXIT_OK

    async def _receive_or_stop(
        self, channel: ControlChannel, stopping: asyncio.Future[bool]
    ) -> Message | None:
        """Return the next control message, or None once a stop was requested."""
        while True:
            # Race the next message against the stop request.
            receiving = asyncio.ensure_future(channel.receive())
            try:
                await asyncio.wait({receiving, stopping}, return_when=asyncio.FIRST_COMPLETED)
                if stopping.done():  # a stop request wins over a message that is ready too
                    return None
                return receiving.result()
            # Skip a malformed message and wait for the next one.
            except ProtocolError as exc:
                self._logger.warning("ignored a malformed control message: %s", exc)
            finally:
                receiving.cancel()  # does nothing once a message has arrived
                await asyncio.gather(receiving, return_exceptions=True)

    def _configure(self, session: MeshSession, offer: SessionOffer) -> None:
        """Answer every sensor sample: the participant's ``configure`` hook.

        Each status reports how many samples were processed.
        """

        async def on_sensor(message: MeshMessage) -> None:
            """Pass one sensor message to ``_on_sensor``, with the session it arrived in."""
            await self._on_sensor(session, message)

        session.on(Topic.SENSOR, on_sensor)
        session.set_status_provider(lambda: {"processed": self.processed})

    async def _on_sensor(self, session: MeshSession, message: MeshMessage) -> None:
        """Classify one sample and publish the result on the ``processed`` topic.

        ``ref`` carries the sample's sequence number. A result too large to send is skipped with a
        warning.
        """
        result = process(message.payload, self._config.thresholds)
        # ``ref`` names the sample this result answers, so a receiver can pair the two
        # without synchronized clocks (docs/DESIGN.md section 6.3).
        try:
            await session.publish(Topic.PROCESSED, result, ref=message.seq)
        except MessageTooLarge as exc:  # the answer carries a status, so it is a little larger
            self._logger.warning("skipped sample %d: %s", message.seq, exc)
            return
        self.processed += 1

    def _on_end(self, reason: str, detail: str) -> None:
        """Record why the session ended: the participant's ``on_end`` hook.

        ``_serve`` ends its loop once the reason is set.
        """
        self._end_reason = reason
