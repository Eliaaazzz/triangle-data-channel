"""Binds ``CloudServer`` to a WebSocket listener and owns the process level resources.

``serve`` is the one place where the listening socket, the TLS context and the Player
launcher are created, and the one place that releases them, in order:

1. end every session and stop every Player,
2. close every control connection,
3. close the listening socket.
"""

from __future__ import annotations

import contextlib
import ipaddress
import logging
import socket
import ssl
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass

from websockets.asyncio.server import ServerConnection
from websockets.asyncio.server import serve as websocket_serve

from cloud_service.config import CloudConfig
from cloud_service.server import CloudServer
from cloud_service.supervisor import PlayerLauncher, PlayerProcessOptions, SubprocessPlayerLauncher
from common.control import DEFAULT_CLOSE_TIMEOUT, WebSocketChannel
from common.protocol import MAX_MESSAGE_BYTES

_logger = logging.getLogger("cloud")
_transport_logger = logging.getLogger("cloud.websocket")


class _HandshakeNoise(logging.Filter):
    """Turn the library's traceback for a failed opening handshake into one warning line.

    A port scanner, a health probe or a plain HTTP client that connects to the WebSocket
    port is no failure of this service and does not deserve thirty lines of stack trace.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        """Turn a failed handshake record into one warning line without a traceback.

        Keep every record.
        """
        if record.exc_info and record.msg == "opening handshake failed":
            record.msg = "dropped a connection that did not complete the WebSocket handshake"
            record.exc_info = None
            record.levelno, record.levelname = logging.WARNING, "WARNING"
        return True


# The library logs every connection at INFO. The server logs those events itself.
_transport_logger.setLevel(logging.WARNING)
_transport_logger.addFilter(_HandshakeNoise())


@dataclass(frozen=True)
class RunningCloud:
    """A cloud service that is accepting connections."""

    server: CloudServer
    port: int
    # Where clients on this machine reach it. Tests and the demo use this.
    url: str


def server_tls_context(config: CloudConfig) -> ssl.SSLContext | None:
    """TLS settings of the listener, or None unless both a certificate and a key are set.

    TLS 1.2 is the oldest version it accepts.
    """
    if not config.tls_cert or not config.tls_key:
        return None
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(config.tls_cert, config.tls_key)
    return context


def subprocess_launcher(config: CloudConfig, port: int) -> PlayerLauncher:
    """The production launcher: one ``python -m cloud_service.player`` per session."""
    return SubprocessPlayerLauncher(
        PlayerProcessOptions(
            cloud_url=config.dial_back_url(port),
            bind_host=config.player_bind_host,
            advertise_host=config.player_advertise_host,
            tls_ca=config.tls_ca,
            log_level=config.log_level,
            stop_timeout=config.player_stop_timeout,
            allow_insecure=config.allow_insecure,
        )
    )


def _local_port(sockets: Sequence[socket.socket], host: str) -> int:
    """Port of the listening socket that ``host`` reaches from this machine.

    With port 0 every listening socket gets a port of its own, and the empty host listens on
    IPv4 and IPv6. An address reaches the socket of its own family. The clients of a host name
    try each of its addresses.
    """
    first: int = sockets[0].getsockname()[1]
    try:
        version = ipaddress.ip_address(host).version
    except ValueError:
        return first
    family = socket.AF_INET6 if version == 6 else socket.AF_INET
    return next((s.getsockname()[1] for s in sockets if s.family == family), first)


@contextlib.asynccontextmanager
async def serve(
    config: CloudConfig, launcher: PlayerLauncher | None = None
) -> AsyncIterator[RunningCloud]:
    """Run the cloud service for the duration of the ``async with`` block.

    ``config.port`` may be 0: the operating system picks a free port, reported in the result.
    """
    # The handler needs the server, and the server needs the port that binding picks. This list
    # breaks that circle.
    holder: list[CloudServer] = []

    async def handler(connection: ServerConnection) -> None:
        """Serve one accepted WebSocket through the ``CloudServer`` in ``holder``."""
        await holder[0].handle_connection(WebSocketChannel(connection))

    # Bind the listener. An incoming message above ``MAX_MESSAGE_BYTES`` closes its connection, and
    # the opening handshake must finish within ``auth_timeout``.
    listener = await websocket_serve(
        handler,
        config.host,
        config.port,
        ssl=server_tls_context(config),
        # Robots, users and Players are programs and send no Origin header. A web page
        # always sends one, so a browser on an operator's machine cannot be scripted into
        # opening this WebSocket (cross site WebSocket hijacking).
        origins=[None],
        max_size=MAX_MESSAGE_BYTES,
        open_timeout=config.auth_timeout,
        # A peer that never answers the closing handshake would hold the shutdown for the
        # default 10 s and use up the grace a service manager gives the process. The clients
        # wait the same 1 s.
        close_timeout=DEFAULT_CLOSE_TIMEOUT,
        # Ping and pong detect half open connections that send no close frame.
        ping_interval=config.ping_interval,
        ping_timeout=config.ping_timeout,
        logger=_transport_logger,
    )
    # No await between binding and this point, so no handler runs before the server exists.
    port = _local_port(listener.sockets, config.local_host)
    server = CloudServer(config, launcher or subprocess_launcher(config, port))
    holder.append(server)
    # Start the heartbeat sweep and hand the running service to the ``async with`` block.
    try:
        await server.start()
        yield RunningCloud(server=server, port=port, url=config.local_url(port))
    # Shut down in the order of the module docstring: sessions and Players, connections, then the
    # listener.
    finally:
        try:
            await server.close()
        finally:
            listener.close()
            await listener.wait_closed()
            _logger.info("cloud service stopped")
