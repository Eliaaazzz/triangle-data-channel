"""Entry point of a Player process: ``python -m cloud_service.player``.

The Cloud Service starts it, one per session. Three things end it:

- the session ends (``session_closed`` on the control connection), which is the normal case,
- the lifeline closes: stdin is a pipe held open by the Cloud Service, and it reaches end of
  file when the Cloud Service closes it or dies, so no Player outlives its parent,
- SIGTERM.

Reference: docs/DESIGN.md section 9.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
import threading
import time
from collections.abc import Callable

from cloud_service.player.runtime import EXIT_CONFIG, PlayerConfig, PlayerRuntime
from common import event_loop
from common.auth import PLAYER_TOKEN_ENV
from common.control import websocket_connector
from common.errors import ConfigError
from common.logging_utils import setup_logging
from common.pubsub.zmq_node import ZmqTransport
from common.signals import ignore_break

LIFELINE_THREAD = "player-lifeline"
LIFELINE_CHUNK = 1024
# After the lifeline closes, the runtime gets this long to leave the mesh in order. The Cloud
# Service waits longer than this before it terminates the process (player_stop_timeout).
FORCED_EXIT_GRACE = 2.0
EXIT_FORCED = 70

_logger = logging.getLogger("player")


def watch_lifeline(
    loop: asyncio.AbstractEventLoop,
    on_closed: Callable[[], None],
    *,
    grace: float = FORCED_EXIT_GRACE,
    force_exit: Callable[[int], None] = os._exit,
) -> threading.Thread | None:
    """Call ``on_closed`` on the loop when stdin reaches end of file.

    Return None when stdin is a terminal or unusable: the Player was started by hand, so
    there is no parent to watch.
    """
    try:
        if sys.stdin is None or sys.stdin.isatty():
            return None
        descriptor = sys.stdin.fileno()
    except (OSError, ValueError):
        return None

    def watch() -> None:
        # os.read on the raw descriptor: a daemon thread blocked inside sys.stdin's buffered
        # reader would hold its lock and abort the interpreter at shutdown.
        try:
            while os.read(descriptor, LIFELINE_CHUNK):
                pass
        except OSError:
            pass
        _logger.info("lifeline closed: the cloud service asks this player to stop, or is gone")
        with contextlib.suppress(RuntimeError):  # the loop is already closed
            loop.call_soon_threadsafe(on_closed)
        # A healthy runtime exits long before this. A frozen one must not live on.
        time.sleep(grace)
        _logger.error("shutdown took longer than %.1f s, exiting now", grace)
        force_exit(EXIT_FORCED)

    thread = threading.Thread(target=watch, name=LIFELINE_THREAD, daemon=True)
    thread.start()
    return thread


async def _run(config: PlayerConfig) -> int:
    network = config.network
    runtime = PlayerRuntime(
        config,
        transport=ZmqTransport.for_hosts(network.bind_host, network.advertise_host),
        connect=websocket_connector(network.cloud_url, tls_ca=network.tls_ca),
    )
    loop = asyncio.get_running_loop()
    # Windows has no SIGTERM delivery to asyncio. The lifeline covers that platform.
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGTERM, runtime.stop)
    watch_lifeline(loop, runtime.stop)
    return await runtime.run()


def main() -> int:
    try:
        config = PlayerConfig.from_env()
    except ConfigError as exc:
        setup_logging()
        _logger.error("%s", exc)
        return EXIT_CONFIG
    # The token is single use and now in memory. No child of this process may inherit it.
    os.environ.pop(PLAYER_TOKEN_ENV, None)
    setup_logging(config.network.log_level)
    # Ctrl+C in a terminal reaches every process of the group. The Cloud Service handles it
    # and stops its Players in order, so a Player must not die from the same key press.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    ignore_break()
    try:
        return event_loop.run(_run(config))
    except ConfigError as exc:
        _logger.error("%s", exc)
        return EXIT_CONFIG


if __name__ == "__main__":
    sys.exit(main())
