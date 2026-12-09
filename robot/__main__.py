"""Run the Robot with WebSocket control and ZeroMQ topic channels."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
from collections.abc import Sequence

from common.control import websocket_connector
from common.errors import ConfigError
from common.logging_utils import setup_logging
from common.pubsub.zmq_node import ZmqTransport
from common.signals import interrupt_on_break
from robot.agent import RegistrationRejected, RobotAgent
from robot.config import RobotConfig

EXIT_OK = 0
EXIT_CONFIG = 2
EXIT_REJECTED = 3
EXIT_INTERRUPT = 130
_LOG = logging.getLogger("robot")


async def _run(config: RobotConfig) -> None:
    network = config.network
    agent = RobotAgent(
        config,
        transport=ZmqTransport.for_hosts(network.bind_host, network.advertise_host),
        connect=websocket_connector(network.cloud_url, tls_ca=network.tls_ca),
    )
    # A service manager stops a robot with SIGTERM. The motors must stop on that path too.
    # Windows has no SIGTERM delivery to asyncio. Ctrl+C works on every platform.
    with contextlib.suppress(NotImplementedError):
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, lambda: asyncio.ensure_future(agent.close())
        )
    try:
        await agent.run()
    finally:
        await agent.close()


def main(argv: Sequence[str] | None = None) -> int:
    try:
        config = RobotConfig.from_args(argv)
    except ConfigError as exc:
        setup_logging()
        _LOG.error("%s", exc)
        return EXIT_CONFIG
    except SystemExit as exc:  # argparse: --help, or a flag it cannot parse
        return EXIT_OK if exc.code == EXIT_OK else EXIT_CONFIG
    setup_logging(config.network.log_level)
    interrupt_on_break()
    try:
        asyncio.run(_run(config))
    except ConfigError as exc:
        _LOG.error("%s", exc)
        return EXIT_CONFIG
    except RegistrationRejected as exc:
        _LOG.error("registration rejected: %s %s", exc.code, exc.message)
        return EXIT_REJECTED
    except KeyboardInterrupt:
        return EXIT_INTERRUPT
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
