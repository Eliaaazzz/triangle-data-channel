"""Run the Robot with WebSocket control and ZeroMQ topic channels."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import sys
from collections.abc import Sequence
from dataclasses import dataclass

from common import event_loop
from common.control import websocket_connector
from common.errors import ConfigError
from common.logging_utils import drain, setup_logging
from common.pubsub.zmq_node import ZmqTransport
from common.signals import interrupt_on_break
from robot.agent import RegistrationRejected, RobotAgent
from robot.config import RobotConfig
from robot.safety import MotionGuard

EXIT_OK = 0
EXIT_CONFIG = 2
EXIT_REJECTED = 3
# The driver never confirmed the last stop: the motors may still be running.
EXIT_STOP_FAILED = 4
EXIT_INTERRUPT = 130
# Seconds an exiting Robot waits for the log lines still queued for stderr.
LOG_DRAIN_TIMEOUT = 2.0
_LOG = logging.getLogger("robot")


@dataclass
class _Outcome:
    """What ``main`` reads once the event loop has ended, however it ended."""

    guard: MotionGuard | None = None

    @property
    def motors_stopped(self) -> bool:
        return self.guard is None or not self.guard.snapshot().stop_failed


async def _run(config: RobotConfig, outcome: _Outcome) -> None:
    network = config.network
    agent = RobotAgent(
        config,
        transport=ZmqTransport.for_hosts(network.bind_host, network.advertise_host),
        connect=websocket_connector(network.cloud_url, tls_ca=network.tls_ca),
    )
    outcome.guard = agent.guard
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
    # The motion guard logs while it holds the lock its watchdog needs (common/logging_utils.py).
    setup_logging(config.network.log_level, background=True)
    interrupt_on_break()
    outcome = _Outcome()
    code = _serve(config, outcome)
    # A robot that could not stop its motors says so with its exit code, whatever ended it.
    code = code if outcome.motors_stopped else EXIT_STOP_FAILED
    try:
        drained = drain(LOG_DRAIN_TIMEOUT)
    except KeyboardInterrupt:
        # Ctrl+C again while the lines wait: the operator wants out, and the exit code must
        # still say whether the motors stopped.
        drained = False
    if not drained:
        # The interpreter's exit would wait for a stalled stderr without end. A supervisor
        # learns from the exit code whether the motors stopped: leave with it now.
        os._exit(code)
    return code


def _serve(config: RobotConfig, outcome: _Outcome) -> int:
    try:
        event_loop.run(_run(config, outcome))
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
