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
        """False if the guard still holds a stop that the driver never confirmed.

        True when no guard was built.
        """
        return self.guard is None or not self.guard.snapshot().stop_failed


async def _run(config: RobotConfig, outcome: _Outcome) -> None:
    """Run a ``RobotAgent`` over ZeroMQ and WebSocket until it ends, and close it on every path.

    SIGTERM closes it where asyncio receives that signal.
    """
    # The data plane runs on ZeroMQ, the control plane on a WebSocket.
    network = config.network
    agent = RobotAgent(
        config,
        transport=ZmqTransport.for_hosts(network.bind_host, network.advertise_host),
        connect=websocket_connector(network.cloud_url, tls_ca=network.tls_ca),
    )
    # ``main`` reads the guard after the loop, to learn whether the motors stopped.
    outcome.guard = agent.guard
    # A service manager stops a robot with SIGTERM. The motors must stop on that path too.
    # Windows has no SIGTERM delivery to asyncio. Ctrl+C works on every platform.
    with contextlib.suppress(NotImplementedError):
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, lambda: asyncio.ensure_future(agent.close())
        )
    # Close the agent also when ``run`` raises.
    try:
        await agent.run()
    finally:
        await agent.close()


def main(argv: Sequence[str] | None = None) -> int:
    """Run the Robot program and return its exit code.

    A stop that the driver never confirmed turns any exit code into ``EXIT_STOP_FAILED``. When the
    queued log lines cannot reach stderr in time, the process leaves at once through ``os._exit``
    with that code.
    """
    # A bad setting or flag exits with ``EXIT_CONFIG``, and ``--help`` with ``EXIT_OK``.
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
    # On Windows, Ctrl+Break shuts the robot down like Ctrl+C.
    interrupt_on_break()
    # Run the robot. ``outcome`` keeps the guard for the check below.
    outcome = _Outcome()
    code = _serve(config, outcome)
    # A robot that could not stop its motors says so with its exit code, whatever ended it.
    code = code if outcome.motors_stopped else EXIT_STOP_FAILED
    # Give the queued log lines up to ``LOG_DRAIN_TIMEOUT`` to reach stderr.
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
    """Run the event loop and turn how it ended into an exit code: a configuration error, a final
    refusal of the registration, Ctrl+C, or a normal end.
    """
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
