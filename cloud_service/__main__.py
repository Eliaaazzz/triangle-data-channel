"""Entry point of the cloud service: ``python -m cloud_service``."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
from collections.abc import Sequence

from cloud_service.app import serve
from cloud_service.config import CloudConfig
from common.errors import ConfigError
from common.limits import open_file_shortfall
from common.logging_utils import setup_logging
from common.signals import interrupt_on_break

EXIT_OK = 0
EXIT_CONFIG = 2
EXIT_INTERRUPT = 130

_logger = logging.getLogger("cloud")


async def _run(config: CloudConfig) -> None:
    """Serve until SIGTERM, or until Ctrl+C cancels this task.

    Leaving the ``async with`` block shuts the service down in order.
    """
    stop = asyncio.Event()
    # Windows has no SIGTERM delivery to asyncio. Ctrl+C works on every platform.
    with contextlib.suppress(NotImplementedError):
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with serve(config) as cloud:
        _logger.info(
            "cloud service listening on %s (tls=%s, auth=%s). Press Ctrl+C to stop.",
            cloud.url,
            "on" if config.tls_enabled else "off",
            "on" if config.auth_enabled else "OFF",
        )
        await stop.wait()


def ensure_open_files(config: CloudConfig) -> None:
    """Raise the limit on open files to what the configured capacity needs.

    A limit that stays too low is a warning: the service still works below its capacity. The
    soft limit is at its top by then, so the advice is about the hard limit. It matches the one
    in ``benchmarks.latency.open_files_message``.
    """
    limit = open_file_shortfall(config.open_files_needed)
    if limit is not None:
        _logger.warning(
            "this process may open %d files, and %d connections with %d sessions need "
            "about %d. The service has raised its own limit as far as the operating system "
            "lets it. On Linux the hard limit has to rise (as root: ulimit -Hn %d), on macOS "
            "the kernel setting kern.maxfilesperproc, or lower --max-connections",
            limit,
            config.max_connections,
            config.max_sessions,
            config.open_files_needed,
            config.open_files_needed,
        )


def main(argv: Sequence[str] | None = None) -> int:
    """Run the cloud service and return its exit code.

    A bad setting, or an ``OSError`` such as a port in use, gives ``EXIT_CONFIG``. Ctrl+C gives
    ``EXIT_INTERRUPT``.
    """
    # Read the settings. A bad one logs one line and exits with ``EXIT_CONFIG``.
    try:
        config = CloudConfig.from_args(argv)
    except ConfigError as exc:
        setup_logging()
        _logger.error("%s", exc)
        return EXIT_CONFIG
    # Then logging at the configured level, Ctrl+Break handling on Windows, and the open file limit.
    setup_logging(config.log_level)
    interrupt_on_break()
    ensure_open_files(config)
    try:
        # On Ctrl+C asyncio cancels _run, which leaves the ``async with`` block: sessions
        # end, Players stop and sockets close before the process exits.
        asyncio.run(_run(config))
    except KeyboardInterrupt:
        return EXIT_INTERRUPT
    except OSError as exc:
        # The port is taken, or a certificate file cannot be read.
        _logger.error("cannot serve on %s:%d: %s", config.host, config.port, exc)
        return EXIT_CONFIG
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
