"""Logging setup shared by every entry point.

All output goes through ``logging`` to stderr. Each entity logs every message it receives at
INFO, which is how the brief's "print all data it receives" requirement is met in one place
(see ``common.mesh.MeshSession``).
"""

from __future__ import annotations

import logging
import sys

from common.text import single_line

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-7s [%(name)s] %(message)s"
DATE_FORMAT = "%H:%M:%S"


class SingleLineFormatter(logging.Formatter):
    """One record, one line: text chosen by a peer cannot forge a log line.

    A traceback is appended after this step and keeps its line breaks.
    """

    def formatMessage(self, record: logging.LogRecord) -> str:
        return single_line(super().formatMessage(record))


def setup_logging(level: str = "INFO") -> None:
    """Configure the root logger once per process."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(SingleLineFormatter(LOG_FORMAT, DATE_FORMAT))
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO), handlers=[handler], force=True
    )
    # The WebSocket library logs every frame at DEBUG. Keep it out of our DEBUG output.
    logging.getLogger("websockets").setLevel(logging.WARNING)


def entity_logger(role: str, label: str) -> logging.Logger:
    """Logger named ``role:label``, for example ``robot:jetbot-01``."""
    return logging.getLogger(f"{role}:{label}")
