"""Logging setup shared by every entry point.

All output goes through ``logging`` to stderr. Each entity logs every message it receives at
INFO, which is how the brief's request to print received data is met in one place
(see ``common.mesh.MeshSession``).

The Robot writes its log from a thread of its own (``BackgroundHandler``). Its motion guard
logs while it holds the lock that the watchdog needs to stop the motors, and a write to a
stderr that takes no output blocks: a terminal paused with Ctrl+S, a console window with a
text selection, a pipe whose reader has stalled (docs/DESIGN.md section 7.3). At exit the
Robot waits a bounded time for the lines still queued (``drain``).
"""

from __future__ import annotations

import atexit
import logging
import queue
import sys
import time
from logging.handlers import QueueHandler, QueueListener
from typing import TextIO

from common.text import single_line

LOG_FORMAT = "%(asctime)s.%(msecs)03d %(levelname)-7s [%(name)s] %(message)s"
DATE_FORMAT = "%H:%M:%S"
# At most this many lines wait while stderr takes no output, about 9 MB. The Robot logs about
# three lines a second, so the backlog holds about an hour. Later lines are dropped and counted.
BACKLOG = 10_000


class SingleLineFormatter(logging.Formatter):
    """One record, one line: text chosen by a peer cannot forge a log line.

    A traceback is appended after this step and keeps its line breaks.
    """

    def formatMessage(self, record: logging.LogRecord) -> str:
        """Format the line as usual, then escape line breaks and other unprintable characters."""
        return single_line(super().formatMessage(record))


class _Formatted(logging.Formatter):
    """The text that ``BackgroundHandler`` formatted, traceback included, unchanged."""

    def format(self, record: logging.LogRecord) -> str:
        """Return the record's text as it is.

        ``BackgroundHandler`` formatted it on the caller's thread.
        """
        return record.getMessage()


class _Writer(QueueListener):
    """Writes the queued lines. Its stop waits for room when the queue is full."""

    def enqueue_sentinel(self) -> None:
        """Put the stop marker behind the waiting lines, and wait for room if the queue is full."""
        self.queue.put(self._sentinel)


class BackgroundHandler(QueueHandler):
    """A handler whose callers never write to the stream themselves.

    A caller formats its record and puts the text on a queue, which never blocks. A thread
    of the handler's own writes the queue to the stream. A stream that takes no output holds
    only that thread, and at most ``backlog`` lines wait in memory. Later lines are dropped,
    and once the queue has room again a line says how many. ``close`` writes the lines still
    queued. It also runs at interpreter exit, so the last lines of a program reach the stream.
    That wait has no end while the stream takes no output: ``drain`` gives a program the
    choice to leave without them.
    """

    def __init__(self, stream: TextIO, backlog: int = BACKLOG) -> None:
        """Start a writer thread for ``stream`` behind a queue of at most ``backlog`` lines.

        The handler closes itself at interpreter exit.
        """
        lines: queue.Queue[logging.LogRecord] = queue.Queue(backlog)
        super().__init__(lines)
        self._lines = lines
        self._dropped = 0
        writer = logging.StreamHandler(stream)
        writer.setFormatter(_Formatted())
        self._listener: QueueListener | None = _Writer(lines, writer)
        self._listener.start()
        atexit.register(self.close)

    def enqueue(self, record: logging.LogRecord) -> None:
        """Put ``record`` on the queue without waiting.

        Records that find it full are counted, and once there is room a warning with the count goes
        ahead of the next record.
        """
        # ``emit`` runs under the handler's lock, so the count needs no lock of its own.
        try:
            if self._dropped:
                self.queue.put_nowait(self._dropped_note())
                self._dropped = 0
            self.queue.put_nowait(record)
        except queue.Full:
            self._dropped += 1

    def _dropped_note(self) -> logging.LogRecord:
        """Build the warning that reports the dropped lines, formatted like every queued record."""
        note = logging.LogRecord(
            __name__,
            logging.WARNING,
            __file__,
            0,
            "%d log lines dropped: stderr took no output",
            (self._dropped,),
            None,
        )
        return self.prepare(note)

    def drain(self, timeout: float) -> bool:
        """Wait until every queued line is written, at most ``timeout`` seconds.

        Return False if a line is still queued then.
        """
        done = self._lines.all_tasks_done
        with done:
            return done.wait_for(lambda: not self._lines.unfinished_tasks, timeout)

    def close(self) -> None:
        """Let the writer finish the queued lines and stop, then close the handler.

        Only the first call stops the writer.
        """
        listener, self._listener = self._listener, None
        if listener is not None:
            atexit.unregister(self.close)
            listener.stop()
        super().close()


def setup_logging(level: str = "INFO", *, background: bool = False) -> None:
    """Configure the root logger once per process.

    ``background`` writes stderr from a thread of its own (``BackgroundHandler``).
    """
    handler = BackgroundHandler(sys.stderr) if background else logging.StreamHandler(sys.stderr)
    handler.setFormatter(SingleLineFormatter(LOG_FORMAT, DATE_FORMAT))
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO), handlers=[handler], force=True
    )
    # The WebSocket library logs every frame at DEBUG. Keep it out of our DEBUG output.
    logging.getLogger("websockets").setLevel(logging.WARNING)


def drain(timeout: float) -> bool:
    """Wait until the root logger's background writers have written every queued line.

    Return False if a line is still queued after ``timeout`` seconds: stderr takes no output.
    """
    deadline = time.monotonic() + timeout
    return all(
        handler.drain(max(0.0, deadline - time.monotonic()))
        for handler in logging.getLogger().handlers
        if isinstance(handler, BackgroundHandler)
    )


def entity_logger(role: str, label: str) -> logging.Logger:
    """Logger named ``role:label``, for example ``robot:jetbot-01``."""
    return logging.getLogger(f"{role}:{label}")
