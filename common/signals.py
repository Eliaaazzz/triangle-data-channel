"""Process signals that differ between platforms.

On POSIX a supervisor stops a program with SIGINT or SIGTERM. Windows has no way to send
Ctrl+C to one child process of a shared console. What it does have is Ctrl+Break, which can
be sent to one process group (``CTRL_BREAK_EVENT``). Python's default answer to that signal
ends the process on the spot, without any cleanup.
"""

from __future__ import annotations

import signal
from types import FrameType

# Windows only. None on every other platform.
BREAK_SIGNAL: signal.Signals | None = getattr(signal, "SIGBREAK", None)


def _as_interrupt(signum: int, frame: FrameType | None) -> None:
    """Handle Ctrl+Break by raising SIGINT in this process."""
    # Whatever handles Ctrl+C in this process now handles Ctrl+Break the same way.
    signal.raise_signal(signal.SIGINT)


def interrupt_on_break() -> None:
    """Treat Ctrl+Break like Ctrl+C: the program shuts down in order. A no-op off Windows.

    ``demo.py`` and the tests stop the programs this way on Windows, so the same shutdown
    path runs there as on Linux, where they send SIGINT.
    """
    if BREAK_SIGNAL is not None:
        signal.signal(BREAK_SIGNAL, _as_interrupt)


def ignore_break() -> None:
    """Ignore Ctrl+Break. For a child that its parent stops in order. A no-op off Windows."""
    if BREAK_SIGNAL is not None:
        signal.signal(BREAK_SIGNAL, signal.SIG_IGN)
