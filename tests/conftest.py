"""Shared pytest configuration.

Tests are marked by location: everything under ``tests/unit`` is ``unit`` (no sockets),
everything under ``tests/integration`` is ``integration`` (real sockets and processes).
Run one group with ``pytest -m unit`` or ``pytest -m integration``.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import warnings
from collections.abc import Iterator
from pathlib import Path

import pytest

from common.event_loop import selector_policy
from common.limits import open_file_shortfall, raise_open_file_limit
from common.logging_utils import SingleLineFormatter
from common.pubsub.memory import MemoryNetwork
from common.signals import BREAK_SIGNAL

_TESTS_ROOT = Path(__file__).parent
# The integration tests keep several pub/sub nodes open in this process. macOS starts a
# process with a limit of 256 open files, which is close to what they need.
OPEN_FILES = 1024


def pytest_configure(config: pytest.Config) -> None:
    """Raise the open file limit, and on Windows run the tests on selector loops."""
    raise_open_file_limit(OPEN_FILES)
    if sys.platform == "win32":
        # The tests run on the loop the programs run on (common/event_loop.py). pytest-asyncio
        # takes its loops from the policy, an API that Python 3.14 deprecates.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            asyncio.set_event_loop_policy(selector_policy())


def pytest_report_header() -> str | None:
    """Name a limit that stays too low, so a failure for lack of files explains itself."""
    limit = open_file_shortfall(OPEN_FILES)
    if limit is None:
        return None
    return f"open files: the limit is {limit}, and the integration tests may need {OPEN_FILES}"


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark each test ``unit`` or ``integration`` after the folder under ``tests`` that holds it."""
    for item in items:
        relative = Path(str(item.fspath)).resolve().relative_to(_TESTS_ROOT.resolve())
        group = relative.parts[0] if relative.parts else ""
        if group in ("unit", "integration"):
            item.add_marker(getattr(pytest.mark, group))


@pytest.fixture(autouse=True)
def undo_what_a_main_leaves_behind() -> Iterator[None]:
    """Undo the process wide changes of a program's ``main`` that a test called.

    ``setup_logging`` installs a handler that writes to the stderr pytest captured for that
    test. The stream is closed when the test ends, and every later log record would fail
    inside the handler. ``interrupt_on_break`` replaces the Ctrl+Break handler.
    """
    root = logging.getLogger()
    level = root.level
    on_break = signal.getsignal(BREAK_SIGNAL) if BREAK_SIGNAL is not None else None
    yield
    for handler in list(root.handlers):
        if isinstance(handler.formatter, SingleLineFormatter):
            root.removeHandler(handler)
            handler.close()
    root.setLevel(level)
    if BREAK_SIGNAL is not None and on_break is not None:
        signal.signal(BREAK_SIGNAL, on_break)


@pytest.fixture
def network() -> MemoryNetwork:
    """A fresh in memory network per test."""
    return MemoryNetwork()
