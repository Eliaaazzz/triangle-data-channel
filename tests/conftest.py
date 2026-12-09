"""Shared pytest configuration.

Tests are marked by location: everything under ``tests/unit`` is ``unit`` (no sockets),
everything under ``tests/integration`` is ``integration`` (real sockets and processes).
Run one group with ``pytest -m unit`` or ``pytest -m integration``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from common.limits import open_file_shortfall
from common.pubsub.memory import MemoryNetwork

_TESTS_ROOT = Path(__file__).parent
# The integration tests keep several pub/sub nodes open in this process. macOS starts a
# process with a limit of 256 open files, which is close to what they need.
OPEN_FILES = 1024


def pytest_configure(config: pytest.Config) -> None:
    open_file_shortfall(OPEN_FILES)


def pytest_report_header() -> str | None:
    """Name a limit that stays too low, so a failure for lack of files explains itself."""
    limit = open_file_shortfall(OPEN_FILES)
    if limit is None:
        return None
    return f"open files: the limit is {limit}, and the integration tests may need {OPEN_FILES}"


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        relative = Path(str(item.fspath)).resolve().relative_to(_TESTS_ROOT.resolve())
        group = relative.parts[0] if relative.parts else ""
        if group in ("unit", "integration"):
            item.add_marker(getattr(pytest.mark, group))


@pytest.fixture
def network() -> MemoryNetwork:
    """A fresh in memory network per test."""
    return MemoryNetwork()
