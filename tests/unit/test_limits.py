"""``common.limits``: a limit on open files that is too low is raised, or reported."""

from __future__ import annotations

from typing import Any

import pytest

from common import limits
from common.limits import open_file_shortfall, raise_open_file_limit
from tests import conftest

UNLIMITED = -1
NEEDED = 768


class FakeResource:
    """The parts of the ``resource`` module the code uses, with one limit held in memory."""

    RLIMIT_NOFILE = 7
    RLIM_INFINITY = UNLIMITED

    def __init__(
        self,
        soft: int,
        hard: int,
        *,
        kernel_maximum: int | None = None,
        refusal: Exception | None = None,
    ) -> None:
        self.limit = (soft, hard)
        self.changes = 0
        self.asked: list[int] = []
        self._kernel_maximum = kernel_maximum
        self._refusal = refusal

    def getrlimit(self, which: int) -> tuple[int, int]:
        assert which == self.RLIMIT_NOFILE
        return self.limit

    def setrlimit(self, which: int, limit: tuple[int, int]) -> None:
        assert which == self.RLIMIT_NOFILE
        soft, _hard = limit
        self.asked.append(soft)
        if self._refusal is not None:
            raise self._refusal
        if soft >= 2**63:
            raise OverflowError("Python int too large to convert to C long")
        if self._kernel_maximum is not None and soft > self._kernel_maximum:
            raise ValueError("current limit exceeds maximum limit")
        self.limit = limit
        self.changes += 1


def install(monkeypatch: pytest.MonkeyPatch, soft: int, hard: int, **options: Any) -> FakeResource:
    fake = FakeResource(soft, hard, **options)
    monkeypatch.setattr(limits, "resource", fake)
    return fake


def test_the_default_of_macos_is_raised_to_what_is_needed(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = install(monkeypatch, 256, UNLIMITED)
    assert raise_open_file_limit(NEEDED) == NEEDED
    assert fake.limit == (NEEDED, UNLIMITED)  # the hard limit is left alone
    assert open_file_shortfall(NEEDED) is None


def test_a_limit_that_is_high_enough_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = install(monkeypatch, 1024, 4096)
    assert raise_open_file_limit(NEEDED) == 1024
    assert fake.changes == 0
    assert open_file_shortfall(NEEDED) is None


def test_the_hard_limit_caps_the_raise_and_the_caller_learns_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = install(monkeypatch, 256, 512)
    assert raise_open_file_limit(NEEDED) == 512
    assert fake.limit == (512, 512)
    assert open_file_shortfall(NEEDED) == 512


def test_a_raise_the_kernel_refuses_keeps_the_old_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    # macOS reports an unlimited hard limit and still refuses values above a kernel setting.
    fake = install(monkeypatch, 256, UNLIMITED, kernel_maximum=300)
    assert raise_open_file_limit(NEEDED) == 256
    assert fake.limit == (256, UNLIMITED)
    assert open_file_shortfall(NEEDED) == 256


def test_a_refused_raise_settles_for_the_most_the_kernel_of_macos_accepts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = install(monkeypatch, 256, UNLIMITED, kernel_maximum=10240)
    assert raise_open_file_limit(20000) == 10240
    assert fake.asked == [20000, 10240]
    assert fake.limit == (10240, UNLIMITED)
    assert open_file_shortfall(20000) == 10240  # still too low, and the caller learns it


def test_a_refusal_of_the_operating_system_keeps_the_old_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = install(monkeypatch, 256, 4096, refusal=PermissionError("not permitted"))
    assert raise_open_file_limit(NEEDED) == 256
    assert fake.asked == [NEEDED]  # one value to try: it is below the cap of macOS
    assert open_file_shortfall(NEEDED) == 256


def test_a_need_beyond_what_the_platform_can_express_is_no_crash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = install(monkeypatch, 256, UNLIMITED)
    assert raise_open_file_limit(2**70) == 10240
    assert fake.limit == (10240, UNLIMITED)


def test_no_limit_means_nothing_to_do(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = install(monkeypatch, UNLIMITED, UNLIMITED)
    assert raise_open_file_limit(NEEDED) is None
    assert fake.changes == 0
    assert open_file_shortfall(NEEDED) is None


def test_a_platform_without_the_limit_has_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(limits, "resource", None)  # Windows
    assert raise_open_file_limit(NEEDED) is None
    assert open_file_shortfall(NEEDED) is None


def test_the_real_limit_of_this_platform_can_be_read() -> None:
    # A request for one open file never changes anything, on any platform.
    limit = raise_open_file_limit(1)
    assert limit is None or limit >= 1


def test_a_test_run_names_a_limit_that_stays_below_its_need(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    install(monkeypatch, 256, 512)
    line = conftest.pytest_report_header()
    assert line is not None
    assert "512" in line
    assert str(conftest.OPEN_FILES) in line
    install(monkeypatch, 256, 4096)
    assert conftest.pytest_report_header() is None
