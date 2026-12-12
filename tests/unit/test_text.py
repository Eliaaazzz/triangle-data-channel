"""Text from other processes: one line, bounded, and harmless in a terminal or a log."""

from __future__ import annotations

import io
import logging

import pytest

from common.logging_utils import SingleLineFormatter
from common.text import MAX_REMOTE_TEXT, clip, remote_text, single_line

ESC = chr(27)
LINE_SEPARATOR = chr(0x2028)
RIGHT_TO_LEFT_OVERRIDE = chr(0x202E)
NEWLINE = chr(10)
CARRIAGE_RETURN = chr(13)


def test_printable_text_is_left_alone() -> None:
    """Printable text, including Chinese and emoji characters, comes back from ``single_line``
    unchanged.
    """
    for text in ("", "plain", "naive cafe 25.5 %", "robot jetbot-01: ready"):
        assert single_line(text) == text
    assert single_line("中文 🤖") == "中文 🤖"


@pytest.mark.parametrize(
    "character",
    [NEWLINE, CARRIAGE_RETURN, ESC, chr(0), chr(7), LINE_SEPARATOR, RIGHT_TO_LEFT_OVERRIDE],
)
def test_no_character_that_moves_the_cursor_or_reorders_text_survives(character: str) -> None:
    """``single_line`` escapes every character that moves the cursor, ends a line or reorders text.

    The text around it stays, and the result is printable.
    """
    cleaned = single_line(f"before{character}after")
    assert character not in cleaned
    assert cleaned.startswith("before")
    assert cleaned.endswith("after")
    assert cleaned.isprintable()


def test_a_forged_log_line_stays_part_of_the_line_it_came_in() -> None:
    """A forged log line stays inside the line it came in, and the reader of the log still sees all
    its text.
    """
    forged = f"lost{NEWLINE}00:00:00 INFO [cloud] robot evil registered"
    cleaned = single_line(forged)
    assert len(cleaned.splitlines()) == 1
    assert "registered" in cleaned  # nothing is hidden from whoever reads the log


def test_clip_bounds_the_length() -> None:
    """``clip`` leaves short text alone and cuts long text to the limit, ending in three dots.

    ``remote_text`` has a default limit of ``MAX_REMOTE_TEXT``.
    """
    assert clip("short", 10) == "short"
    clipped = clip("x" * 500, 20)
    assert len(clipped) == 20
    assert clipped.endswith("...")
    assert len(remote_text("y" * 5000)) == MAX_REMOTE_TEXT


def test_remote_text_never_exceeds_its_limit_after_escaping() -> None:
    """``remote_text`` stays within its limit even when escaping makes the text longer.

    A cut text ends in three dots.
    """
    # Each control character becomes several characters, so the escaped text is clipped again.
    for text in (NEWLINE * 5000, ESC * 300, RIGHT_TO_LEFT_OVERRIDE * 300):
        cleaned = remote_text(text, 40)
        assert len(cleaned) <= 40
        assert cleaned.isprintable()
        assert cleaned.endswith("...")
    assert len(remote_text(ESC * 300)) <= MAX_REMOTE_TEXT


def test_remote_text_that_fits_after_escaping_is_complete() -> None:
    """``remote_text`` keeps a text whole when it still fits the limit after escaping."""
    assert remote_text(f"a{NEWLINE}b", 10) == "a\\nb"
    assert remote_text("plain", 5) == "plain"


@pytest.mark.parametrize("limit", [0, 1, 2, 3, 4])
def test_clip_never_returns_more_than_the_limit(limit: int) -> None:
    """``clip`` and ``remote_text`` never return more than the limit, also for limits shorter than
    the three dots.
    """
    assert len(clip("abcdef", limit)) <= limit
    assert len(remote_text(ESC * 10, limit)) <= limit


@pytest.mark.parametrize("limit", [-1, -3, -1000])
def test_a_negative_limit_acts_as_zero(limit: int) -> None:
    """A negative limit counts as zero, so ``clip`` and ``remote_text`` return an empty text."""
    assert clip("abcdef", limit) == ""
    assert clip("", limit) == ""
    assert remote_text("abcdef", limit) == ""
    assert remote_text(f"a{NEWLINE}b", limit) == ""
    assert remote_text(ESC * 10, limit) == ""


def test_clip_with_a_limit_below_the_ellipsis_keeps_the_start_of_the_text() -> None:
    """A limit below three leaves no room for the dots, so ``clip`` returns the start of the text.

    From three on, a cut text ends in the dots.
    """
    assert clip("abcdef", 2) == "ab"
    assert clip("abcdef", 0) == ""
    assert clip("abcdef", 3) == "..."
    assert clip("abcdef", 4) == "a..."


def test_the_log_formatter_keeps_every_record_on_one_line() -> None:
    """The log formatter writes a record on one line and turns an escape character into plain text,
    so a peer cannot forge a log line or drive the terminal.
    """
    # Send log records through the formatter to a string stream.
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(SingleLineFormatter("%(levelname)s %(message)s"))
    logger = logging.getLogger("test.single-line")
    logger.addHandler(handler)
    logger.propagate = False
    # Log a message with a text from a peer that holds a line break, a fake log line and an escape
    # sequence.
    try:
        logger.warning("peer said: %s", f"hello{NEWLINE}INFO forged line{ESC}[2J")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True
    # Only the line break that ends the record is left, and the text of the peer is still readable.
    written = stream.getvalue()
    assert written.count(NEWLINE) == 1  # the one that ends the record
    assert ESC not in written
    assert "forged line" in written


def test_a_traceback_keeps_its_line_breaks() -> None:
    """A traceback keeps its line breaks, because the formatter flattens only the message."""
    # Only the message is flattened. The traceback is this process's own text.
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(SingleLineFormatter("%(levelname)s %(message)s"))
    logger = logging.getLogger("test.single-line.traceback")
    logger.addHandler(handler)
    logger.propagate = False
    # Log an exception, so the record carries a traceback.
    try:
        try:
            raise ValueError("boom")
        except ValueError:
            logger.exception("handler failed")
    finally:
        logger.removeHandler(handler)
        logger.propagate = True
    # The output has the message and then the traceback on several lines.
    written = stream.getvalue()
    assert "Traceback (most recent call last)" in written
    assert written.count(NEWLINE) > 2
