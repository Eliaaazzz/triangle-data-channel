"""Text that came from another process: keep it on one line and bounded.

A peer chooses the text of a failure reason or a status note. Written to a log or a terminal
as it is, a line break forges a second log line and an escape sequence drives the terminal.
"""

from __future__ import annotations

MAX_REMOTE_TEXT = 300
_ELLIPSIS = "..."


def _escaped(character: str) -> str:
    return character.encode("unicode_escape").decode("ascii")


def single_line(text: str) -> str:
    """Replace every character that is not printable by its escape sequence.

    ``str.isprintable`` decides: control characters (line breaks, ESC), the Unicode line and
    paragraph separators, and the invisible format characters that reorder text all fail it.
    A line break becomes the two characters backslash and ``n``.
    """
    if text.isprintable():
        return text
    return "".join(ch if ch.isprintable() else _escaped(ch) for ch in text)


def clip(text: str, limit: int = MAX_REMOTE_TEXT) -> str:
    """Shorten ``text`` to at most ``limit`` characters."""
    if len(text) <= limit:
        return text
    return text[: limit - len(_ELLIPSIS)] + _ELLIPSIS


def remote_text(text: str, limit: int = MAX_REMOTE_TEXT) -> str:
    """``text`` made safe to log, print and relay: bounded first, then on one line."""
    return single_line(clip(text, limit))
