"""Text that came from another process: keep it on one line and bounded.

A peer chooses the text of a failure reason or a status note. Written to a log or a terminal
as it is, a line break forges a second log line and an escape sequence drives the terminal.
"""

from __future__ import annotations

MAX_REMOTE_TEXT = 300
_ELLIPSIS = "..."


def _escaped(character: str) -> str:
    """Return ``character`` as the ASCII escape that Python writes for it in a string literal."""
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
    """Shorten ``text`` to at most ``limit`` characters. A negative limit counts as 0.

    A cut text ends in an ellipsis. A limit shorter than the ellipsis leaves no room for it,
    so the result is the start of the text.
    """
    limit = max(limit, 0)  # a negative slice index would count from the end of the text
    if len(text) <= limit:
        return text
    if limit < len(_ELLIPSIS):
        return text[:limit]
    return text[: limit - len(_ELLIPSIS)] + _ELLIPSIS


def remote_text(text: str, limit: int = MAX_REMOTE_TEXT) -> str:
    """``text`` made safe to log, print and relay: on one line and at most ``limit`` long.

    A negative ``limit`` counts as 0. The first clip bounds the work for a very long text.
    Escaping then turns one control character into up to ten characters, so the result is
    clipped again.
    """
    return clip(single_line(clip(text, limit)), limit)
