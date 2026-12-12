"""The limit on open files of this process.

Every pub/sub node holds about twenty descriptors: its sockets, and the pipes libzmq uses to
wake its threads. macOS starts every process with a soft limit of 256, which a process with
several nodes or a few hundred connections passes. libzmq aborts the whole process when it
cannot open a descriptor, so a program that needs many raises its limit before it opens the
first socket.
"""

from __future__ import annotations

import sys

if sys.platform == "win32":
    resource = None  # Windows has no such limit
else:  # pragma: no cover (runs on Linux, macOS and the other Unix systems)
    import resource

# The most the kernel of macOS accepts as a soft limit, whatever the hard limit says
# (OPEN_MAX in its headers).
MACOS_OPEN_MAX = 10240


def raise_open_file_limit(needed: int) -> int | None:
    """Raise the soft limit on open files to ``needed`` if it is lower.

    Return the soft limit now in force, or None where there is none. The hard limit stays as
    it is, so the call needs no privilege. A limit that cannot be raised far enough is the
    caller's to report: compare the result with ``needed``.

    macOS reports an unlimited hard limit and refuses any value above ``MACOS_OPEN_MAX``.
    A refused request is therefore repeated once with that value, so a large need still
    gets the most the platform gives.
    """
    if resource is None:
        return None
    # Read the current limits. A soft limit that is already unlimited needs no raise.
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    unlimited = resource.RLIM_INFINITY
    if soft == unlimited:
        return None
    # Aim for ``needed``, capped by the hard limit unless that is unlimited.
    target = needed if hard == unlimited else min(needed, hard)
    # Try the target first, then the macOS maximum if that is lower. ``dict.fromkeys`` drops a
    # repeat and keeps the order.
    for limit in dict.fromkeys((target, min(target, MACOS_OPEN_MAX))):
        # A try at or below the current soft limit gains nothing, so keep the current one.
        if limit <= soft:
            break
        # Raise the soft limit and keep the hard one. The first value the kernel accepts is the
        # result.
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
        except (ValueError, OSError, OverflowError):
            continue  # refused: the kernel caps the limit below the hard limit
        return int(limit)
    # No raise took effect: the soft limit stays as it was.
    return int(soft)


def open_file_shortfall(needed: int) -> int | None:
    """Raise the limit towards ``needed``. Return the limit if it is still too low, else None."""
    limit = raise_open_file_limit(needed)
    return limit if limit is not None and limit < needed else None
