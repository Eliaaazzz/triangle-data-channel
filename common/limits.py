"""The limit on open files of this process.

Every pub/sub node holds about twenty descriptors: its sockets, and the pipes libzmq uses to
wake its threads. macOS starts every process with a soft limit of 256, which a process with
several nodes or a few hundred connections passes. libzmq aborts the whole process when it
cannot open a descriptor, so a program that needs many raises its limit before it opens the
first socket.
"""

from __future__ import annotations

from types import ModuleType

resource: ModuleType | None
try:
    import resource
except ImportError:  # Windows has no such limit
    resource = None


def raise_open_file_limit(needed: int) -> int | None:
    """Raise the soft limit on open files to ``needed`` if it is lower.

    Return the soft limit now in force, or None where there is none. The hard limit stays as
    it is, so the call needs no privilege. A limit that cannot be raised far enough is the
    caller's to report: compare the result with ``needed``.
    """
    if resource is None:
        return None
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    unlimited = resource.RLIM_INFINITY
    if soft == unlimited:
        return None
    target = needed if hard == unlimited else min(needed, hard)
    if target <= soft:
        return int(soft)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    except (ValueError, OSError):  # the kernel caps the limit below the hard limit
        return int(soft)
    return int(target)


def open_file_shortfall(needed: int) -> int | None:
    """Raise the limit towards ``needed``. Return the limit if it is still too low, else None."""
    limit = raise_open_file_limit(needed)
    return limit if limit is not None and limit < needed else None
