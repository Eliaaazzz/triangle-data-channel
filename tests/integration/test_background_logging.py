"""A program that logs from a background thread writes every line before it exits."""

from __future__ import annotations

import subprocess
import sys

from demo import ROOT

LINES = 2000
PROGRAM = f"""
import logging, sys
from common.logging_utils import setup_logging
setup_logging(background=True)
for number in range({LINES}):
    logging.getLogger("robot").info("line %d", number)
sys.exit(4)
"""


def test_the_last_lines_reach_stderr_when_the_program_exits() -> None:
    """A program that logs 2000 lines through the background log writer and exits at once still
    writes all of them to stderr. The last line comes last, and the exit code stays 4.
    """
    done = subprocess.run(
        [sys.executable, "-c", PROGRAM],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 4, done.stderr
    lines = done.stderr.splitlines()
    assert len(lines) == LINES
    assert lines[-1].endswith(f"line {LINES - 1}")
