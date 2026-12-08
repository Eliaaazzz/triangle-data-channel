"""Run the User operator CLI with ``python -m user``."""

from __future__ import annotations

import sys

from user.cli import main

if __name__ == "__main__":
    sys.exit(main())
