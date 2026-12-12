"""Create the server secret and print the access token of one robot or user.

    python -m cloud_service.tokens secret            # a new random value for MESH_AUTH_SECRET
    python -m cloud_service.tokens robot jetbot-01   # the token of one robot
    python -m cloud_service.tokens user operator     # the token of one user

Tokens are derived from the server secret (``MESH_AUTH_SECRET``), so the server stores no
token list. The operator runs this once per identity and hands the token to its owner, who
passes it in ``MESH_TOKEN``. Reference: docs/DESIGN.md section 10.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

from common.auth import MIN_SECRET_CHARS, SECRET_ENV, derive_token, new_secret
from common.config import env_str
from common.errors import ProtocolError
from common.topics import Role, validate_id

EXIT_OK = 0
EXIT_USAGE = 2
SECRET_COMMAND = "secret"


def _fail(text: str) -> int:
    """Print ``text`` to stderr and return ``EXIT_USAGE``."""
    sys.stderr.write(f"{text}\n")
    return EXIT_USAGE


def main(argv: Sequence[str] | None = None) -> int:
    """Print a new server secret, or the token of one robot or user id.

    Return ``EXIT_OK``, or ``EXIT_USAGE`` for a missing or invalid id or a missing or short secret.
    """
    # The first argument is ``secret``, ``robot`` or ``user``. An identity follows the last two.
    parser = argparse.ArgumentParser(
        prog="python -m cloud_service.tokens",
        description=f"Create a server secret, or derive one identity's token from {SECRET_ENV}.",
    )
    parser.add_argument(
        "what",
        choices=[SECRET_COMMAND, Role.ROBOT.value, Role.USER.value],
        help=f"'{SECRET_COMMAND}' prints a new random server secret. "
        "'robot' and 'user' print the access token of the identity that follows.",
    )
    parser.add_argument("identity", nargs="?", help="the robot id or user id")
    args = parser.parse_args(argv)
    # The secret or token is this program's output, so it goes to stdout and never to a log.
    if args.what == SECRET_COMMAND:
        sys.stdout.write(new_secret() + "\n")
        return EXIT_OK
    # A token needs an identity and a server secret that is long enough.
    if not args.identity:
        return _fail(f"a {args.what} id is required")
    secret = env_str("AUTH_SECRET")
    if not secret:
        return _fail(f"{SECRET_ENV} is not set")
    if len(secret) < MIN_SECRET_CHARS:
        return _fail(f"{SECRET_ENV} must have at least {MIN_SECRET_CHARS} characters")
    # The id must pass the same rule as in the cloud service.
    try:
        identity = validate_id(args.identity, f"{args.what} id")
    except ProtocolError as exc:
        return _fail(str(exc))
    sys.stdout.write(derive_token(secret, Role(args.what), identity) + "\n")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
