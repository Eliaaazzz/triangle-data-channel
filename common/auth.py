"""Control plane credentials. See docs/DESIGN.md section 10.

Every robot and user has its own token, derived from one server side secret:

    token = base64url(HMAC-SHA256(secret, "<role>:<id>"))

The cloud service stores the secret and nothing else. A robot's token cannot be used to
register a different robot id, and no token table has to be kept in sync.

Assumption: tokens do not expire. Rotation means changing the secret.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets

from common.topics import Role

SECRET_ENV = "MESH_AUTH_SECRET"
TOKEN_ENV = "MESH_TOKEN"
PLAYER_TOKEN_ENV = "MESH_PLAYER_TOKEN"
# Every token is an HMAC under the secret, so whoever guesses the secret owns every identity.
MIN_SECRET_CHARS = 32
SECRET_BYTES = 32


def derive_token(secret: str, role: Role, identity: str) -> str:
    """Token for one identity. Deterministic, so the server can recompute it on demand."""
    message = f"{role.value}:{identity}".encode()
    digest = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def verify_token(secret: str, role: Role, identity: str, token: str | None) -> bool:
    """Constant time check of a presented token."""
    if not token:
        return False
    expected = derive_token(secret, role, identity)
    return hmac.compare_digest(expected.encode("ascii"), token.encode("utf-8", "replace"))


def new_secret() -> str:
    """A fresh random server secret, long enough for ``MIN_SECRET_CHARS``."""
    return secrets.token_urlsafe(SECRET_BYTES)


def new_one_time_token() -> str:
    """Random secret handed to one Player process for one session."""
    return secrets.token_urlsafe(SECRET_BYTES)


def tokens_match(expected: str | None, presented: str | None) -> bool:
    """Constant time comparison that treats a missing value as a mismatch."""
    if not expected or not presented:
        return False
    return hmac.compare_digest(expected.encode("utf-8"), presented.encode("utf-8", "replace"))
