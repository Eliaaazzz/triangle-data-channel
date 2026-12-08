"""The Player: the cloud corner of the mesh, one process per session."""

from __future__ import annotations

from common.config import ENV_PREFIX

# Environment variable that tells a Player process which session it serves.
PLAYER_SESSION_ENV = f"{ENV_PREFIX}PLAYER_SESSION"
# Settings an operator passes to every Player through the Cloud Service's environment.
# No other MESH_* variable of the Cloud Service reaches a Player process.
PLAYER_SETTINGS_ENV = frozenset(
    {
        f"{ENV_PREFIX}PLAYER_WARNING_THRESHOLD",
        f"{ENV_PREFIX}PLAYER_CRITICAL_THRESHOLD",
        f"{ENV_PREFIX}QUIET_HEARTBEATS",
    }
)
