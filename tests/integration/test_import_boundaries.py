"""The Cloud Service sets sessions up and loads no data plane code (docs/DESIGN.md section 3)."""

from __future__ import annotations

import subprocess
import sys

from cloud_service.supervisor import PROJECT_ROOT

# The modules of the data plane. Only Robot, User and Player load them.
_DATA_PLANE = ("zmq", "common.mesh", "common.participant", "common.pubsub")
_PROBE = """
import sys
import cloud_service.__main__
names = {names!r}
print(sorted(m for m in sys.modules if any(m == n or m.startswith(n + ".") for n in names)))
"""


def test_the_cloud_service_loads_no_data_plane_module() -> None:
    """Importing the cloud service's entry point loads no data plane module, ZeroMQ included."""
    result = subprocess.run(
        [sys.executable, "-c", _PROBE.format(names=_DATA_PLANE)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    assert result.stdout.strip() == "[]"
