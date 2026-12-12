"""The text of a ``CloudError``, the same on every supported Python version."""

from __future__ import annotations

import pytest

from common.errors import CloudError, ErrorCode
from tests.system import InProcessCloud, fast_cloud_config
from tests.unit.test_cloud_server import refused


@pytest.mark.parametrize("code", [ErrorCode.ROBOT_BUSY, "ROBOT_BUSY"])
def test_a_cloud_error_reads_as_its_wire_code_and_its_message(code: str) -> None:
    """A ``CloudError`` reads as its wire code and its message, and keeps the code as a plain
    ``str``, whether it is built from an ``ErrorCode`` member or from the code text.
    """
    error = CloudError(code, "busy")
    # Python 3.11 changed the f-string of a str enum member to "ErrorCode.ROBOT_BUSY".
    assert str(error) == "ROBOT_BUSY: busy"
    assert (error.code, error.message) == ("ROBOT_BUSY", "busy")
    assert type(error.code) is str


async def test_the_log_of_a_refused_connection_shows_the_wire_code(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The log line of a refused connection shows the wire code, such as ``BAD_REQUEST``, in the
    same form on every Python version.
    """
    async with InProcessCloud(fast_cloud_config()) as cloud:
        peer = await cloud.scripted()
        await peer.channel.send_raw("{this is not json")
        await refused(peer, ErrorCode.BAD_REQUEST)
    # On every version, %s shows a member of a str enum as "ErrorCode.BAD_REQUEST".
    [record] = [r for r in caplog.records if "rejected" in r.getMessage()]
    assert "rejected: BAD_REQUEST: invalid JSON" in record.getMessage()
