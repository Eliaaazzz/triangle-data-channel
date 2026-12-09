"""Control plane codec: every message round trips, malformed input is rejected."""

from __future__ import annotations

import json

import pytest

from common import protocol
from common.errors import ProtocolError
from common.protocol import (
    ConnectRobot,
    Error,
    Heartbeat,
    PeerDescriptor,
    Register,
    RobotInfo,
    RobotList,
    SessionActive,
    SessionOffer,
    decode,
    validate_tcp_endpoint,
)

SAMPLES = [
    protocol.Register(robot_id="r1", instance_id="i1", public_key="k", token="t"),
    protocol.Registered(robot_id="r1", heartbeat_interval=1.0, heartbeat_timeout=3.0),
    protocol.Heartbeat(seq=4),
    protocol.HeartbeatAck(seq=4),
    protocol.Hello(user_id="alice", public_key="k"),
    protocol.Welcome(user_id="alice"),
    protocol.ListRobots(req_id="1"),
    protocol.RobotList(
        req_id="1",
        robots=[
            RobotInfo("r1", "online", True, "alice", 0.4),
            RobotInfo("r2", "offline", False, None, 9.0),
        ],
    ),
    protocol.ConnectRobot(req_id="2", robot_id="r1"),
    protocol.DisconnectRobot(req_id="3", session_id="s1"),
    protocol.Disconnected(req_id="3", session_id="s1"),
    protocol.PlayerHello(session_id="s1", token="secret", public_key="k"),
    protocol.SessionOffer(
        session_id="s1",
        robot_id="r1",
        role="robot",
        peers={
            "player": PeerDescriptor("kp", "tcp://127.0.0.1:5000"),
            "user": PeerDescriptor("ku"),
        },
        status_interval=1.0,
        handshake_interval=0.1,
        peer_timeout=3.0,
        command_ttl=3.0,
    ),
    protocol.SessionReady(session_id="s1", endpoint="tcp://127.0.0.1:5001"),
    protocol.SessionFailed(session_id="s1", reason="bind failed"),
    protocol.SessionPeers(
        session_id="s1", peers={"user": PeerDescriptor("ku", "tcp://10.0.0.2:6000")}
    ),
    protocol.MeshReady(session_id="s1"),
    protocol.SessionActive(session_id="s1", req_id="2"),
    protocol.SessionClosed(session_id="s1", reason="user_requested", detail="bye"),
    protocol.Error(code="ROBOT_NOT_FOUND", message="no such robot", req_id="2"),
]


@pytest.mark.parametrize("message", SAMPLES, ids=lambda m: m.TYPE)
def test_every_message_round_trips(message: protocol.Message) -> None:
    assert decode(message.encode()) == message


def test_samples_cover_every_registered_message_type() -> None:
    assert {m.TYPE for m in SAMPLES} == set(protocol._REGISTRY)


def test_wire_format_carries_the_type_name() -> None:
    assert json.loads(Heartbeat(seq=1).encode()) == {"type": "heartbeat", "seq": 1}


def test_optional_fields_take_defaults() -> None:
    message = decode('{"type":"register","robot_id":"r1","instance_id":"i","public_key":"k"}')
    assert message == Register(robot_id="r1", instance_id="i", public_key="k", token=None, v=1)
    assert decode('{"type":"session_active","session_id":"s"}') == SessionActive("s", None)


def test_unknown_fields_are_ignored_for_forward_compatibility() -> None:
    assert decode('{"type":"heartbeat","seq":3,"future":true}') == Heartbeat(seq=3)


def test_integers_are_accepted_where_floats_are_expected() -> None:
    raw = '{"type":"registered","robot_id":"r","heartbeat_interval":1,"heartbeat_timeout":3}'
    message = decode(raw)
    assert isinstance(message, protocol.Registered)
    assert message.heartbeat_interval == 1.0
    assert isinstance(message.heartbeat_interval, float)


@pytest.mark.parametrize(
    "raw",
    [
        "not json",
        "[]",
        '"text"',
        "{}",
        '{"type": 5}',
        '{"type": "no_such_message"}',
        '{"type": "heartbeat"}',
        '{"type": "heartbeat", "seq": "1"}',
        '{"type": "heartbeat", "seq": true}',
        '{"type": "heartbeat", "seq": null}',
        '{"type": "heartbeat", "seq": 1.5}',
        '{"type": "connect_robot", "req_id": "1", "robot_id": 7}',
        '{"type": "robot_list", "req_id": "1", "robots": {}}',
        '{"type": "robot_list", "req_id": "1", "robots": [1]}',
        '{"type": "session_peers", "session_id": "s", "peers": []}',
        '{"type": "session_peers", "session_id": "s", "peers": {"user": {}}}',
        '{"type": "session_peers", "session_id": "s", "peers": {"user": {"public_key": 1}}}',
        b"\xff\xfe",
    ],
)
def test_malformed_messages_are_rejected(raw: str | bytes) -> None:
    with pytest.raises(ProtocolError):
        decode(raw)


def test_oversized_messages_are_rejected() -> None:
    raw = json.dumps({"type": "session_failed", "session_id": "s", "reason": "x" * 70_000})
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw)


def _session_failed_text(reason: str) -> str:
    return '{"type":"session_failed","session_id":"s","reason":"' + reason + '"}'


def test_the_size_limit_counts_utf8_bytes_of_a_text() -> None:
    # 60 000 characters are under the limit as characters and 180 000 bytes on the wire.
    raw = _session_failed_text("中" * 60_000)
    assert len(raw) < protocol.MAX_MESSAGE_BYTES < len(raw.encode("utf-8"))
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw)
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw.encode("utf-8"))


def test_a_text_just_under_the_byte_limit_is_accepted() -> None:
    room = protocol.MAX_MESSAGE_BYTES - len(_session_failed_text("").encode("utf-8"))
    # Two bytes per character, filled up to the last byte that is allowed.
    reason = "é" * (room // 2) + "x" * (room % 2)
    raw = _session_failed_text(reason)
    assert len(raw.encode("utf-8")) == protocol.MAX_MESSAGE_BYTES
    assert isinstance(decode(raw), protocol.SessionFailed)
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(_session_failed_text(reason + "x"))


def test_a_text_with_a_lone_surrogate_is_measured_without_an_encode_error() -> None:
    raw = '{"type":"session_failed","session_id":"s","reason":"\ud800"}'
    assert isinstance(decode(raw), protocol.SessionFailed)


@pytest.mark.parametrize(
    "number",
    [
        "9" * 400,  # an int too large for a float
        "-" + "9" * 400,
        "1e999",  # the parser turns it into infinity
        "NaN",
        "Infinity",
        "-Infinity",
    ],
)
def test_a_float_that_is_not_finite_is_a_protocol_error(number: str) -> None:
    raw = (
        '{"type":"registered","robot_id":"r1","heartbeat_interval":'
        + number
        + ',"heartbeat_timeout":3}'
    )
    with pytest.raises(ProtocolError, match="heartbeat_interval"):
        decode(raw)


def test_a_float_in_a_nested_value_is_checked_too() -> None:
    raw = (
        '{"type":"robot_list","req_id":"1","robots":[{"robot_id":"r","status":"online",'
        '"busy":false,"operator":null,"last_seen_age":NaN}]}'
    )
    with pytest.raises(ProtocolError, match="last_seen_age"):
        decode(raw)


def test_the_largest_finite_float_is_accepted() -> None:
    raw = (
        '{"type":"registered","robot_id":"r","heartbeat_interval":1.7976931348623157e308,'
        '"heartbeat_timeout":3}'
    )
    message = decode(raw)
    assert isinstance(message, protocol.Registered)
    assert message.heartbeat_interval == 1.7976931348623157e308


def test_decoded_nested_values_are_typed() -> None:
    offer = decode(SAMPLES[12].encode())
    assert isinstance(offer, SessionOffer)
    assert offer.peers["player"] == PeerDescriptor("kp", "tcp://127.0.0.1:5000")
    listing = decode(SAMPLES[7].encode())
    assert isinstance(listing, RobotList)
    assert listing.robots[0].operator == "alice"


def test_messages_are_immutable() -> None:
    message = ConnectRobot(req_id="1", robot_id="r1")
    with pytest.raises(AttributeError):
        message.robot_id = "r2"  # type: ignore[misc]


def test_error_message_shape() -> None:
    assert Error(code="BAD_REQUEST", message="m").to_dict() == {
        "type": "error",
        "code": "BAD_REQUEST",
        "message": "m",
        "req_id": None,
    }


@pytest.mark.parametrize(
    "endpoint",
    [
        "tcp://127.0.0.1:5000",
        "tcp://localhost:5000",
        "tcp://robot-7.local:65535",
        "tcp://10.0.0.2:1",
        "tcp://192.168.1.20:5001",
        "tcp://memory-node-3:1",
    ],
)
def test_valid_endpoints(endpoint: str) -> None:
    assert validate_tcp_endpoint(endpoint) == endpoint


@pytest.mark.parametrize(
    "endpoint",
    [
        # Spellings of an address that C libraries accept and that hide what is dialed.
        "tcp://0:5000",
        "tcp://127.1:5000",
        "tcp://0x7f.0.0.1:5000",
        "tcp://0x7f000001:5000",
        "tcp://2130706433:5000",
        "tcp://0177.0.0.1:5000",
        "tcp://1.2.3.4.5:5000",
        # Addresses of no single host.
        "tcp://224.0.0.1:5000",
        "tcp://240.0.0.1:5000",
        "tcp://255.255.255.255:5000",
        # The whole 0.0.0.0/8 block stands for "this host" or "no address".
        "tcp://0.0.0.1:5000",
        "tcp://0.255.255.255:5000",
    ],
)
def test_disguised_and_shared_addresses_are_refused(endpoint: str) -> None:
    with pytest.raises(ProtocolError):
        validate_tcp_endpoint(endpoint)


@pytest.mark.parametrize(
    "endpoint",
    [
        "tcp://127.0.0.1:5000",
        "tcp://127.8.8.8:5000",
        "tcp://localhost:5000",
        "tcp://LOCALHOST:5000",
        "tcp://169.254.10.1:5000",
        # Names under .localhost resolve to loopback (RFC 6761).
        "tcp://evil.localhost:5000",
        "tcp://a.b.LocalHost:5000",
    ],
)
def test_a_member_on_another_machine_cannot_advertise_its_own_loopback(endpoint: str) -> None:
    assert validate_tcp_endpoint(endpoint) == endpoint  # fine for a member on this machine
    with pytest.raises(ProtocolError, match="own host"):
        validate_tcp_endpoint(endpoint, allow_loopback=False)
    for routable in (
        "tcp://10.0.0.2:5000",
        "tcp://robot-7.local:5000",
        "tcp://notlocalhost:5000",
        "tcp://localhost.example.com:5000",
    ):
        assert validate_tcp_endpoint(routable, allow_loopback=False) == routable


@pytest.mark.parametrize(
    "endpoint",
    [
        "ipc:///tmp/socket",
        "inproc://zap",
        "tcp://0.0.0.0:5000",
        "tcp://*:5000",
        "tcp://[::]:5000",
        "tcp://[::1]:5000",
        "tcp://127.0.0.1:0",
        "tcp://127.0.0.1:70000",
        "tcp://127.0.0.1",
        "tcp://127.0.0.1:5000/path",
        "tcp://localhost.:5000",  # a trailing dot is no part of a host in this format
        "tcp://evil.localhost.:5000",
        "tcp://host:5000;tcp://other:1",
        "http://127.0.0.1:5000",
        "tcp://" + "a" * 400 + ":5000",
        "",
        None,
        5000,
    ],
)
def test_invalid_endpoints(endpoint: object) -> None:
    with pytest.raises(ProtocolError):
        validate_tcp_endpoint(endpoint)


def test_tokens_never_show_up_in_a_repr() -> None:
    secret = "t0p-secret-token"
    messages = [
        protocol.Register(robot_id="r1", instance_id="i1", public_key="k", token=secret),
        protocol.Hello(user_id="u1", public_key="k", token=secret),
        protocol.PlayerHello(session_id="s1", token=secret, public_key="k"),
    ]
    for message in messages:
        assert secret not in repr(message)
        assert secret in message.encode()  # it still travels on the wire


def test_deeply_nested_json_is_a_protocol_error() -> None:
    depth = (
        20_000  # far beyond what the JSON parser can recurse into, and well below the size limit
    )
    with pytest.raises(ProtocolError, match="nested too deeply"):
        protocol.decode("[" * depth + "]" * depth)
