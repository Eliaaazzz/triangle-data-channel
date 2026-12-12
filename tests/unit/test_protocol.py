"""Control plane codec: every message round trips, malformed input is rejected."""

from __future__ import annotations

import enum
import json
from dataclasses import dataclass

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
    """Every sample message encodes to text and decodes back to an equal message."""
    assert decode(message.encode()) == message


def test_samples_cover_every_registered_message_type() -> None:
    """The samples hold one message of every registered type, so the round trip test misses none."""
    assert {m.TYPE for m in SAMPLES} == set(protocol._REGISTRY)


def test_wire_format_carries_the_type_name() -> None:
    """The encoded text names the message type in a ``type`` field next to the other fields."""
    assert json.loads(Heartbeat(seq=1).encode()) == {"type": "heartbeat", "seq": 1}


def test_optional_fields_take_defaults() -> None:
    """A field that is missing from the text takes its default value, for example ``token`` becomes
    None.
    """
    message = decode('{"type":"register","robot_id":"r1","instance_id":"i","public_key":"k"}')
    assert message == Register(robot_id="r1", instance_id="i", public_key="k", token=None, v=1)
    assert decode('{"type":"session_active","session_id":"s"}') == SessionActive("s", None)


def test_unknown_fields_are_ignored_for_forward_compatibility() -> None:
    """A field that the codec does not know is ignored, so a newer sender can add fields without
    breaking an older receiver.
    """
    assert decode('{"type":"heartbeat","seq":3,"future":true}') == Heartbeat(seq=3)


def test_integers_are_accepted_where_floats_are_expected() -> None:
    """A whole number is accepted where a float is expected, and it becomes a float."""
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
    """Text that is no JSON object, has no known type, lacks a field, has a field of the wrong type
    or is no valid UTF-8 is rejected with a ``ProtocolError``.
    """
    with pytest.raises(ProtocolError):
        decode(raw)


@pytest.mark.parametrize("type_name", ["list_robots", "error"])
def test_a_req_id_has_at_most_its_limit_of_characters(type_name: str) -> None:
    """A request id of the longest allowed length is accepted, and one character more is a
    ``ProtocolError`` that names the field.
    """

    def raw(req_id: str) -> str:
        """The JSON text of a message of ``type_name`` with the given request id."""
        fields = {"code": "BAD_REQUEST", "message": "m"} if type_name == "error" else {}
        return json.dumps({"type": type_name, "req_id": req_id, **fields})

    longest = "r" * protocol.MAX_REQ_ID_CHARS
    assert getattr(decode(raw(longest)), "req_id", None) == longest
    with pytest.raises(ProtocolError, match=f"{type_name}.req_id"):
        decode(raw(longest + "r"))


# Text a hostile peer chooses: a forged log line, a terminal escape, and a great length.
FORGED = "evil\n00:00:00 INFO [cloud] robot x registered\x1b[2J" + "k" * 5000
# Room for an error message around the one quoted name, and no more.
MAX_ERROR_CHARS = protocol.MAX_SHOWN_CHARS + 120


def _decode_error(raw: str) -> str:
    """Decode ``raw``, which has to fail, and return the text of the ``ProtocolError``."""
    with pytest.raises(ProtocolError) as info:
        decode(raw)
    return str(info.value)


def _assert_escaped_and_bounded(text: str) -> None:
    """Check that an error text is safe to log and to relay to other members: printable characters
    only, and short.
    """
    assert text.isprintable()  # no line break, no escape character, nothing that reorders text
    assert len(text) <= MAX_ERROR_CHARS


def test_an_object_key_in_an_error_is_escaped_and_bounded() -> None:
    """An object key that a peer chose is escaped and cut when it shows up in an error, so it cannot
    forge a log line.
    """
    peers = {FORGED: {"public_key": 1}}
    text = _decode_error(json.dumps({"type": "session_peers", "session_id": "s", "peers": peers}))
    _assert_escaped_and_bounded(text)
    assert "evil" in text  # the reader still sees which field was wrong
    assert text.endswith("public_key: expected string")


def test_a_key_of_the_longest_quoted_length_is_shown_whole() -> None:
    """A key of the longest quoted length is shown whole in an error.

    A longer key is cut and ends in three dots.
    """
    key = "k" * protocol.MAX_SHOWN_CHARS
    raw = json.dumps({"type": "session_peers", "session_id": "s", "peers": {key: {}}})
    assert _decode_error(raw).startswith(f"session_peers.peers.{key}.public_key: missing")
    longer = "k" * (protocol.MAX_SHOWN_CHARS + 1)
    raw = json.dumps({"type": "session_peers", "session_id": "s", "peers": {longer: {}}})
    assert f"{key[:-3]}..." in _decode_error(raw)


def test_an_unknown_message_type_in_an_error_is_escaped_and_bounded() -> None:
    """An unknown message type that a peer chose is escaped and cut in the error.

    A plain unknown type is quoted as it is.
    """
    text = _decode_error(json.dumps({"type": FORGED}))
    _assert_escaped_and_bounded(text)
    assert text.startswith("unknown message type 'evil")
    assert _decode_error('{"type": "no_such_message"}') == "unknown message type 'no_such_message'"


def test_a_value_that_is_no_member_of_an_enum_is_escaped_and_bounded() -> None:
    """A value that is no member of an enum is escaped and cut in the error, whether the peer sent
    text, a list or an object.
    """

    class Color(enum.Enum):
        """An enum with one member, to test values outside an enum."""

        RED = "red"

    for value in (FORGED, [FORGED] * 50, {FORGED: FORGED}):
        with pytest.raises(ProtocolError) as info:
            protocol._coerce(value, Color, "color")
        _assert_escaped_and_bounded(str(info.value))
        assert str(info.value).startswith("color: ")
        assert str(info.value).endswith(" is not a valid Color")


def test_oversized_messages_are_rejected() -> None:
    """A message over the size limit is rejected before it is parsed."""
    raw = json.dumps({"type": "session_failed", "session_id": "s", "reason": "x" * 70_000})
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw)


def _session_failed_text(reason: str) -> str:
    """The JSON text of a ``session_failed`` message with the given reason."""
    return '{"type":"session_failed","session_id":"s","reason":"' + reason + '"}'


def test_the_size_limit_counts_utf8_bytes_of_a_text() -> None:
    """The size limit counts the UTF-8 bytes of a message.

    A text of 60000 multi byte characters is over the limit, as a string and as bytes.
    """
    # 60 000 characters are under the limit as characters and 180 000 bytes on the wire.
    raw = _session_failed_text("中" * 60_000)
    assert len(raw) < protocol.MAX_MESSAGE_BYTES < len(raw.encode("utf-8"))
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw)
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(raw.encode("utf-8"))


def test_a_text_just_under_the_byte_limit_is_accepted() -> None:
    """A message of exactly the maximum number of bytes is
    accepted, and one byte more is rejected.
    """
    room = protocol.MAX_MESSAGE_BYTES - len(_session_failed_text("").encode("utf-8"))
    # Two bytes per character, filled up to the last byte that is allowed.
    reason = "é" * (room // 2) + "x" * (room % 2)
    raw = _session_failed_text(reason)
    assert len(raw.encode("utf-8")) == protocol.MAX_MESSAGE_BYTES
    assert isinstance(decode(raw), protocol.SessionFailed)
    with pytest.raises(ProtocolError, match="exceeds"):
        decode(_session_failed_text(reason + "x"))


def test_a_text_with_a_lone_surrogate_is_measured_without_an_encode_error() -> None:
    """A text with a lone surrogate, which UTF-8 cannot encode, is measured without an encoding
    error and decodes.
    """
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
    """A number that is too large for a float, or that is infinite or NaN, is a ``ProtocolError``
    that names the field.
    """
    raw = (
        '{"type":"registered","robot_id":"r1","heartbeat_interval":'
        + number
        + ',"heartbeat_timeout":3}'
    )
    with pytest.raises(ProtocolError, match="heartbeat_interval"):
        decode(raw)


def test_a_float_in_a_nested_value_is_checked_too() -> None:
    """A float inside a nested value is checked for being finite as well."""
    raw = (
        '{"type":"robot_list","req_id":"1","robots":[{"robot_id":"r","status":"online",'
        '"busy":false,"operator":null,"last_seen_age":NaN}]}'
    )
    with pytest.raises(ProtocolError, match="last_seen_age"):
        decode(raw)


@pytest.mark.parametrize(
    ("raw", "error"),
    [
        (
            '{"type":"robot_list","req_id":"1","robots":[{"robot_id":"r","status":"online",'
            '"busy":"yes","operator":null,"last_seen_age":1}]}',
            "robot_list.robots[0].busy: expected boolean",
        ),
        (
            '{"type":"registered","robot_id":"r","heartbeat_interval":"1","heartbeat_timeout":3}',
            "registered.heartbeat_interval: expected number",
        ),
        (
            '{"type":"registered","robot_id":"r","heartbeat_interval":true,"heartbeat_timeout":3}',
            "registered.heartbeat_interval: expected number",
        ),
    ],
    ids=["text for a boolean", "text for a number", "boolean for a number"],
)
def test_a_value_of_the_wrong_type_is_refused_with_the_path_of_its_field(
    raw: str, error: str
) -> None:
    """A value of the wrong type is refused with an error that gives the path of its field."""
    assert _decode_error(raw) == error


def test_null_is_refused_for_a_union_that_does_not_include_it() -> None:
    """A null is refused for a union type that does not include None."""
    # Every union in today's messages includes null. The codec refuses null for any other.
    with pytest.raises(ProtocolError, match=r"^field: must not be null$"):
        protocol._coerce(None, int | str, "field")


def test_a_field_of_a_type_the_codec_does_not_know_is_refused_with_its_path() -> None:
    """A field of a type that the codec does not know is refused with the path of the field."""
    # No message has such a field today. A new message with one fails at its first decode.
    with pytest.raises(ProtocolError, match=r"^field: unsupported field type <class 'bytes'>$"):
        protocol._coerce("abc", bytes, "field")


def test_a_second_class_for_a_registered_type_is_refused_and_the_first_one_stays() -> None:
    """A second class for a message type that is already registered is refused, and the first class
    stays registered.
    """

    @dataclass(frozen=True)
    class Impostor(protocol.Message):
        """A message class that tries to take the type name ``heartbeat``."""

        seq: int

    with pytest.raises(ValueError, match="duplicate message type 'heartbeat'"):
        protocol.message("heartbeat")(Impostor)
    assert Impostor.TYPE == ""  # the refused class was left as it was
    assert decode('{"type":"heartbeat","seq":1}') == Heartbeat(seq=1)


def test_the_largest_finite_float_is_accepted() -> None:
    """The largest finite float is accepted."""
    raw = (
        '{"type":"registered","robot_id":"r","heartbeat_interval":1.7976931348623157e308,'
        '"heartbeat_timeout":3}'
    )
    message = decode(raw)
    assert isinstance(message, protocol.Registered)
    assert message.heartbeat_interval == 1.7976931348623157e308


def test_decoded_nested_values_are_typed() -> None:
    """Values nested in a message decode into their own classes, such as ``PeerDescriptor`` and
    ``RobotInfo``.
    """
    offer = decode(SAMPLES[12].encode())
    assert isinstance(offer, SessionOffer)
    assert offer.peers["player"] == PeerDescriptor("kp", "tcp://127.0.0.1:5000")
    listing = decode(SAMPLES[7].encode())
    assert isinstance(listing, RobotList)
    assert listing.robots[0].operator == "alice"


def test_messages_are_immutable() -> None:
    """A message cannot be changed after it is made."""
    message = ConnectRobot(req_id="1", robot_id="r1")
    with pytest.raises(AttributeError):
        message.robot_id = "r2"  # type: ignore[misc]


def test_error_message_shape() -> None:
    """An ``Error`` message turns into a dict with its type,
    code, message and a request id of None.
    """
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
    """A well formed ``tcp://host:port`` endpoint is accepted and returned unchanged."""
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
    """Spellings that hide the real address, addresses that belong to no single host and the whole
    0.0.0.0/8 block are refused.
    """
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
    """Loopback and link local endpoints are fine for a member on this machine.

    With ``allow_loopback=False`` they are refused, and routable endpoints pass.
    """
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


# The names that the hosts files of common systems give to the loopback address.
HOSTS_FILE_LOOPBACK_NAMES = [
    "localhost",
    "localhost.localdomain",
    "localhost4",
    "localhost4.localdomain4",
    "localhost6",
    "localhost6.localdomain6",
    "ip6-localhost",
    "ip6-loopback",
]


@pytest.mark.parametrize("name", HOSTS_FILE_LOOPBACK_NAMES)
@pytest.mark.parametrize("spelling", [str.lower, str.upper, str.title], ids=["low", "up", "title"])
def test_the_loopback_names_of_a_hosts_file_count_as_loopback(name: str, spelling) -> None:
    """The names that common hosts files give to the loopback address count as loopback in any
    letter case.
    """
    endpoint = f"tcp://{spelling(name)}:5000"
    assert validate_tcp_endpoint(endpoint) == endpoint
    with pytest.raises(ProtocolError, match="own host"):
        validate_tcp_endpoint(endpoint, allow_loopback=False)


@pytest.mark.parametrize("domain", ["localhost", "localhost.localdomain"])
def test_every_name_below_a_loopback_domain_counts_as_loopback(domain: str) -> None:
    """Every name below ``localhost`` or ``localhost.localdomain`` counts as loopback, in any letter
    case.
    """
    for endpoint in (f"tcp://evil.{domain}:5000", f"tcp://A.B.{domain.upper()}:5000"):
        with pytest.raises(ProtocolError, match="own host"):
            validate_tcp_endpoint(endpoint, allow_loopback=False)


@pytest.mark.parametrize(
    "endpoint",
    [
        "tcp://localhost5:5000",
        "tcp://my-localhost6:5000",
        "tcp://localdomain:5000",
        "tcp://ip6-localnet:5000",
        "tcp://ip6-localhost.example.com:5000",
        "tcp://localhost4.example:5000",
        "tcp://localhost.localdomain.example:5000",
    ],
)
def test_names_that_only_look_like_a_loopback_name_stay_routable(endpoint: str) -> None:
    """Names that only look like a loopback name stay routable."""
    assert validate_tcp_endpoint(endpoint, allow_loopback=False) == endpoint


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
    """An endpoint is refused when it is no plain ``tcp://host:port`` with a valid port.

    This covers other transports, wildcards, IPv6 literals, paths, several endpoints in one string
    and values that are no text.
    """
    with pytest.raises(ProtocolError):
        validate_tcp_endpoint(endpoint)


@pytest.mark.parametrize(
    ("endpoint", "allow_loopback"),
    [
        # 300 characters, each written as the ten characters \U000e0001 once escaped.
        ("\U000e0001" * 300, True),
        ("tcp://" + "a" * 253 + ":99999", True),
        ("tcp://" + "1." * 126 + "1:5000", True),
        ("tcp://" + "a" * 243 + ".localhost:5000", False),
    ],
    ids=["no tcp endpoint", "invalid port", "malformed address", "loopback name"],
)
def test_an_endpoint_in_an_error_is_escaped_and_bounded(
    endpoint: str, allow_loopback: bool
) -> None:
    """The text of an endpoint error is escaped and cut, so a peer cannot forge a log line or flood
    a log through it.
    """
    # The cloud service relays this text to the other members of the session.
    with pytest.raises(ProtocolError) as info:
        validate_tcp_endpoint(endpoint, allow_loopback=allow_loopback)
    _assert_escaped_and_bounded(str(info.value))


def test_tokens_never_show_up_in_a_repr() -> None:
    """A token never appears in the text form (``repr``) of a message, although it still travels on
    the wire.
    """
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
    """JSON nested far too deeply is a ``ProtocolError``, and the parser does not crash."""
    depth = (
        20_000  # far beyond what the JSON parser can recurse into, and well below the size limit
    )
    with pytest.raises(ProtocolError, match="nested too deeply"):
        protocol.decode("[" * depth + "]" * depth)


def test_nesting_beyond_the_limit_is_refused_on_every_platform() -> None:
    """The parser's own limit follows the C stack: Linux parses 20 000 levels, Windows not."""
    nested = "[" * (protocol.MAX_JSON_DEPTH + 1) + "]" * (protocol.MAX_JSON_DEPTH + 1)
    with pytest.raises(ProtocolError, match="nested too deeply"):
        protocol.decode('{"type": "heartbeat", "seq": 1, "extra": ' + nested + "}")


def test_nesting_up_to_the_limit_is_parsed() -> None:
    """A message that nests exactly as deep as the depth limit allows is parsed, and the unknown
    field that holds the nesting is ignored.
    """
    nested = "[" * (protocol.MAX_JSON_DEPTH - 1) + "]" * (protocol.MAX_JSON_DEPTH - 1)
    message = protocol.decode('{"type": "heartbeat", "seq": 1, "extra": ' + nested + "}")
    assert message == protocol.Heartbeat(seq=1)  # an unknown field is ignored
