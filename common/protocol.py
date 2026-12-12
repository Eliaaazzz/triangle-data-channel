"""Control plane protocol: every message as a typed dataclass, one codec, one validator.

Wire format: one JSON object per message with a ``type`` field. The same messages travel
over the WebSocket between the cloud service and the Robot, the User and the Player.

Reference: docs/DESIGN.md section 5.
"""

from __future__ import annotations

import dataclasses
import functools
import ipaddress
import json
import math
import re
import types
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, ClassVar, TypeVar, Union, get_args, get_origin, get_type_hints

from common.errors import ProtocolError
from common.text import remote_text

PROTOCOL_VERSION = 1
MAX_MESSAGE_BYTES = 64 * 1024
# The deepest JSON nesting a message may have. The parser's own limit follows the C stack,
# so it differs between platforms. No message of this protocol nests deeper than 4.
MAX_JSON_DEPTH = 32
# How many characters of a name or value that a peer chose an error message quotes. The text of
# a ``ProtocolError`` goes into a log and back to the sender.
MAX_SHOWN_CHARS = 40
# The longest ``req_id``. A reply carries the ``req_id`` of its request, and a reply that passes
# MAX_MESSAGE_BYTES cannot go out: a request whose reply would not fit is refused before it
# takes effect.
MAX_REQ_ID_CHARS = 64

_REGISTRY: dict[str, type[Message]] = {}
_M = TypeVar("_M", bound="type[Message]")


@dataclass(frozen=True)
class Message:
    """Base class. Subclasses are plain frozen dataclasses registered with ``@message``."""

    TYPE: ClassVar[str] = ""

    def to_dict(self) -> dict[str, Any]:
        """Return the message as a plain dict for JSON, with its ``type`` first.

        Nested dataclasses become dicts too.
        """
        return {"type": self.TYPE, **dataclasses.asdict(self)}

    def encode(self) -> str:
        """Return the message as compact JSON text, ready to send."""
        return json.dumps(self.to_dict(), separators=(",", ":"))


def message(type_name: str) -> Any:
    """Class decorator that binds a wire ``type`` name to a message class."""

    def register(cls: _M) -> _M:
        """Register ``cls`` under ``type_name`` and set its ``TYPE``.

        Raise ValueError if the name is taken.
        """
        if type_name in _REGISTRY:
            raise ValueError(f"duplicate message type {type_name!r}")
        cls.TYPE = type_name
        _REGISTRY[type_name] = cls
        return cls

    return register


# --------------------------------------------------------------------------- nested values


@dataclass(frozen=True)
class PeerDescriptor:
    """What one session member needs to know about another."""

    public_key: str
    endpoint: str | None = None


@dataclass(frozen=True)
class RobotInfo:
    """One row of ``robot_list``."""

    robot_id: str
    status: str  # "online" or "offline"
    busy: bool
    operator: str | None
    last_seen_age: float


# --------------------------------------------------------------------------- robot <-> cloud


@message("register")
@dataclass(frozen=True)
class Register(Message):
    """The Robot's first message to the cloud service: its id, its mesh public key and its token.

    ``instance_id`` tells a reconnect of the same process from a second process with the same id.
    """

    robot_id: str
    instance_id: str
    public_key: str
    token: str | None = field(default=None, repr=False)
    v: int = PROTOCOL_VERSION


@message("registered")
@dataclass(frozen=True)
class Registered(Message):
    """The answer to an accepted ``register``.

    The robot sends a heartbeat every ``heartbeat_interval``. The cloud service drops a robot that
    sends none for ``heartbeat_timeout``, and the robot drops a connection that leaves its
    heartbeats unanswered as long.
    """

    robot_id: str
    heartbeat_interval: float
    heartbeat_timeout: float


@message("heartbeat")
@dataclass(frozen=True)
class Heartbeat(Message):
    """The robot's periodic sign of life on the control plane.

    ``seq`` counts up, and the answer echoes it.
    """

    seq: int


@message("heartbeat_ack")
@dataclass(frozen=True)
class HeartbeatAck(Message):
    """The cloud service's answer to the ``heartbeat`` with the same ``seq``."""

    seq: int


# --------------------------------------------------------------------------- user <-> cloud


@message("hello")
@dataclass(frozen=True)
class Hello(Message):
    """The User's first message to the cloud service: its id, its mesh public key and its token."""

    user_id: str
    public_key: str
    token: str | None = field(default=None, repr=False)
    v: int = PROTOCOL_VERSION


@message("welcome")
@dataclass(frozen=True)
class Welcome(Message):
    """The cloud service's answer to an accepted ``hello``."""

    user_id: str


@message("list_robots")
@dataclass(frozen=True)
class ListRobots(Message):
    """A User request for the robots the cloud service knows. The answer is ``robot_list``."""

    req_id: str


@message("robot_list")
@dataclass(frozen=True)
class RobotList(Message):
    """The answer to ``list_robots``: one ``RobotInfo`` per robot, as many as fit into one message.

    ``omitted`` counts the rows left out.
    """

    req_id: str
    robots: list[RobotInfo] = field(default_factory=list)
    omitted: int = 0  # rows left out to keep the reply within MAX_MESSAGE_BYTES


@message("connect_robot")
@dataclass(frozen=True)
class ConnectRobot(Message):
    """A User request for a session with ``robot_id``.

    Its one final answer is ``session_active`` or ``error``.
    """

    req_id: str
    robot_id: str


@message("disconnect_robot")
@dataclass(frozen=True)
class DisconnectRobot(Message):
    """A User request to end its active session ``session_id``.

    The answer is ``disconnected`` or ``error``.
    """

    req_id: str
    session_id: str


@message("disconnected")
@dataclass(frozen=True)
class Disconnected(Message):
    """The answer to ``disconnect_robot``, sent once the session has been closed."""

    req_id: str
    session_id: str


# --------------------------------------------------------------------------- player -> cloud


@message("player_hello")
@dataclass(frozen=True)
class PlayerHello(Message):
    """The Player's first message: the session it serves, its one time token and its public key."""

    session_id: str
    token: str = field(repr=False)
    public_key: str
    v: int = PROTOCOL_VERSION


# --------------------------------------------------------------------------- session setup


@message("session_offer")
@dataclass(frozen=True)
class SessionOffer(Message):
    """Directs a member to start its pub/sub server for a session.

    ``peers`` always carries the public keys of both other members, so the node binds with a
    complete allowlist (docs/DESIGN.md section 4.3). Endpoints are present for peers that are
    already up.
    """

    session_id: str
    robot_id: str
    role: str
    peers: dict[str, PeerDescriptor]
    status_interval: float
    handshake_interval: float
    peer_timeout: float
    command_ttl: float


@message("session_ready")
@dataclass(frozen=True)
class SessionReady(Message):
    """Member to cloud: its pub/sub server is listening, and peers can dial it at ``endpoint``."""

    session_id: str
    endpoint: str


@message("session_failed")
@dataclass(frozen=True)
class SessionFailed(Message):
    """Member to cloud: it cannot take part in the session, or it lost a peer before activation.

    ``reason`` says why.
    """

    session_id: str
    reason: str


@message("session_peers")
@dataclass(frozen=True)
class SessionPeers(Message):
    """Cloud to member: the endpoints of the peers it has not been told yet."""

    session_id: str
    peers: dict[str, PeerDescriptor]


@message("mesh_ready")
@dataclass(frozen=True)
class MeshReady(Message):
    """Member to cloud: it hears both peers, and both peers report hearing it."""

    session_id: str


@message("session_active")
@dataclass(frozen=True)
class SessionActive(Message):
    """Cloud to member: every link is verified and the session is live.

    The User's copy answers ``connect_robot`` and carries its ``req_id``.
    """

    session_id: str
    req_id: str | None = None


@message("session_closed")
@dataclass(frozen=True)
class SessionClosed(Message):
    """Cloud to member: the session is over.

    ``reason`` is a ``CloseReason`` value, and ``detail`` may say more.
    """

    session_id: str
    reason: str
    detail: str = ""


# --------------------------------------------------------------------------- errors


@message("error")
@dataclass(frozen=True)
class Error(Message):
    """The cloud service's answer to a message it refused or could not serve.

    ``code`` is an ``ErrorCode`` value, and ``req_id`` names the request when there is one.
    """

    code: str
    message: str
    req_id: str | None = None


# --------------------------------------------------------------------------- codec


def decode(raw: str | bytes) -> Message:
    """Parse and validate one wire message. Raise ``ProtocolError`` on any problem."""
    # Refuse an oversized message before parsing it.
    if len(raw) > MAX_MESSAGE_BYTES:
        # A text with more characters than the limit has more bytes in any encoding.
        unit = "characters" if isinstance(raw, str) else "bytes"
        raise ProtocolError(f"message of {len(raw)} {unit} exceeds {MAX_MESSAGE_BYTES} bytes")
    # The limit counts UTF-8 bytes, so a text is measured again as bytes.
    if isinstance(raw, str):
        # Lone surrogates cannot be encoded strictly. They count as three bytes each.
        size = len(raw.encode("utf-8", errors="surrogatepass"))
        if size > MAX_MESSAGE_BYTES:
            raise ProtocolError(f"message of {size} bytes exceeds {MAX_MESSAGE_BYTES} bytes")
    # Parse the JSON and refuse nesting deeper than ``MAX_JSON_DEPTH``, so no platform's parser
    # limit decides.
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ProtocolError(f"invalid JSON: {exc}") from exc
    except RecursionError as exc:  # thousands of nested brackets fit into one message
        raise ProtocolError("invalid JSON: nested too deeply") from exc
    if json_depth(data) > MAX_JSON_DEPTH:
        raise ProtocolError("invalid JSON: nested too deeply")
    # A message is an object whose ``type`` names a registered class.
    if not isinstance(data, dict):
        raise ProtocolError("message must be a JSON object")
    type_name = data.get("type")
    if not isinstance(type_name, str):
        raise ProtocolError("message has no 'type'")
    cls = _REGISTRY.get(type_name)
    if cls is None:
        raise ProtocolError(f"unknown message type {_shown(type_name)}")
    # Build the typed message. Its ``req_id`` is bounded so that the reply, which echoes it, fits in
    # one message.
    decoded = _build(cls, data, type_name)
    req_id = getattr(decoded, "req_id", None)
    if req_id is not None and len(req_id) > MAX_REQ_ID_CHARS:
        raise ProtocolError(f"{type_name}.req_id: longer than {MAX_REQ_ID_CHARS} characters")
    return decoded


def json_depth(data: object) -> int:
    """How deeply ``data`` nests, found without recursion."""
    deepest, stack = 0, [(data, 1)]
    while stack:
        value, level = stack.pop()
        if isinstance(value, dict):
            value = list(value.values())
        if isinstance(value, list):
            deepest = max(deepest, level)
            stack.extend((item, level + 1) for item in value)
    return deepest


def _shown(value: object) -> str:
    """``repr(value)`` for an error message: escaped by ``repr``, and cut to a short length."""
    return remote_text(repr(value), MAX_SHOWN_CHARS)


@functools.cache
def _field_types(cls: type) -> dict[str, Any]:
    """The resolved type of each field of dataclass ``cls``.

    The annotations are strings here (``from __future__ import annotations``), and the result is
    cached per class.
    """
    hints = get_type_hints(cls)
    return {f.name: hints[f.name] for f in dataclasses.fields(cls)}


def _build(cls: type[Any], data: dict[str, Any], path: str) -> Any:
    """Construct dataclass ``cls`` from ``data``. Unknown keys are ignored (forward compatible)."""
    kwargs: dict[str, Any] = {}
    for f in dataclasses.fields(cls):
        where = f"{path}.{f.name}"
        if f.name in data:
            kwargs[f.name] = _coerce(data[f.name], _field_types(cls)[f.name], where)
        elif f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING:
            raise ProtocolError(f"{where}: missing")
    return cls(**kwargs)


def _finite_float(value: int | float, path: str) -> float:
    """``value`` as a float. No float of the protocol has a use for NaN or an infinity."""
    try:
        number = float(value)
    except OverflowError:  # an integer with hundreds of digits
        number = math.inf
    if not math.isfinite(number):  # NaN, Infinity and 1e999 all pass the JSON parser
        raise ProtocolError(f"{path}: expected a finite number")
    return number


def _coerce_mapping(value: Any, expected: Any, path: str) -> dict[str, Any]:
    """Check that ``value`` is a JSON object, then check and convert each of its values as the
    mapping's value type.
    """
    if not isinstance(value, dict):
        raise ProtocolError(f"{path}: expected object")
    value_type = get_args(expected)[1]
    # A key is the peer's text, and the path ends up in the error message.
    return {
        str(k): _coerce(v, value_type, f"{path}.{remote_text(str(k), MAX_SHOWN_CHARS)}")
        for k, v in value.items()
    }


def _coerce(value: Any, expected: Any, path: str) -> Any:
    """Return ``value`` checked against the field type ``expected``.

    A float field turns an integer into a float, a nested object becomes its dataclass and an enum
    value becomes its member. Raise ``ProtocolError`` that names ``path`` on a mismatch.
    """
    origin = get_origin(expected)
    # A union such as ``str | None`` takes null when it lists None. Any other value is checked as
    # the union's first type that is not None.
    if origin in (Union, types.UnionType):
        options = get_args(expected)
        if value is None and type(None) in options:
            return None
        # A null for a union without None fails in the call below, as for any other type.
        inner = next(o for o in options if o is not type(None))
        return _coerce(value, inner, path)
    # No other field type takes null.
    if value is None:
        raise ProtocolError(f"{path}: must not be null")
    # Scalars need the matching JSON type: an ``int`` field takes only an integer, and a ``float``
    # field takes any finite number. A bool counts as neither.
    if expected is str:
        if not isinstance(value, str):
            raise ProtocolError(f"{path}: expected string")
        return value
    if expected is bool:
        if not isinstance(value, bool):
            raise ProtocolError(f"{path}: expected boolean")
        return value
    if expected is int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ProtocolError(f"{path}: expected integer")
        return value
    if expected is float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ProtocolError(f"{path}: expected number")
        return _finite_float(value, path)
    # Objects and arrays are checked item by item, and the path names the key or index.
    if origin is dict:
        return _coerce_mapping(value, expected, path)
    if origin is list:
        if not isinstance(value, list):
            raise ProtocolError(f"{path}: expected array")
        item_type = get_args(expected)[0]
        return [_coerce(v, item_type, f"{path}[{i}]") for i, v in enumerate(value)]
    # A nested dataclass is built from an object, field by field.
    if dataclasses.is_dataclass(expected) and isinstance(expected, type):
        if not isinstance(value, dict):
            raise ProtocolError(f"{path}: expected object")
        return _build(expected, value, path)
    # An enum field takes one of the enum's values.
    if isinstance(expected, type) and issubclass(expected, Enum):
        try:
            return expected(value)
        except ValueError as exc:
            shown = _shown(value)
            raise ProtocolError(f"{path}: {shown} is not a valid {expected.__name__}") from exc
    # Any other annotation is a mistake in a message class.
    raise ProtocolError(f"{path}: unsupported field type {expected!r}")


# --------------------------------------------------------------------------- endpoints

# Assumption: hostnames and IPv4 addresses. IPv6 literals are rejected because the data
# plane sockets are not configured for IPv6.
_HOST = r"[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?"
_TCP_ENDPOINT = re.compile(rf"^tcp://(?P<host>{_HOST}):(?P<port>[0-9]{{1,5}})$")
# A host whose last label is a number is an address, in one of the many spellings that C
# libraries accept: "0", "127.1", "0x7f.0.0.1". Only the plain dotted form is allowed.
_NUMERIC_HOST = re.compile(r"(^|\.)(0[xX][0-9A-Fa-f]*|[0-9]+)$")
_THIS_NETWORK = ipaddress.IPv4Network("0.0.0.0/8")  # "this host" or "no address" (RFC 1122)
# Names that the hosts file or the resolver of a common system maps to the loopback address.
_LOOPBACK_NAMES = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "localhost4",
        "localhost4.localdomain4",
        "localhost6",
        "localhost6.localdomain6",
        "ip6-localhost",
        "ip6-loopback",
    }
)
# Every name below these resolves to loopback as well (RFC 6761, and nss-myhostname).
_LOOPBACK_DOMAINS = (".localhost", ".localhost.localdomain")


def validate_tcp_endpoint(endpoint: object, *, allow_loopback: bool = True) -> str:
    """Accept only ``tcp://<concrete host>:<port 1..65535>``.

    The cloud service relays advertised endpoints to other members, who dial them. Without
    this check a member could make its peers dial other transports (``ipc://``,
    ``inproc://``), several addresses at once, or a wildcard address.

    ``allow_loopback=False`` also refuses loopback and link local addresses. The cloud
    service passes it unless every member of the session connects from its own host: such an
    address would point a member's peers at a port on their own hosts. Host names are not
    resolved. A name counts as loopback, in any letter case, when it is one of the names that
    common hosts files give the loopback address (``localhost``, ``localhost.localdomain``,
    ``localhost4``, ``localhost4.localdomain4``, ``localhost6``, ``localhost6.localdomain6``,
    ``ip6-localhost``, ``ip6-loopback``) or lies below ``.localhost`` or
    ``.localhost.localdomain``. Literal addresses are checked as addresses.
    """
    # Check the shape: a short string ``tcp://host:port`` with a port from 1 to 65535.
    if not isinstance(endpoint, str) or len(endpoint) > 300:
        raise ProtocolError("endpoint must be a short string")
    match = _TCP_ENDPOINT.fullmatch(endpoint)
    if match is None:
        raise ProtocolError(f"endpoint {_shown(endpoint)} is not tcp://<host>:<port>")
    if not 1 <= int(match["port"]) <= 65535:
        raise ProtocolError(f"endpoint {_shown(endpoint)} has an invalid port")
    host = match["host"]
    name = host.lower()
    # This rule asks whether a name may be loopback and says yes for every name above, so it
    # refuses more. ``common.config.is_loopback`` asks whether a host is certainly local, says
    # yes only then, and refuses more in its own way (TLS, ``--dev``). They stay apart.
    local = name in _LOOPBACK_NAMES or name.endswith(_LOOPBACK_DOMAINS)
    # A host whose last label is a number must be a plain dotted IPv4 address of one host. Such an
    # address is local when it is loopback or link local.
    if _NUMERIC_HOST.search(host):
        try:
            address = ipaddress.IPv4Address(host)
        except ValueError:
            raise ProtocolError(f"endpoint {_shown(endpoint)} has a malformed address") from None
        if address in _THIS_NETWORK or address.is_multicast or address.is_reserved:
            raise ProtocolError(f"endpoint {_shown(endpoint)} is no address of one host")
        local = address.is_loopback or address.is_link_local
    # Refuse a local address when the caller does not allow one.
    if local and not allow_loopback:
        raise ProtocolError(
            f"endpoint {_shown(endpoint)} is only reachable on the sender's own host"
        )
    return endpoint
