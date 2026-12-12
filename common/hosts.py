"""Host rules of the data plane, without ZeroMQ.

The ZeroMQ transport applies them to the Robot's and the User's hosts. The Cloud Service applies
them to the Players' hosts at startup. This module lies outside ``common.pubsub``, so the Cloud
Service loads no data plane module (docs/DESIGN.md section 3).
"""

from __future__ import annotations

from common.errors import ConfigError, ProtocolError
from common.protocol import validate_tcp_endpoint

# Bind hosts that mean every interface: the cloud service's set for its --host, and libzmq's
# own "*". libzmq binds "" to one interface and cannot bind "::" on these IPv4 sockets, so
# every one of them is bound as "*".
WILDCARD_HOSTS = frozenset({"0.0.0.0", "::", "", "*"})
# The hosts are checked with the endpoint rule before any port is known.
_ANY_PORT = 1


def bind_address(bind_host: str) -> str:
    """Host part of the address the publishing socket binds."""
    return "*" if bind_host in WILDCARD_HOSTS else bind_host


def advertised_host(bind_host: str, advertise_host: str | None) -> str:
    """Host peers dial. Raise ``ConfigError`` for hosts that fail at every session.

    The sockets have IPv6 off, so an IPv6 bind address can never be bound. A wildcard bind
    address needs an explicit advertise host. Any other bind address must pass the endpoint
    rule, also when peers dial an advertised host in its place: the socket binds it at every
    session. It then never goes on the wire, so it may end in the dot of an absolute name, as
    "localhost." does. The advertised host must pass the endpoint rule that the cloud service
    and every peer apply.
    """
    # A colon marks an IPv6 address, which the IPv4 sockets can never bind. The wildcard ``::``
    # passes, because it is bound as ``*``.
    if ":" in bind_host and bind_host not in WILDCARD_HOSTS:
        raise ConfigError(
            f"bind host {bind_host!r} is an IPv6 address. The data plane uses IPv4 "
            "only: bind an IPv4 address, a host name or 0.0.0.0"
        )
    # Peers cannot dial a wildcard address, so binding one needs an advertise host.
    if bind_host in WILDCARD_HOSTS:
        if not advertise_host:
            raise ConfigError(
                f"bind host {bind_host!r} is a wildcard address: "
                "set the advertise host to an address peers can reach"
            )
    # With an advertise host set, the socket still binds the bind host, so that host must pass the
    # endpoint rule too. It never goes on the wire, so a trailing dot is dropped first.
    elif advertise_host and not _passes_endpoint_rule(bind_host.removesuffix(".")):
        raise ConfigError(
            f"bind host {bind_host!r} is no address a socket can bind: "
            "use a host name or an IPv4 address"
        )
    # Peers dial the advertise host, or the bind host when none is set. It must pass the rule that
    # the cloud service and every peer apply.
    host = advertise_host or bind_host
    if not _passes_endpoint_rule(host):
        source = "advertise host" if advertise_host else "bind host"
        raise ConfigError(
            f"{source} {host!r} is no address peers can dial: "
            "use a host name or an IPv4 address that peers can reach"
        )
    return host


def _passes_endpoint_rule(host: str) -> bool:
    """True if ``host`` passes ``validate_tcp_endpoint`` under a placeholder port.

    Loopback is allowed here.
    """
    try:
        validate_tcp_endpoint(f"tcp://{host}:{_ANY_PORT}")
    except ProtocolError:
        return False
    return True
