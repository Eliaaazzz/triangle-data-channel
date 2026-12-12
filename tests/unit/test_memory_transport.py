"""The in memory transport satisfies the transport contract."""

from __future__ import annotations

import pytest

from common.pubsub.base import Transport
from common.pubsub.memory import MemoryNetwork
from tests.transport_contract import TOPIC, Endpoint, TransportContract, link_up


class TestMemoryTransport(TransportContract):
    """The shared transport contract, run against the in memory transport, plus three checks that
    only it needs.
    """

    @pytest.fixture
    def transport(self, network: MemoryNetwork) -> Transport:
        """The in memory transport that the contract tests run on."""
        return network.transport()

    async def test_blocked_direction_drops_frames(
        self, network: MemoryNetwork, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """Frames sent in a direction that the network has blocked are dropped.

        Frames flow again once it is unblocked.
        """
        publisher, subscriber = await self.pair(transport, nodes)
        await subscriber.subscribe(publisher)
        await link_up(publisher, subscriber)
        network.block(publisher.address, subscriber.address)
        await publisher.node.publish(TOPIC, b"{}", b"lost")
        network.unblock(publisher.address, subscriber.address)
        await publisher.node.publish(TOPIC, b"{}", b"kept")
        from tests.helpers import eventually

        await eventually(lambda: subscriber.payloads() == [b"kept"])

    async def test_endpoints_look_like_real_ones(
        self, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """A started in memory node reports an address that passes the same check as a real TCP
        endpoint.
        """
        from common.protocol import validate_tcp_endpoint

        endpoint = await self.make(transport, nodes).start()
        assert validate_tcp_endpoint(endpoint.address) == endpoint.address

    async def test_node_count_tracks_bound_nodes(
        self, network: MemoryNetwork, transport: Transport, nodes: list[Endpoint]
    ) -> None:
        """The network counts a node from the time it is started until it is closed."""
        endpoint = await self.make(transport, nodes).start()
        assert network.node_count == 1
        await endpoint.node.close()
        assert network.node_count == 0
