"""Network mesh simulation for baseline vs Gossipsub 1.4."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from messages import GossipMessage, ImReceivingMessage, PreambleMessage
from peer import Peer


@dataclass
class SimulationMetrics:
    """Holds aggregate and per-peer results for a single simulation run."""

    total_forwards: int
    total_duplicates: int
    total_bytes_sent: int
    delivered_peers: int
    peers: dict[str, Peer]


class GossipMesh:
    """Manages peers, topology, async delivery, and metric accounting."""

    def __init__(self, size_threshold: int, assumed_bandwidth_bytes_per_ms: float) -> None:
        """Initialize fixed topology and configurable large-message parameters."""
        self.size_threshold = size_threshold
        self.assumed_bandwidth_bytes_per_ms = assumed_bandwidth_bytes_per_ms
        self.total_bytes_sent = 0
        self.warnings: list[str] = []
        self.peers = self._build_fixed_topology()

    def _build_fixed_topology(self) -> dict[str, Peer]:
        """Create the reproducible 5-peer topology required by the prompt."""
        return {
            "PeerA": Peer("PeerA", ["PeerB", "PeerC"]),
            "PeerB": Peer("PeerB", ["PeerA", "PeerC", "PeerD"]),
            "PeerC": Peer("PeerC", ["PeerA", "PeerB", "PeerE"]),
            "PeerD": Peer("PeerD", ["PeerB", "PeerE"]),
            "PeerE": Peer("PeerE", ["PeerC", "PeerD"]),
        }

    def log_warning(self, message: str) -> None:
        """Store warning logs for ordering-safe printing after simulation."""
        self.warnings.append(message)

    async def deliver_preamble(self, from_peer: str, to_peer: str, msg: PreambleMessage) -> None:
        """Asynchronously deliver PREAMBLE and track control-plane bytes."""
        await asyncio.sleep(0)
        self.total_bytes_sent += msg.wire_size_bytes()
        await self.peers[to_peer].receive_preamble(msg, self)

    async def deliver_imreceiving(self, from_peer: str, to_peer: str, msg: ImReceivingMessage) -> None:
        """Asynchronously deliver IMRECEIVING and track control-plane bytes."""
        await asyncio.sleep(0)
        self.total_bytes_sent += msg.wire_size_bytes()
        await self.peers[to_peer].receive_imreceiving(msg, self)

    async def deliver_gossip(
        self, from_peer: str, to_peer: str, msg: GossipMessage, use_gossipsub_14: bool
    ) -> None:
        """Asynchronously deliver full payload and track data-plane bytes."""
        await asyncio.sleep(0)
        self.total_bytes_sent += msg.wire_size_bytes()
        await self.peers[to_peer].receive_gossip(from_peer, msg, self, use_gossipsub_14)

    async def run(self, publisher_id: str, payload: bytes, use_gossipsub_14: bool) -> SimulationMetrics:
        """Run publish/propagation cycle for baseline or 1.4 control-augmented flow."""
        message_id = __import__("hashlib").sha256(payload).hexdigest()
        publisher = self.peers[publisher_id]
        publisher.received_messages.add(message_id)
        msg = GossipMessage(message_id=message_id, payload=payload, sender_id=publisher_id)

        if use_gossipsub_14 and len(payload) > self.size_threshold:
            duration_ms = len(payload) / self.assumed_bandwidth_bytes_per_ms
            preamble = PreambleMessage(message_id, len(payload), duration_ms, publisher_id)
            for neighbor in publisher.mesh_members:
                await self.deliver_preamble(publisher_id, neighbor, preamble)

        await publisher.forward_message(None, msg, self, use_gossipsub_14)
        await asyncio.sleep(0)

        return SimulationMetrics(
            total_forwards=sum(peer.forward_count for peer in self.peers.values()),
            total_duplicates=sum(peer.duplicate_count for peer in self.peers.values()),
            total_bytes_sent=self.total_bytes_sent,
            delivered_peers=sum(1 for peer in self.peers.values() if message_id in peer.received_messages),
            peers=self.peers,
        )
