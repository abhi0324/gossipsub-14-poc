"""Peer behavior for baseline and Gossipsub 1.4 simulations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Dict, Set

from messages import GossipMessage, ImReceivingMessage, PreambleMessage

if TYPE_CHECKING:
    from mesh import GossipMesh


@dataclass
class Peer:
    """A mesh peer implementing message-control behavior from Gossipsub 1.4."""

    peer_id: str
    mesh_members: list[str]
    received_messages: Set[str] = field(default_factory=set)
    suppressed_messages: Set[str] = field(default_factory=set)
    forward_count: int = 0
    duplicate_count: int = 0
    forwarded_messages: Set[str] = field(default_factory=set)
    suppress_targets_by_message: Dict[str, Set[str]] = field(default_factory=dict)

    async def receive_preamble(self, preamble: PreambleMessage, mesh: "GossipMesh") -> None:
        """Handle PREAMBLE by immediately broadcasting IMRECEIVING (control step 1.4-a)."""
        await asyncio.sleep(0)
        imr = ImReceivingMessage(message_id=preamble.message_id, sender_id=self.peer_id)
        # Send IMRECEIVING early so peers suppress before payload fanout starts.
        for neighbor in self.mesh_members:
            if neighbor != preamble.sender_id:
                await mesh.deliver_imreceiving(self.peer_id, neighbor, imr)

    async def receive_imreceiving(self, msg: ImReceivingMessage, mesh: "GossipMesh") -> None:
        """Record directional suppression when a neighbor advertises in-progress reception (1.4-b)."""
        await asyncio.sleep(0)
        if msg.message_id in self.forwarded_messages:
            # Edge case required by prompt: IMRECEIVING arrived too late for this peer.
            mesh.log_warning(
                f"[WARN] {self.peer_id} got IMRECEIVING for {msg.message_id} after forwarding."
            )
        self.suppressed_messages.add(msg.message_id)
        # IMRECEIVING means "do not forward this message to me", not "stop forwarding globally".
        self.suppress_targets_by_message.setdefault(msg.message_id, set()).add(msg.sender_id)

    async def receive_gossip(
        self,
        from_peer: str,
        message: GossipMessage,
        mesh: "GossipMesh",
        use_gossipsub_14: bool,
    ) -> None:
        """Receive payload, detect duplicates, then continue fanout with optional 1.4 suppression."""
        await asyncio.sleep(0)
        if message.message_id in self.received_messages:
            self.duplicate_count += 1
            return

        self.received_messages.add(message.message_id)

        await self.forward_message(from_peer, message, mesh, use_gossipsub_14)

    async def forward_message(
        self,
        from_peer: str | None,
        message: GossipMessage,
        mesh: "GossipMesh",
        use_gossipsub_14: bool,
    ) -> None:
        """Forward payload to eligible neighbors while honoring IMRECEIVING exclusions (1.4-c)."""
        await asyncio.sleep(0)
        self.forward_count += 1
        self.forwarded_messages.add(message.message_id)
        suppressed_targets = self.suppress_targets_by_message.get(message.message_id, set())
        for neighbor in self.mesh_members:
            # Skip reverse edge and peers that explicitly announced active receipt.
            if neighbor != from_peer and neighbor not in suppressed_targets:
                await mesh.deliver_gossip(self.peer_id, neighbor, message, use_gossipsub_14)
