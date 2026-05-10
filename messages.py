"""Message dataclasses for the Gossipsub 1.4 PoC.

// proto3 wire format for Gossipsub 1.4 control messages
// Would be added to extensions.proto in libp2p/specs
syntax = "proto3";

message Preamble {
  string message_id = 1;
  uint64 message_length = 2;
  float estimated_duration_ms = 3;
  string sender_id = 4;
}

message ImReceiving {
  string message_id = 1;
  string sender_id = 2;
}
"""

from dataclasses import dataclass


@dataclass
class PreambleMessage:
    """Represents PREAMBLE sent before large payload forwarding."""

    message_id: str
    message_length: int
    estimated_duration_ms: float
    sender_id: str

    def wire_size_bytes(self) -> int:
        """Return an approximate byte size for simulation accounting."""
        return len(self.message_id) + 8 + 4 + len(self.sender_id)


@dataclass
class ImReceivingMessage:
    """Represents IMRECEIVING used to suppress duplicate forwards."""

    message_id: str
    sender_id: str

    def wire_size_bytes(self) -> int:
        """Return an approximate byte size for simulation accounting."""
        return len(self.message_id) + len(self.sender_id)


@dataclass
class GossipMessage:
    """Represents a full gossip payload transfer event."""

    message_id: str
    payload: bytes
    sender_id: str

    def wire_size_bytes(self) -> int:
        """Return the payload byte size used for bandwidth accounting."""
        return len(self.payload)
