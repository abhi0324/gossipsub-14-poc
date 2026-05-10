# Gossipsub 1.4 PREAMBLE + IMRECEIVING PoC

This prototype simulates the duplicate-forwarding problem for large Gossipsub messages and demonstrates how the proposed `PREAMBLE` and `IMRECEIVING` control flow reduces duplicate payload transmissions.

## What this demonstrates

- **Baseline mode**: peers forward large payloads without coordination, creating duplicate transfers.
- **Gossipsub 1.4 mode**: publisher sends `PREAMBLE` before payload; receivers immediately send `IMRECEIVING` to neighbors; peers suppress forwarding *to announcing peers* for that `message_id`.
- **Measured metrics**:
  - total forwards
  - total duplicates received
  - total bytes sent (payload + control messages in 1.4 mode)
  - delivered peers (to confirm dissemination still completes)

## Files

- `messages.py`: dataclasses for `PreambleMessage`, `ImReceivingMessage`, `GossipMessage` + proto3 schema comment.
- `peer.py`: peer-level protocol logic, suppression state, duplicate accounting.
- `mesh.py`: fixed 5-peer topology, async delivery, run orchestration, aggregate metrics.
- `results.py`: readable side-by-side report formatter.
- `simulation.py`: configuration constants and main entrypoint.

## Mapping to the Gossipsub 1.4 proposal

- `PREAMBLE` is sent before any large payload transfer starts.
- `IMRECEIVING` is sent immediately on PREAMBLE receipt to signal in-progress reception.
- Any peer that receives `IMRECEIVING` suppresses forwarding to that sender for the `message_id`.
- If a peer receives `IMRECEIVING` after it already forwarded, a warning is logged (race edge case).

## Run

```bash
python3 simulation.py
```

## Output interpretation

You will see:

- Baseline totals
- Gossipsub 1.4 totals
- computed improvement (duplicate reduction + bandwidth saved)
- per-peer breakdown including suppression counts

The fixed topology is:

- PeerA -> PeerB, PeerC
- PeerB -> PeerA, PeerC, PeerD
- PeerC -> PeerA, PeerB, PeerE
- PeerD -> PeerB, PeerE
- PeerE -> PeerC, PeerD

Constants at the top of `simulation.py` let you change threshold, assumed bandwidth, and payload size for additional experiments.
