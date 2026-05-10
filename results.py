"""Result formatting for baseline vs Gossipsub 1.4 comparison."""

from mesh import SimulationMetrics


def kb(value: int) -> float:
    """Convert bytes to KB for human-readable output."""
    return value / 1024.0


def print_report(
    message_size_bytes: int,
    threshold_bytes: int,
    baseline: SimulationMetrics,
    improved: SimulationMetrics,
) -> None:
    """Print side-by-side metrics and delivery completeness for both protocol modes."""
    duplicate_reduction = 0.0
    if baseline.total_duplicates:
        duplicate_reduction = 100.0 * (
            (baseline.total_duplicates - improved.total_duplicates) / baseline.total_duplicates
        )
    bandwidth_saved = baseline.total_bytes_sent - improved.total_bytes_sent
    bandwidth_saved_pct = 100.0 * bandwidth_saved / baseline.total_bytes_sent

    print("============================================")
    print("Gossipsub 1.4 Large Message Handling - PoC")
    print("============================================\n")
    print(
        f"Message size: {kb(message_size_bytes):.0f} KB (above {kb(threshold_bytes):.0f} KB threshold)"
    )
    print("Network: 5 peers, publisher = PeerA\n")
    print("--- Baseline (no Gossipsub 1.4) ---")
    print(f"Total forwards:        {baseline.total_forwards}")
    print(f"Total duplicates:      {baseline.total_duplicates}")
    print(f"Total bytes sent:      {kb(baseline.total_bytes_sent):.1f} KB\n")
    print(f"Peers delivered:       {baseline.delivered_peers}/{len(baseline.peers)}\n")
    print("--- Gossipsub 1.4 (PREAMBLE + IMRECEIVING) ---")
    print(f"Total forwards:        {improved.total_forwards}")
    print(f"Total duplicates:      {improved.total_duplicates}")
    print(f"Total bytes sent:      {kb(improved.total_bytes_sent):.1f} KB\n")
    print(f"Peers delivered:       {improved.delivered_peers}/{len(improved.peers)}\n")
    print("--- Improvement ---")
    print(f"Duplicate reduction:   {duplicate_reduction:.1f}%")
    print(f"Bandwidth saved:       {kb(bandwidth_saved):.1f} KB ({bandwidth_saved_pct:.1f}%)\n")
    print("Per-peer breakdown:")
    for peer_id in sorted(improved.peers.keys()):
        base_peer = baseline.peers[peer_id]
        improved_peer = improved.peers[peer_id]
        print(
            f"{peer_id}  - baseline forwarded: {base_peer.forward_count}, "
            f"improved forwarded: {improved_peer.forward_count}, "
            f"duplicates received: {improved_peer.duplicate_count}, "
            f"suppressed: {len(improved_peer.suppressed_messages)}"
        )
