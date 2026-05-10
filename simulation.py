"""Run baseline and Gossipsub 1.4 PoC simulations with asyncio."""

import asyncio

from mesh import GossipMesh
from results import print_report

# Configurable constants for experimentation.
SIZE_THRESHOLD = 200 * 1024
ASSUMED_BANDWIDTH_BYTES_PER_MS = 1000.0  # ~1 MB/s represented as 1000 bytes/ms.
MESSAGE_SIZE_BYTES = 500 * 1024
PUBLISHER_ID = "PeerA"


async def run_once(use_gossipsub_14: bool) -> tuple:
    """Run one simulation mode and return metrics plus any warning logs."""
    mesh = GossipMesh(
        size_threshold=SIZE_THRESHOLD,
        assumed_bandwidth_bytes_per_ms=ASSUMED_BANDWIDTH_BYTES_PER_MS,
    )
    payload = b"x" * MESSAGE_SIZE_BYTES
    metrics = await mesh.run(PUBLISHER_ID, payload, use_gossipsub_14=use_gossipsub_14)
    return metrics, mesh.warnings


async def main() -> None:
    """Execute both modes and print a comparative report for the PoC."""
    baseline_metrics, baseline_warnings = await run_once(use_gossipsub_14=False)
    improved_metrics, improved_warnings = await run_once(use_gossipsub_14=True)
    print_report(MESSAGE_SIZE_BYTES, SIZE_THRESHOLD, baseline_metrics, improved_metrics)
    if baseline_warnings or improved_warnings:
        print("\nWarnings:")
        for warning in baseline_warnings + improved_warnings:
            print(warning)


if __name__ == "__main__":
    asyncio.run(main())
