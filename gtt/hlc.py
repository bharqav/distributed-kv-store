"""
Hybrid Logical Clock (HLC) — optional ordering for cross-replica merge.

When enabled on storage nodes (DKVS_HLC=1), the Raft leader stamps each put/delete
with (physical_ms, logical). Coordinator merge prefers HLC over raw client_ts when
all consulted replicas return HLC fields (otherwise falls back to LWW on client_ts).

This reduces lost updates vs wall-clock-only LWW under skew; it does not provide
full causal consistency without per-client session vectors.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from threading import Lock


def hlc_compare(a: tuple[int, int], b: tuple[int, int]) -> int:
    """Return >0 if a > b, <0 if a < b, 0 if equal."""
    if a[0] != b[0]:
        return (a[0] > b[0]) - (a[0] < b[0])
    return (a[1] > b[1]) - (a[1] < b[1])


@dataclass
class HybridLogicalClock:
    """
    Per-node HLC. tick() advances time; observe_remote() merges a timestamp seen
    elsewhere (e.g. future: cross-region writes).
    """

    pt: int = 0
    l: int = 0
    _lock: Lock = field(default_factory=Lock)

    def tick(self, wall_ms: int | None = None) -> tuple[int, int]:
        with self._lock:
            now = int(time.time() * 1000) if wall_ms is None else wall_ms
            if now > self.pt:
                self.pt = now
                self.l = 0
            else:
                self.l += 1
            return self.pt, self.l

    def observe_remote(self, remote_pt: int, remote_l: int) -> tuple[int, int]:
        with self._lock:
            self.pt = max(self.pt, remote_pt)
            if self.pt == remote_pt:
                self.l = max(self.l, remote_l) + 1
            else:
                self.l += 1
            return self.pt, self.l
