"""
Hybrid Logical Clock (HLC) Implementation.

Why HLC?
In distributed storage systems across multiple physical nodes, physical wall-clock time
subjected to NTP synchronization can suffer from clock skew and jumps. If systems rely
purely on physical timestamps (`client_ts` Last-Write-Wins), clock skew can cause lost
updates (a write on a node with a lagging clock is overwritten or ignored by an older write
from a node with a fast clock).

HLC solves this by combining physical time (`pt` in milliseconds) with a logical counter (`l`).
- When a node creates an event (`tick`), it advances physical time if `now > pt`, or increments `l`.
- When a node observes a timestamp from another node (`observe_remote`), it takes `max(local_pt, remote_pt)`
  and increments `l` if physical timestamps are equal, ensuring causality is preserved: if event A
  causally precedes event B across nodes, `HLC(A) < HLC(B)` holds strictly.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from threading import Lock


def hlc_compare(a: tuple[int, int], b: tuple[int, int]) -> int:
    """
    Compare two HLC tuples `(pt, l)`.
    Returns >0 if a > b, <0 if a < b, and 0 if equal.
    First compares physical time (`pt`), then logical counter (`l`).
    """
    if a[0] != b[0]:
        return (a[0] > b[0]) - (a[0] < b[0])
    return (a[1] > b[1]) - (a[1] < b[1])


@dataclass
class HybridLogicalClock:
    """
    Thread-safe Hybrid Logical Clock instance for a storage node.
    Maintains current physical timestamp (`pt` in ms) and logical counter (`l`).
    """

    pt: int = 0
    l: int = 0
    _lock: Lock = field(default_factory=Lock, repr=False)

    def tick(self, wall_ms: int | None = None) -> tuple[int, int]:
        """
        Advance the clock for a locally generated event (e.g. PUT or DELETE).

        If `wall_ms` is greater than current `pt`, updates `pt` to `wall_ms` and resets `l` to 0.
        Otherwise, holds `pt` steady and increments logical counter `l` by 1.
        """
        with self._lock:
            now = int(time.time() * 1000) if wall_ms is None else wall_ms
            if now > self.pt:
                self.pt = now
                self.l = 0
            else:
                self.l += 1
            return self.pt, self.l

    def observe_remote(self, remote_pt: int, remote_l: int) -> tuple[int, int]:
        """
        Update local clock upon receiving a timestamped message from a remote peer.

        Ensures local HLC is strictly greater than both previous local HLC and remote HLC,
        guaranteeing causal consistency for future events generated on this node.
        """
        with self._lock:
            if remote_pt > self.pt:
                self.pt = remote_pt
                self.l = remote_l + 1
            elif remote_pt == self.pt:
                self.l = max(self.l, remote_l) + 1
            else:
                # Local physical clock is ahead of remote; just increment logical counter
                self.l += 1
            return self.pt, self.l
