"""
Consistent Hash Ring with Virtual Nodes (`ConsistentHashRing`).

Why Consistent Hashing?
When sharding keys across `N` storage nodes, naive modular hashing (`hash(key) % N`)
causes near-total key migration whenever a node is added or removed (`N -> N +/- 1`),
destroying cache locality and causing massive data rebalancing overhead.

Consistent hashing maps both keys and physical nodes onto a continuous token ring `[0, 2^64 - 1]`.
A key is stored on the first node whose token is greater than or equal to `hash(key)`.
When a node joins or leaves, only roughly `1/N` of keys need to move.

Why Virtual Nodes (`vnodes`)?
If each physical node has only 1 token on the ring, token spacing is highly uneven,
resulting in hotspot nodes handling disproportionate traffic. Assigning `vnodes` (e.g. 64)
interleaves virtual tokens across the ring, producing an even statistical load distribution
and allowing heterogeneous capacity weighting.
"""

from __future__ import annotations

import bisect
import hashlib

__all__ = ["ConsistentHashRing"]


def _hash_u64(value: str) -> int:
    """Compute unsigned 64-bit integer token from SHA-256 digest of `value`."""
    digest = hashlib.sha256(value.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


class ConsistentHashRing:
    """
    Consistent hash ring supporting virtual nodes (`vnodes`) and replica set generation.
    """

    def __init__(self, nodes: list[str], vnodes: int = 64) -> None:
        if not nodes:
            raise ValueError("at least one node required")
        if vnodes < 1:
            raise ValueError("vnodes must be >= 1")
        self.nodes = sorted(set(nodes))
        self.vnodes = vnodes
        self.tokens: list[int] = []
        self.owners: list[str] = []
        self._build()

    def _build(self) -> None:
        """Populate sorted token array and parallel owner array."""
        slots: list[tuple[int, str]] = []
        for node in self.nodes:
            for i in range(self.vnodes):
                token = _hash_u64(f"{node}#{i}")
                slots.append((token, node))
        slots.sort(key=lambda pair: pair[0])
        self.tokens = [t for t, _ in slots]
        self.owners = [node for _, node in slots]

    def owner(self, key: str) -> str:
        """Return the primary physical node responsible for storing `key`."""
        h = _hash_u64(key)
        idx = bisect.bisect_left(self.tokens, h)
        if idx == len(self.tokens):
            idx = 0
        return self.owners[idx]

    def owners_for(self, key: str, replication_factor: int) -> list[str]:
        """
        Return up to `replication_factor` distinct physical nodes responsible for `key`.
        Walks clockwise around the ring skipping duplicate physical nodes.
        """
        if replication_factor < 1:
            raise ValueError("replication_factor must be >= 1")
        needed = min(replication_factor, len(self.nodes))
        h = _hash_u64(key)
        idx = bisect.bisect_left(self.tokens, h)
        if idx == len(self.tokens):
            idx = 0
        selected: list[str] = []
        seen: set[str] = set()
        cursor = idx
        while len(selected) < needed:
            node = self.owners[cursor]
            if node not in seen:
                selected.append(node)
                seen.add(node)
            cursor = (cursor + 1) % len(self.owners)
        return selected

    def __len__(self) -> int:
        """Return the number of physical nodes in the ring."""
        return len(self.nodes)

    def __repr__(self) -> str:
        return (
            f"ConsistentHashRing(nodes={self.nodes!r}, vnodes={self.vnodes}, "
            f"tokens={len(self.tokens)})"
        )
