"""Table-driven unit tests for ConsistentHashRing."""

from __future__ import annotations

import unittest

from dkvs.routing.ring import ConsistentHashRing


class ConsistentHashRingTests(unittest.TestCase):
    def test_owner_is_stable_for_same_key(self) -> None:
        ring = ConsistentHashRing(["n1", "n2", "n3"], vnodes=64)
        o1 = ring.owner("user:12345")
        o2 = ring.owner("user:12345")
        self.assertEqual(o1, o2)
        self.assertIn(o1, ("n1", "n2", "n3"))

    def test_owners_for_replication_are_unique(self) -> None:
        ring = ConsistentHashRing(["n1", "n2", "n3"], vnodes=64)
        owners = ring.owners_for("session:abc", replication_factor=3)
        self.assertEqual(len(owners), 3)
        self.assertEqual(len(set(owners)), 3)

    def test_replication_factor_caps_at_available_nodes(self) -> None:
        ring = ConsistentHashRing(["n1", "n2"], vnodes=64)
        owners = ring.owners_for("k1", replication_factor=10)
        self.assertEqual(len(owners), 2)
        self.assertEqual(set(owners), {"n1", "n2"})

    def test_invalid_arguments(self) -> None:
        with self.assertRaises(ValueError):
            ConsistentHashRing([], vnodes=64)
        with self.assertRaises(ValueError):
            ConsistentHashRing(["n1"], vnodes=0)

        ring = ConsistentHashRing(["n1"], vnodes=10)
        with self.assertRaises(ValueError):
            ring.owners_for("k", replication_factor=0)

    def test_table_driven_node_distribution(self) -> None:
        """Verify that keys distribute across available nodes without extreme hotspots."""
        nodes = ["shard-a", "shard-b", "shard-c", "shard-d"]
        ring = ConsistentHashRing(nodes, vnodes=128)
        counts = dict.fromkeys(nodes, 0)
        for i in range(1000):
            owner = ring.owner(f"key:{i}")
            counts[owner] += 1
        for node, count in counts.items():
            # With 128 vnodes across 4 nodes and 1000 keys, each node should roughly get 250 keys.
            # We assert each gets at least 10% (100) and at most 50% (500).
            self.assertGreater(count, 100, f"node {node} under-assigned: {count}")
            self.assertLess(count, 500, f"node {node} over-assigned: {count}")


if __name__ == "__main__":
    unittest.main()
