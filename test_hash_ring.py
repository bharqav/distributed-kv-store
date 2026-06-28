import unittest

from hash_ring import ConsistentHashRing


class HashRingTests(unittest.TestCase):
    def test_owner_is_stable_for_same_key(self) -> None:
        ring = ConsistentHashRing(["n1", "n2", "n3"], vnodes=32)
        first = ring.owner("alpha")
        second = ring.owner("alpha")
        self.assertEqual(first, second)

    def test_owners_for_replication_are_unique(self) -> None:
        ring = ConsistentHashRing(["n1", "n2", "n3"], vnodes=32)
        owners = ring.owners_for("alpha", replication_factor=3)
        self.assertEqual(len(owners), 3)
        self.assertEqual(len(set(owners)), 3)

    def test_replication_factor_caps_at_nodes(self) -> None:
        ring = ConsistentHashRing(["n1", "n2"], vnodes=16)
        owners = ring.owners_for("beta", replication_factor=5)
        self.assertEqual(set(owners), {"n1", "n2"})


if __name__ == "__main__":
    unittest.main()
