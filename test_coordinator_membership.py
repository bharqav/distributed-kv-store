import unittest

from coordinator import Coordinator


class CoordinatorMembershipTests(unittest.TestCase):
    def test_update_membership_rebuilds_ring(self) -> None:
        c = Coordinator(
            {"n1": "127.0.0.1:1", "n2": "127.0.0.1:2"},
            replication_factor=2,
            vnodes=16,
            default_r=1,
            default_w=1,
        )
        before = {x[0] for x in c.owners_for("any-key")}
        self.assertTrue(before.issubset({"n1", "n2"}))

        c.update_membership({"n1": "127.0.0.1:1", "n3": "127.0.0.1:3"})
        after = {x[0] for x in c.owners_for("any-key")}
        self.assertNotIn("n2", after)
        self.assertIn("n1", after)
        self.assertIn("n3", after)

    def test_replication_factor_caps_when_shrinking_cluster(self) -> None:
        c = Coordinator(
            {"n1": "a:1", "n2": "b:2", "n3": "c:3"},
            replication_factor=3,
            vnodes=8,
            default_r=2,
            default_w=2,
        )
        c.update_membership({"n1": "a:1"})
        self.assertEqual(c.replication_factor, 1)
        self.assertEqual(len(c.nodes), 1)


if __name__ == "__main__":
    unittest.main()
