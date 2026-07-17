"""Table-driven unit tests for HybridLogicalClock (HLC)."""

from __future__ import annotations

import unittest

from dkvs.clock.hlc import HybridLogicalClock, hlc_compare


class HybridLogicalClockTests(unittest.TestCase):
    def test_hlc_compare_table(self) -> None:
        test_cases = [
            ((100, 0), (100, 0), 0),
            ((101, 0), (100, 5), 1),
            ((100, 5), (101, 0), -1),
            ((100, 2), (100, 1), 1),
            ((100, 1), (100, 2), -1),
        ]
        for a, b, expected in test_cases:
            with self.subTest(a=a, b=b):
                self.assertEqual(hlc_compare(a, b), expected)

    def test_tick_advances_physical(self) -> None:
        c = HybridLogicalClock()
        pt, l = c.tick(1000)
        self.assertEqual(pt, 1000)
        self.assertEqual(l, 0)

    def test_tick_monotonic_when_wall_clock_stuck(self) -> None:
        c = HybridLogicalClock(pt=1000, l=0)
        pt, l = c.tick(1000)
        self.assertEqual(pt, 1000)
        self.assertEqual(l, 1)
        pt2, l2 = c.tick(1000)
        self.assertEqual(pt2, 1000)
        self.assertEqual(l2, 2)

    def test_observe_remote_table(self) -> None:
        cases = [
            # (local_pt, local_l, remote_pt, remote_l, expected_pt, expected_l)
            (100, 2, 150, 0, 150, 1),  # Remote ahead in physical time
            (150, 2, 100, 5, 150, 3),  # Local ahead in physical time
            (100, 3, 100, 7, 100, 8),  # Physical equal, remote logical higher
            (100, 7, 100, 3, 100, 8),  # Physical equal, local logical higher
        ]
        for l_pt, l_l, r_pt, r_l, e_pt, e_l in cases:
            with self.subTest(local=(l_pt, l_l), remote=(r_pt, r_l)):
                clock = HybridLogicalClock(pt=l_pt, l=l_l)
                pt, l = clock.observe_remote(r_pt, r_l)
                self.assertEqual(pt, e_pt)
                self.assertEqual(l, e_l)


if __name__ == "__main__":
    unittest.main()
