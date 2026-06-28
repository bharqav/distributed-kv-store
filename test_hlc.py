import unittest

from hlc import HybridLogicalClock, hlc_compare


class HlcCompareTests(unittest.TestCase):
    def test_compare_physical_then_logical(self) -> None:
        self.assertGreater(hlc_compare((20, 0), (10, 99)), 0)
        self.assertLess(hlc_compare((10, 1), (10, 2)), 0)
        self.assertEqual(hlc_compare((5, 3), (5, 3)), 0)


class HybridLogicalClockTests(unittest.TestCase):
    def test_tick_monotonic(self) -> None:
        c = HybridLogicalClock()
        a = c.tick(1000)
        b = c.tick(1000)
        self.assertEqual(a[0], 1000)
        self.assertEqual(b[0], 1000)
        self.assertGreater(b[1], a[1])

    def test_tick_advances_physical(self) -> None:
        c = HybridLogicalClock()
        a = c.tick(100)
        b = c.tick(200)
        self.assertEqual(b[0], 200)
        self.assertEqual(b[1], 0)

    def test_observe_remote(self) -> None:
        c = HybridLogicalClock()
        c.tick(100)
        t = c.observe_remote(500, 3)
        self.assertEqual(t[0], 500)


if __name__ == "__main__":
    unittest.main()
