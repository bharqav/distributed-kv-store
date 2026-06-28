import tempfile
import unittest
from pathlib import Path

from wal import RaftWAL


class RaftWALTests(unittest.TestCase):
    def test_truncate_after_rewrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "w.wal"
            w = RaftWAL(p)
            w.append({"a": 1})
            w.append({"a": 2})
            self.assertEqual(len(w.read_all()), 2)
            w.truncate()
            self.assertEqual(w.read_all(), [])
            w.rewrite([{"b": 3}])
            self.assertEqual(w.read_all(), [{"b": 3}])


if __name__ == "__main__":
    unittest.main()
