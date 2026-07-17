"""Table-driven unit tests for RaftWAL."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dkvs.storage.entry import LogEntry
from dkvs.storage.wal import RaftWAL


class RaftWALTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.wal_path = Path(self.tmpdir.name) / "test.raft.wal"

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_append_and_read_all(self) -> None:
        wal = RaftWAL(self.wal_path)
        e1 = LogEntry(term=1, op="put", key="k1", value="v1", client_ts=100)
        e2 = LogEntry(term=1, op="delete", key="k2", client_ts=101)
        wal.append(e1)
        wal.append(e2)

        raw = wal.read_all()
        self.assertEqual(len(raw), 2)
        self.assertEqual(raw[0]["key"], "k1")
        self.assertEqual(raw[0]["value"], "v1")
        self.assertEqual(raw[1]["op"], "delete")

    def test_truncate_and_rewrite(self) -> None:
        wal = RaftWAL(self.wal_path)
        wal.append(LogEntry(term=1, op="put", key="k1", value="v1", client_ts=100))
        wal.truncate()
        self.assertEqual(wal.read_all(), [])

        entries = [
            LogEntry(term=2, op="put", key="k3", value="v3", client_ts=200),
            LogEntry(term=2, op="put", key="k4", value="v4", client_ts=201),
        ]
        wal.rewrite(entries)
        read_back = wal.read_all()
        self.assertEqual(len(read_back), 2)
        self.assertEqual(read_back[0]["key"], "k3")
        self.assertEqual(read_back[1]["key"], "k4")

    def test_partial_write_or_corruption_recovery(self) -> None:
        """Verify WAL stops cleanly at partial or corrupted trailing line without crashing."""
        wal = RaftWAL(self.wal_path)
        wal.append(LogEntry(term=1, op="put", key="valid", value="1", client_ts=10))
        with self.wal_path.open("a", encoding="utf-8") as f:
            f.write('{"term": 1, "op": "put", "key": "broken"\n')  # missing closing brace
        raw = wal.read_all()
        self.assertEqual(len(raw), 1)
        self.assertEqual(raw[0]["key"], "valid")


if __name__ == "__main__":
    unittest.main()
