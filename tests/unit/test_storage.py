"""
Unit tests for StorageEngine: tombstone semantics, HLC causal ordering,
LWW fallback, WAL crash-recovery, and persist/load round-trips.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dkvs.clock.hlc import HybridLogicalClock
from dkvs.storage.engine import StorageEngine
from dkvs.storage.entry import LogEntry


def _engine(tmp: Path, node_id: str = "n1") -> StorageEngine:
    return StorageEngine(node_id=node_id, data_dir=tmp)


def _put_entry(term: int, key: str, value: str, ts: int, hlc: tuple[int, int] | None = None) -> LogEntry:
    hlc_pt, hlc_l = hlc if hlc else (None, None)
    return LogEntry(term=term, op="put", key=key, value=value, client_ts=ts, hlc_pt=hlc_pt, hlc_l=hlc_l)


def _del_entry(term: int, key: str, ts: int) -> LogEntry:
    return LogEntry(term=term, op="delete", key=key, client_ts=ts)


class TestStorageEnginePersistence(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_persist_and_reload(self) -> None:
        eng = _engine(self.data_dir)
        eng.current_term = 7
        eng.voted_for = "n2"
        eng.append_entry(_put_entry(7, "x", "hello", ts=100))
        eng.commit_index = 0
        eng.apply_commits()
        eng.persist()

        eng2 = _engine(self.data_dir)
        self.assertEqual(eng2.current_term, 7)
        self.assertEqual(eng2.voted_for, "n2")
        self.assertEqual(len(eng2.log), 1)
        self.assertEqual(eng2.kv["x"]["v"], "hello")
        self.assertEqual(eng2.commit_index, 0)

    def test_wal_recovery_after_crash(self) -> None:
        """WAL entries written after last checkpoint must be replayed on reload."""
        eng = _engine(self.data_dir)
        eng.current_term = 1
        eng.append_entry(_put_entry(1, "a", "1", ts=10))
        eng.commit_index = 0
        eng.apply_commits()
        eng.persist()  # checkpoint — WAL is truncated here

        # Simulate entries appended after last checkpoint (WAL not checkpointed).
        eng.append_entry(_put_entry(1, "b", "2", ts=20))
        # Do NOT call persist() — simulates a crash before checkpoint.

        eng2 = _engine(self.data_dir)
        self.assertEqual(len(eng2.log), 2, "WAL entry must be replayed")
        # "b" is in log but not committed — kv should not have it yet.
        self.assertNotIn("b", eng2.kv)

    def test_forced_persist_overwrites_cached_state(self) -> None:
        eng = _engine(self.data_dir)
        eng.persist()
        eng.current_term = 99
        eng.persist(force=True)
        eng2 = _engine(self.data_dir)
        self.assertEqual(eng2.current_term, 99)


class TestStorageEngineTombstones(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_delete_creates_tombstone(self) -> None:
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "v", ts=100))
        eng.append_entry(_del_entry(1, "k", ts=200))
        eng.commit_index = 1
        eng.apply_commits()

        record = eng.kv.get("k")
        self.assertIsNotNone(record)
        self.assertIsNone(record["v"], "deleted key must have None value (tombstone)")
        self.assertEqual(record["ts"], 200)

    def test_put_after_delete_resurrects_key(self) -> None:
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "v1", ts=100))
        eng.append_entry(_del_entry(1, "k", ts=200))
        eng.append_entry(_put_entry(1, "k", "v2", ts=300))
        eng.commit_index = 2
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "v2")

    def test_stale_delete_does_not_overwrite_newer_put(self) -> None:
        """A delete with an older client_ts must not overwrite a newer put."""
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "fresh", ts=500))
        eng.append_entry(_del_entry(1, "k", ts=100))  # older timestamp
        eng.commit_index = 1
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "fresh", "stale delete must not win over newer put")


class TestStorageEngineHLCOrdering(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_hlc_higher_pt_wins(self) -> None:
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "old", ts=100, hlc=(1000, 0)))
        eng.append_entry(_put_entry(1, "k", "new", ts=50, hlc=(2000, 0)))
        eng.commit_index = 1
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "new", "HLC with higher pt must win regardless of client_ts")

    def test_hlc_higher_logical_breaks_tie(self) -> None:
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "first", ts=100, hlc=(1000, 1)))
        eng.append_entry(_put_entry(1, "k", "second", ts=100, hlc=(1000, 5)))
        eng.commit_index = 1
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "second")

    def test_hlc_entry_beats_lww_entry(self) -> None:
        """An HLC-timestamped entry always beats an LWW-only entry."""
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "lww", ts=9999))
        eng.append_entry(_put_entry(1, "k", "hlc", ts=1, hlc=(500, 0)))
        eng.commit_index = 1
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "hlc")

    def test_lww_entry_does_not_beat_hlc_entry(self) -> None:
        """Once a key has an HLC record, a plain LWW entry cannot overwrite it."""
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "k", "hlc", ts=1, hlc=(500, 0)))
        eng.append_entry(_put_entry(1, "k", "lww", ts=9999))
        eng.commit_index = 1
        eng.apply_commits()
        self.assertEqual(eng.kv["k"]["v"], "hlc")


class TestStorageEngineAppendAndRewrite(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_append_returns_correct_index(self) -> None:
        eng = _engine(self.data_dir)
        i0 = eng.append_entry(_put_entry(1, "a", "1", ts=10))
        i1 = eng.append_entry(_put_entry(1, "b", "2", ts=20))
        self.assertEqual(i0, 0)
        self.assertEqual(i1, 1)

    def test_rewrite_wal_after_truncation(self) -> None:
        eng = _engine(self.data_dir)
        eng.append_entry(_put_entry(1, "a", "1", ts=10))
        eng.append_entry(_put_entry(1, "b", "2", ts=20))
        eng.log = eng.log[:1]
        eng.rewrite_wal()
        # Reload should see only 1 entry from WAL
        eng2 = _engine(self.data_dir)
        self.assertEqual(len(eng2.log), 1)


if __name__ == "__main__":
    unittest.main()
