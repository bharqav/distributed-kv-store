"""Table-driven unit tests for RaftNode, StorageEngine, and parse_nodes."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from dkvs.exceptions import ConfigurationError
from dkvs.routing.coordinator import parse_nodes
from dkvs.storage.engine import StorageEngine
from dkvs.storage.entry import LogEntry
from dkvs.storage.raft import RaftNode


class RaftTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.data_dir = Path(self.tmpdir.name)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_parse_nodes_table(self) -> None:
        cases = [
            ("n1=127.0.0.1:5001,n2=127.0.0.1:5002", {"n1": "127.0.0.1:5001", "n2": "127.0.0.1:5002"}),
            (" n1 = host:123 ", {"n1": "host:123"}),
        ]
        for spec, expected in cases:
            with self.subTest(spec=spec):
                self.assertEqual(parse_nodes(spec), expected)

        with self.assertRaises(ConfigurationError):
            parse_nodes("")
        with self.assertRaises(ConfigurationError):
            parse_nodes("invalid_no_equals")

    def test_log_entry_serialization(self) -> None:
        entry = LogEntry(term=3, op="put", key="k", value="v", client_ts=123, hlc_pt=1000, hlc_l=5)
        payload = entry.to_dict()
        restored = LogEntry.from_dict(payload)
        self.assertEqual(entry, restored)

    def test_storage_engine_persistence_and_recovery(self) -> None:
        eng = StorageEngine(node_id="n1", data_dir=self.data_dir)
        eng.current_term = 5
        eng.voted_for = "n1"
        eng.append_entry(LogEntry(term=5, op="put", key="x", value="100", client_ts=10))
        eng.commit_index = 0
        eng.apply_commits()
        eng.persist()

        # Load fresh engine from disk
        eng2 = StorageEngine(node_id="n1", data_dir=self.data_dir)
        self.assertEqual(eng2.current_term, 5)
        self.assertEqual(eng2.voted_for, "n1")
        self.assertEqual(len(eng2.log), 1)
        self.assertEqual(eng2.kv.get("x", {}).get("v"), "100")

    def test_raft_request_vote_logic(self) -> None:
        node = RaftNode(node_id="n1", bind="127.0.0.1:5001", peers={"n2": "127.0.0.1:5002"}, data_dir=self.data_dir)
        cases = [
            # (description, payload, expect_granted)
            (
                "higher term granted",
                {"term": 2, "candidate_id": "n2", "last_log_index": -1, "last_log_term": 0},
                True,
            ),
            (
                "same candidate re-vote granted",
                {"term": 2, "candidate_id": "n2", "last_log_index": -1, "last_log_term": 0},
                True,
            ),
        ]
        for desc, payload, expect in cases:
            with self.subTest(desc=desc):
                res = node.handle_request_vote(payload)
                self.assertEqual(res["vote_granted"], expect)

        # Lower term is always rejected
        res_low = node.handle_request_vote({"term": 1, "candidate_id": "n3", "last_log_index": -1, "last_log_term": 0})
        self.assertFalse(res_low["vote_granted"])

    def test_append_entries_consistency_check(self) -> None:
        node = RaftNode(node_id="n1", bind="127.0.0.1:5001", peers={}, data_dir=self.data_dir)
        node.engine.current_term = 1
        node.engine.append_entry(LogEntry(term=1, op="put", key="a", value="1", client_ts=10))

        # Correct prev_log_index/term — should succeed
        resp = node.handle_append_entries(
            {
                "term": 1,
                "leader_id": "n1",
                "prev_log_index": 0,
                "prev_log_term": 1,
                "entries": [],
                "leader_commit": 0,
            }
        )
        self.assertTrue(resp["success"])

        # Wrong prev_log_term — consistency check should fail
        resp2 = node.handle_append_entries(
            {
                "term": 1,
                "leader_id": "n1",
                "prev_log_index": 0,
                "prev_log_term": 99,  # wrong term
                "entries": [],
                "leader_commit": -1,
            }
        )
        self.assertFalse(resp2["success"])

    def test_wal_persistence_and_recovery(self) -> None:
        """Entries written to WAL between checkpoints must survive reload."""
        eng = StorageEngine(node_id="n1", data_dir=self.data_dir)
        eng.current_term = 3
        eng.append_entry(LogEntry(term=3, op="put", key="wal_key", value="wal_val", client_ts=50))
        # Deliberately do NOT persist — simulate crash before checkpoint.

        eng2 = StorageEngine(node_id="n1", data_dir=self.data_dir)
        self.assertEqual(len(eng2.log), 1, "WAL entry must survive reload")
        self.assertEqual(eng2.log[0].key, "wal_key")


if __name__ == "__main__":
    unittest.main()
