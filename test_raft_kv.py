from pathlib import Path
import tempfile
import unittest

from raft_kv import LogEntry, RaftNode, parse_cluster


class RaftKVTests(unittest.TestCase):
    def test_parse_cluster(self) -> None:
        bind, peers = parse_cluster("n1=127.0.0.1:5001,n2=127.0.0.1:5002", "n1")
        self.assertEqual(bind, "127.0.0.1:5001")
        self.assertEqual(peers, {"n2": "127.0.0.1:5002"})

    def test_vote_and_append(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            node = RaftNode("n2", "127.0.0.1:5002", {}, Path(tmp))
            vote = node.handle_request_vote(
                {"term": 1, "candidate_id": "n1", "last_log_index": -1, "last_log_term": 0}
            )
            self.assertTrue(vote["vote_granted"])
            self.assertEqual(node.current_term, 1)

            response = node.handle_append_entries(
                {
                    "term": 1,
                    "leader_id": "n1",
                    "prev_log_index": -1,
                    "prev_log_term": 0,
                    "entries": [LogEntry(term=1, op="put", key="k", value="v").__dict__],
                    "leader_commit": 0,
                }
            )
            self.assertTrue(response["success"])
            self.assertEqual(node.get("k"), "v")

    def test_delete_apply(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            node = RaftNode("n2", "127.0.0.1:5002", {}, Path(tmp))
            node.handle_append_entries(
                {
                    "term": 1,
                    "leader_id": "n1",
                    "prev_log_index": -1,
                    "prev_log_term": 0,
                    "entries": [LogEntry(term=1, op="put", key="k", value="v").__dict__],
                    "leader_commit": 0,
                }
            )
            node.handle_append_entries(
                {
                    "term": 1,
                    "leader_id": "n1",
                    "prev_log_index": 0,
                    "prev_log_term": 1,
                    "entries": [LogEntry(term=1, op="delete", key="k").__dict__],
                    "leader_commit": 1,
                }
            )
            self.assertIsNone(node.get("k"))


if __name__ == "__main__":
    unittest.main()
