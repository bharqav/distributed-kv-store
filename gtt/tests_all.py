# Merged test suite from root test_*.py files


################################################################################
# Source: test_coordinator_membership.py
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


################################################################################
# Source: test_hash_ring.py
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


################################################################################
# Source: test_hlc.py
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


################################################################################
# Source: test_integration_failover.py
"""
Chaos-lite integration: kill the Raft leader process and assert the cluster elects
a new leader and still accepts writes.

Run with: set DKVS_INTEGRATION=1   (Windows) or DKVS_INTEGRATION=1 python -m unittest ...
"""
from __future__ import annotations

import json
import os
import random
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from urllib import error, request


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    _, port = s.getsockname()
    s.close()
    return port


def _http_json(method: str, url: str, body: dict | None = None, timeout: float = 3.0) -> tuple[int, dict]:
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
    req = request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if body else {},
        method=method,
    )
    try:
        with request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"error": raw}
    except (error.URLError, TimeoutError, OSError, ConnectionError):
        return 0, {"error": "unreachable"}


def _wait_ready(base: str, deadline: float) -> bool:
    while time.time() < deadline:
        try:
            st, _ = _http_json("GET", f"{base}/ready", timeout=1.0)
            if st == 200:
                return True
        except (error.URLError, TimeoutError, OSError):
            pass
        time.sleep(0.15)
    return False


def _find_leader_url(bases: list[str], deadline: float) -> tuple[str | None, str | None]:
    while time.time() < deadline:
        for b in bases:
            try:
                st, body = _http_json("GET", f"{b}/raft/state", timeout=2.0)
                if st == 200 and body.get("state") == "leader":
                    return b, body.get("node_id")
            except (error.URLError, TimeoutError, OSError, json.JSONDecodeError):
                pass
        time.sleep(0.2)
    return None, None


def _put_on_leader(bases: list[str], key: str, value: str, deadline: float) -> bool:
    payload = {"value": value}
    while time.time() < deadline:
        for b in bases:
            st, _ = _http_json("POST", f"{b}/kv/{key}", payload, timeout=3.0)
            if st == 200:
                return True
        time.sleep(0.25)
    return False


@unittest.skipUnless(os.environ.get("DKVS_INTEGRATION") == "1", "set DKVS_INTEGRATION=1 to run subprocess failover test")
class IntegrationFailoverTests(unittest.TestCase):
    def test_kill_leader_then_write_succeeds(self) -> None:
        repo = Path(__file__).resolve().parent
        raft = repo / "raft_kv.py"
        self.assertTrue(raft.is_file())

        # Avoid port collisions with parallel runs
        random.seed()
        for _attempt in range(5):
            p1, p2, p3 = _free_port(), _free_port(), _free_port()
            if len({p1, p2, p3}) < 3:
                continue
            cluster = f"n1=127.0.0.1:{p1},n2=127.0.0.1:{p2},n3=127.0.0.1:{p3}"
            bases = [f"http://127.0.0.1:{p1}", f"http://127.0.0.1:{p2}", f"http://127.0.0.1:{p3}"]
            nids = ("n1", "n2", "n3")
            ports = (p1, p2, p3)

            with tempfile.TemporaryDirectory() as tmp:
                procs: dict[str, subprocess.Popen] = {}
                try:
                    for nid, port in zip(nids, ports):
                        data_dir = Path(tmp) / nid
                        cmd = [
                            sys.executable,
                            str(raft),
                            "--node-id",
                            nid,
                            "--cluster",
                            cluster,
                            "--data-dir",
                            str(data_dir),
                        ]
                        procs[nid] = subprocess.Popen(
                            cmd,
                            stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL,
                        )

                    d0 = time.time() + 35.0
                    for b in bases:
                        self.assertTrue(_wait_ready(b, d0), f"ready timeout {b}")

                    d1 = time.time() + 40.0
                    leader_url, leader_id = _find_leader_url(bases, d1)
                    self.assertIsNotNone(leader_url, "no leader elected")
                    self.assertIsNotNone(leader_id)

                    procs[leader_id].terminate()
                    try:
                        procs[leader_id].wait(timeout=10.0)
                    except subprocess.TimeoutExpired:
                        procs[leader_id].kill()

                    d2 = time.time() + 50.0
                    alive_bases = [b for i, b in zip(nids, bases) if i != leader_id]
                    new_leader, _ = _find_leader_url(alive_bases, d2)
                    self.assertIsNotNone(new_leader, "no new leader after kill")

                    ok = _put_on_leader(bases, "failover-key", "ok-value", time.time() + 30.0)
                    self.assertTrue(ok, "write did not succeed after failover")
                    return
                finally:
                    for nid, p in procs.items():
                        if p.poll() is None:
                            p.terminate()
                            try:
                                p.wait(timeout=5.0)
                            except subprocess.TimeoutExpired:
                                p.kill()
        self.fail("could not allocate ports for integration test")


if __name__ == "__main__":
    unittest.main()


################################################################################
# Source: test_metrics_export.py
import unittest

from metrics_export import render_prometheus


class MetricsExportTests(unittest.TestCase):
    def test_render_includes_labels(self) -> None:
        text = render_prometheus(
            {"foo_total": 2},
            {"bar": 1.5},
            labels={"job": "dkvs"},
        )
        self.assertIn('foo_total{job="dkvs"} 2', text)
        self.assertIn('bar{job="dkvs"} 1.5', text)


if __name__ == "__main__":
    unittest.main()


################################################################################
# Source: test_quorum.py
import unittest
from http import HTTPStatus

from coordinator import merge_read_results


class QuorumMergeTests(unittest.TestCase):
    def test_merge_prefers_higher_ts_value(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "old", "client_ts": 1}),
            ("b", HTTPStatus.OK, {"value": "new", "client_ts": 5}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "new")
        self.assertEqual(payload["client_ts"], 5)

    def test_merge_tombstone_wins_if_newer(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "x", "client_ts": 1}),
            ("b", HTTPStatus.OK, {"tombstone": True, "client_ts": 10}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "not_found")
        self.assertEqual(payload.get("reason"), "tombstone")

    def test_merge_ignores_non_200(self) -> None:
        results = [
            ("a", HTTPStatus.NOT_FOUND, {"error": "key_not_found"}),
            ("b", HTTPStatus.OK, {"value": "only", "client_ts": 3}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "only")

    def test_merge_hlc_overrides_lower_client_ts(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "high_ts", "client_ts": 100, "hlc_pt": 10, "hlc_l": 0}),
            ("b", HTTPStatus.OK, {"value": "wins_via_hlc", "client_ts": 1, "hlc_pt": 20, "hlc_l": 0}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "wins_via_hlc")
        self.assertEqual(payload["merge_policy"], "hlc")

    def test_merge_mixed_hlc_falls_back_to_lww(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "a", "client_ts": 1, "hlc_pt": 999, "hlc_l": 0}),
            ("b", HTTPStatus.OK, {"value": "b", "client_ts": 50}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "b")
        self.assertEqual(payload["merge_policy"], "lww_client_ts")

    def test_explain_includes_trace(self) -> None:
        results = [
            ("n1", HTTPStatus.OK, {"value": "x", "client_ts": 5}),
        ]
        kind, payload = merge_read_results(results, explain=True)
        self.assertEqual(kind, "ok")
        self.assertIn("explain", payload)
        self.assertEqual(payload["explain"]["merge_policy"], "lww_client_ts")
        self.assertEqual(payload["explain"]["winner"], "n1")


if __name__ == "__main__":
    unittest.main()


################################################################################
# Source: test_raft_kv.py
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


################################################################################
# Source: test_wal.py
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

