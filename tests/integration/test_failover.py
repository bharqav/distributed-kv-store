"""
Integration & Chaos Failover Test (`test_failover.py`).

Spawns a local 3-replica Raft cluster (`n1`, `n2`, `n3`) and routing `coordinator`
using subprocesses when `DKVS_INTEGRATION=1`. Verifies leader election, write quorum
acknowledgements (`W=2`), leader kill (`SIGTERM`), follower election failover, and
continued write and read quorum consistency across surviving replicas.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib import error, request


@unittest.skipUnless(
    os.environ.get("DKVS_INTEGRATION", "").lower() in ("1", "true", "yes"),
    "set DKVS_INTEGRATION=1 to run subprocess failover and quorum integration test",
)
class IntegrationFailoverTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="dkvs_failover_")
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.err_files: dict[str, Any] = {}

    def tearDown(self) -> None:
        for proc in self.procs.values():
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
        for f in self.err_files.values():
            f.close()
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _start_node(self, node_id: str, port: int) -> None:
        data_dir = Path(self.tmpdir) / node_id
        data_dir.mkdir(parents=True, exist_ok=True)
        err_path = Path(self.tmpdir) / f"{node_id}.err"
        err_file = err_path.open("wb")
        self.err_files[node_id] = err_file
        cmd = [
            sys.executable,
            "-c",
            "from dkvs.client.cli import run_node; run_node()",
            "--node-id",
            node_id,
            "--listen",
            f"127.0.0.1:{port}",
            "--cluster",
            "n1=127.0.0.1:15001,n2=127.0.0.1:15002,n3=127.0.0.1:15003",
            "--data-dir",
            str(data_dir),
        ]
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=err_file)
        self.procs[node_id] = proc

    def _start_coordinator(self, port: int) -> None:
        err_path = Path(self.tmpdir) / "coordinator.err"
        err_file = err_path.open("wb")
        self.err_files["coordinator"] = err_file
        cmd = [
            sys.executable,
            "-c",
            "from dkvs.client.cli import run_coordinator; run_coordinator()",
            "--bind",
            f"127.0.0.1:{port}",
            "--nodes",
            "n1=127.0.0.1:15001,n2=127.0.0.1:15002,n3=127.0.0.1:15003",
            "--replication-factor",
            "3",
            "--R",
            "2",
            "--W",
            "2",
        ]
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=err_file)
        self.procs["coordinator"] = proc

    def _get_json(self, url: str) -> dict[str, Any] | None:
        try:
            with request.urlopen(url, timeout=1.5) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (error.URLError, TimeoutError, OSError, json.JSONDecodeError):
            return None

    def _dump_stderr_logs(self) -> str:
        for f in self.err_files.values():
            f.flush()
        out = []
        for name in self.procs:
            p = Path(self.tmpdir) / f"{name}.err"
            if p.exists():
                text = p.read_text(encoding="utf-8", errors="replace").strip()
                out.append(f"=== {name} stderr ===\n{text}")
        return "\n\n".join(out)

    def _wait_for_leader(self, timeout: float = 14.0) -> str | None:
        t0 = time.time()
        while time.time() - t0 < timeout:
            for node_id, port in [("n1", 15001), ("n2", 15002), ("n3", 15003)]:
                if node_id not in self.procs or self.procs[node_id].poll() is not None:
                    continue
                state = self._get_json(f"http://127.0.0.1:{port}/raft/state")
                if state and state.get("state") == "leader":
                    return node_id
            time.sleep(0.3)
        return None

    def test_kill_leader_then_write_succeeds(self) -> None:
        """Verify cluster elects a leader, handles writes, survives leader kill, and re-elects clean leader."""
        self._start_node("n1", 15001)
        self._start_node("n2", 15002)
        self._start_node("n3", 15003)
        self._start_coordinator(17000)

        leader = self._wait_for_leader()
        if leader is None:
            logs = self._dump_stderr_logs()
            self.fail(f"Cluster failed to elect initial leader. Logs:\n{logs}")

        # Execute write via coordinator
        payload = json.dumps({"key": "test:failover", "value": "before_kill", "W": 2}).encode("utf-8")
        req = request.Request(
            "http://127.0.0.1:17000/put",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=4.0) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(body.get("ok"))
        except Exception as exc:
            logs = self._dump_stderr_logs()
            self.fail(f"Initial write failed: {exc}. Logs:\n{logs}")

        # Kill the leader
        proc = self.procs.pop(leader)
        proc.terminate()
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            proc.kill()

        # Wait for remaining 2 nodes to elect a new leader
        new_leader = self._wait_for_leader(timeout=10.0)
        if new_leader is None:
            logs = self._dump_stderr_logs()
            self.fail(f"Cluster failed to elect new leader after old leader killed. Logs:\n{logs}")
        self.assertNotEqual(new_leader, leader)

        # Execute post-failover write and read via coordinator
        payload2 = json.dumps({"key": "test:failover", "value": "after_kill", "W": 2}).encode("utf-8")
        req2 = request.Request(
            "http://127.0.0.1:17000/put",
            data=payload2,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req2, timeout=5.0) as resp2:
                body2 = json.loads(resp2.read().decode("utf-8"))
                self.assertTrue(body2.get("ok"))
        except Exception as exc:
            logs = self._dump_stderr_logs()
            self.fail(f"Post-failover write failed: {exc}. Logs:\n{logs}")

        with request.urlopen("http://127.0.0.1:17000/get/test:failover?R=2", timeout=3.0) as resp3:
            body3 = json.loads(resp3.read().decode("utf-8"))
            self.assertEqual(body3.get("value"), "after_kill")


if __name__ == "__main__":
    unittest.main()
