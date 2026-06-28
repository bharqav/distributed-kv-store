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
