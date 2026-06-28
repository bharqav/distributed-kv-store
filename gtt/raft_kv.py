import argparse
import json
import os
import random
import threading
import time
from dataclasses import dataclass, asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib import error, request

import dkvs_log
from hlc import HybridLogicalClock, hlc_compare
from http_support import load_server_ssl_context
from metrics_export import render_prometheus
from wal import RaftWAL


@dataclass
class LogEntry:
    term: int
    op: str
    key: str
    value: str | None = None
    client_ts: int | None = None
    hlc_pt: int | None = None
    hlc_l: int | None = None


class RaftNode:
    def __init__(self, node_id: str, bind: str, peers: dict[str, str], data_dir: Path) -> None:
        self.node_id = node_id
        self.bind = bind
        self.peers = peers
        self.data_path = data_dir / f"{node_id}.json"
        self.lock = threading.RLock()

        self.current_term = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []

        self.commit_index = -1
        self.last_applied = -1
        # Values are {"v": str|None, "ts": int}; v None means tombstone (LWW delete).
        # Legacy: str values loaded from disk are treated as ts=0 in getters.
        self.kv: dict[str, Any] = {}

        self.state = "follower"
        self.leader_id: str | None = None
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        self.last_heartbeat = time.time()
        self.heartbeat_interval = 0.8
        self.election_timeout_range = (2.5, 4.5)
        self.election_timeout = self._new_election_timeout()
        self.running = False
        self.metrics = {
            "put_requests": 0,
            "get_requests": 0,
            "delete_requests": 0,
            "replication_failures": 0,
            "request_errors": 0,
        }
        self.wal = RaftWAL(data_dir / f"{node_id}.raft.wal")
        self._log = dkvs_log.setup_logging(f"raft-{node_id}")
        self._use_hlc = os.environ.get("DKVS_HLC", "").lower() in ("1", "true", "yes")
        self._hlc = HybridLogicalClock()

        self._load()

    def _new_election_timeout(self) -> float:
        return random.uniform(*self.election_timeout_range)

    def _wal_rewrite_full(self) -> None:
        self.wal.rewrite([asdict(e) for e in self.log])

    def _wal_append_entry(self, entry: LogEntry) -> None:
        self.wal.append(asdict(entry))

    def _persist(self) -> None:
        self.data_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "log": [asdict(e) for e in self.log],
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
            "kv": self.kv,
        }
        raw = json.dumps(payload, indent=2)
        tmp = self.data_path.with_suffix(".json.tmp")
        tmp.write_text(raw, encoding="utf-8")
        os.replace(tmp, self.data_path)
        if os.environ.get("DKVS_PERSIST_FSYNC", "").lower() in ("1", "true", "yes"):
            with self.data_path.open("rb") as f:
                os.fsync(f.fileno())
        self.wal.truncate()

    def _merge_wal_recovery(self) -> None:
        extra = self.wal.read_all()
        if not extra:
            return
        for d in extra:
            e = LogEntry(**d)
            if not self.log:
                self.log.append(e)
            elif e != self.log[-1]:
                self.log.append(e)
        if self.commit_index >= len(self.log):
            self.commit_index = max(-1, len(self.log) - 1)

    def _load(self) -> None:
        log_len_after_json = 0
        if self.data_path.exists():
            payload = json.loads(self.data_path.read_text(encoding="utf-8"))
            self.current_term = int(payload.get("current_term", 0))
            self.voted_for = payload.get("voted_for")
            self.log = [LogEntry(**entry) for entry in payload.get("log", [])]
            self.commit_index = int(payload.get("commit_index", -1))
            self.last_applied = int(payload.get("last_applied", -1))
            self.kv = payload.get("kv", {})
            log_len_after_json = len(self.log)
        self._merge_wal_recovery()
        if self.commit_index >= len(self.log):
            self.commit_index = max(-1, len(self.log) - 1)
        if len(self.log) > log_len_after_json:
            self._apply_commits()

    def start(self) -> None:
        self.running = True
        threading.Thread(target=self._election_loop, daemon=True).start()
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    def stop(self) -> None:
        self.running = False

    def _election_loop(self) -> None:
        while self.running:
            time.sleep(0.15)
            with self.lock:
                if self.state == "leader":
                    continue
                elapsed = time.time() - self.last_heartbeat
                if elapsed < self.election_timeout:
                    continue
            self._start_election()

    def _heartbeat_loop(self) -> None:
        while self.running:
            time.sleep(self.heartbeat_interval)
            with self.lock:
                if self.state != "leader":
                    continue
            self._send_heartbeats()

    def _start_election(self) -> None:
        with self.lock:
            self.state = "candidate"
            self.current_term += 1
            self.voted_for = self.node_id
            self.last_heartbeat = time.time()
            self.election_timeout = self._new_election_timeout()
            term = self.current_term
            last_log_index = len(self.log) - 1
            last_log_term = self.log[last_log_index].term if last_log_index >= 0 else 0
            self._persist()

        votes = 1
        for peer_id, peer_addr in self.peers.items():
            payload = {
                "term": term,
                "candidate_id": self.node_id,
                "last_log_index": last_log_index,
                "last_log_term": last_log_term,
            }
            response = self._rpc_post(peer_addr, "/raft/request-vote", payload)
            if not response:
                continue
            with self.lock:
                if response["term"] > self.current_term:
                    self._become_follower(response["term"], None)
                    return
            if response.get("vote_granted"):
                votes += 1

        majority = (len(self.peers) + 1) // 2 + 1
        with self.lock:
            if self.state == "candidate" and votes >= majority:
                self._become_leader()

    def _become_follower(self, term: int, leader_id: str | None) -> None:
        self.state = "follower"
        self.current_term = term
        self.voted_for = None
        self.leader_id = leader_id
        self.last_heartbeat = time.time()
        self.election_timeout = self._new_election_timeout()
        self._persist()

    def _become_leader(self) -> None:
        self.state = "leader"
        self.leader_id = self.node_id
        next_idx = len(self.log)
        self.next_index = {peer: next_idx for peer in self.peers}
        self.match_index = {peer: -1 for peer in self.peers}
        self._persist()
        self._send_heartbeats()

    def _send_heartbeats(self) -> None:
        for peer_id in self.peers:
            self._replicate_to_peer(peer_id)

    def _replicate_to_peer(self, peer_id: str) -> bool:
        peer_addr = self.peers[peer_id]
        with self.lock:
            if self.state != "leader":
                return False
            next_idx = self.next_index.get(peer_id, len(self.log))
            prev_idx = next_idx - 1
            prev_term = self.log[prev_idx].term if prev_idx >= 0 else 0
            entries = [asdict(e) for e in self.log[next_idx:]]
            payload = {
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_idx,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": self.commit_index,
            }
        response = self._rpc_post(peer_addr, "/raft/append-entries", payload)
        if not response:
            return False
        with self.lock:
            if response["term"] > self.current_term:
                self._become_follower(response["term"], None)
                return False
            if response.get("success"):
                self.match_index[peer_id] = prev_idx + len(entries)
                self.next_index[peer_id] = self.match_index[peer_id] + 1
                return True
            self.next_index[peer_id] = max(0, next_idx - 1)
            return False

    def handle_request_vote(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            term = int(payload["term"])
            candidate_id = payload["candidate_id"]
            candidate_last_idx = int(payload["last_log_index"])
            candidate_last_term = int(payload["last_log_term"])

            if term < self.current_term:
                return {"term": self.current_term, "vote_granted": False}
            if term > self.current_term:
                self._become_follower(term, None)

            local_last_idx = len(self.log) - 1
            local_last_term = self.log[local_last_idx].term if local_last_idx >= 0 else 0
            up_to_date = (candidate_last_term > local_last_term) or (
                candidate_last_term == local_last_term and candidate_last_idx >= local_last_idx
            )
            vote_granted = False
            if (self.voted_for is None or self.voted_for == candidate_id) and up_to_date:
                self.voted_for = candidate_id
                self.last_heartbeat = time.time()
                self.election_timeout = self._new_election_timeout()
                vote_granted = True
                self._persist()
            return {"term": self.current_term, "vote_granted": vote_granted}

    def handle_append_entries(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            term = int(payload["term"])
            if term < self.current_term:
                return {"term": self.current_term, "success": False}
            if term > self.current_term or self.state != "follower":
                self._become_follower(term, payload.get("leader_id"))
            self.leader_id = payload.get("leader_id")
            self.last_heartbeat = time.time()
            self.election_timeout = self._new_election_timeout()

            prev_idx = int(payload["prev_log_index"])
            prev_term = int(payload["prev_log_term"])
            if prev_idx >= 0:
                if prev_idx >= len(self.log):
                    return {"term": self.current_term, "success": False}
                if self.log[prev_idx].term != prev_term:
                    self.log = self.log[:prev_idx]
                    self._wal_rewrite_full()
                    self._persist()
                    return {"term": self.current_term, "success": False}

            entries = [LogEntry(**entry) for entry in payload.get("entries", [])]
            insert_pos = prev_idx + 1
            i = 0
            while i < len(entries):
                if insert_pos + i >= len(self.log):
                    break
                if self.log[insert_pos + i].term != entries[i].term:
                    self.log = self.log[: insert_pos + i]
                    break
                i += 1
            if i < len(entries):
                self.log.extend(entries[i:])

            leader_commit = int(payload.get("leader_commit", -1))
            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log) - 1)
            self._apply_commits()
            self._wal_rewrite_full()
            self._persist()
            return {"term": self.current_term, "success": True}

    def _record_ts(self, key: str) -> int:
        cur = self.kv.get(key)
        if cur is None:
            return -1
        if isinstance(cur, str):
            return 0
        return int(cur.get("ts", 0))

    def _incoming_beats_current(self, key: str, entry: LogEntry) -> bool:
        """Whether this log entry supersedes the stored value (LWW and/or HLC)."""
        new_ts = entry.client_ts if entry.client_ts is not None else 0
        new_hlc = (
            (entry.hlc_pt, entry.hlc_l if entry.hlc_l is not None else 0)
            if entry.hlc_pt is not None
            else None
        )
        cur = self.kv.get(key)
        if cur is None:
            return True
        if isinstance(cur, str):
            old_hlc = None
            old_ts = 0
        else:
            old_ts = int(cur.get("ts", 0))
            op = cur.get("hlc_pt")
            old_hlc = (int(op), int(cur.get("hlc_l", 0))) if op is not None else None
        if new_hlc and old_hlc:
            return hlc_compare(new_hlc, old_hlc) > 0
        if new_hlc and not old_hlc:
            return True
        if not new_hlc and old_hlc:
            return False
        return new_ts >= old_ts

    def _apply_commits(self) -> None:
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.log[self.last_applied]
            ts = entry.client_ts if entry.client_ts is not None else 0
            if entry.op == "put":
                if entry.value is not None:
                    if self._incoming_beats_current(entry.key, entry):
                        rec: dict[str, Any] = {"v": entry.value, "ts": ts}
                        if entry.hlc_pt is not None:
                            rec["hlc_pt"] = entry.hlc_pt
                            rec["hlc_l"] = entry.hlc_l if entry.hlc_l is not None else 0
                        self.kv[entry.key] = rec
            elif entry.op == "delete":
                if self._incoming_beats_current(entry.key, entry):
                    rec = {"v": None, "ts": ts}
                    if entry.hlc_pt is not None:
                        rec["hlc_pt"] = entry.hlc_pt
                        rec["hlc_l"] = entry.hlc_l if entry.hlc_l is not None else 0
                    self.kv[entry.key] = rec

    def put(self, key: str, value: str, client_ts: int | None = None) -> tuple[bool, str]:
        self.metrics["put_requests"] += 1
        with self.lock:
            if self.state != "leader":
                return False, "not_leader"
            if client_ts is None:
                client_ts = int(time.time() * 1000)
            hlc_pt: int | None = None
            hlc_l: int | None = None
            if self._use_hlc:
                hlc_pt, hlc_l = self._hlc.tick()
            entry = LogEntry(
                term=self.current_term,
                op="put",
                key=key,
                value=value,
                client_ts=client_ts,
                hlc_pt=hlc_pt,
                hlc_l=hlc_l,
            )
            self.log.append(entry)
            self._wal_append_entry(entry)
            index = len(self.log) - 1
            self._persist()

        successes = 1
        for peer_id in self.peers:
            if self._replicate_to_peer(peer_id):
                with self.lock:
                    if self.match_index.get(peer_id, -1) >= index:
                        successes += 1

        majority = (len(self.peers) + 1) // 2 + 1
        if successes >= majority:
            with self.lock:
                if index > self.commit_index:
                    self.commit_index = index
                    self._apply_commits()
                    self._persist()
            self._send_heartbeats()
            return True, "ok"
        self.metrics["replication_failures"] += 1
        return False, "replication_failed"

    def get(self, key: str) -> str | None:
        self.metrics["get_requests"] += 1
        with self.lock:
            r = self.kv.get(key)
            if r is None:
                return None
            if isinstance(r, str):
                return r
            if r.get("v") is None:
                return None
            return r["v"]

    def get_detail(self, key: str) -> dict[str, Any] | None:
        """Return live value, tombstone, or missing (for coordinator quorum merge)."""
        self.metrics["get_requests"] += 1
        with self.lock:
            r = self.kv.get(key)
            if r is None:
                return None
            if isinstance(r, str):
                return {"value": r, "client_ts": 0, "tombstone": False}
            ts = int(r.get("ts", 0))
            out: dict[str, Any]
            if r.get("v") is None:
                out = {"tombstone": True, "client_ts": ts, "value": None}
            else:
                out = {"value": r["v"], "client_ts": ts, "tombstone": False}
            if r.get("hlc_pt") is not None:
                out["hlc_pt"] = int(r["hlc_pt"])
                out["hlc_l"] = int(r.get("hlc_l", 0))
            return out

    def delete(self, key: str, client_ts: int | None = None) -> tuple[bool, str]:
        self.metrics["delete_requests"] += 1
        with self.lock:
            if self.state != "leader":
                return False, "not_leader"
            if client_ts is None:
                client_ts = int(time.time() * 1000)
            hlc_pt: int | None = None
            hlc_l: int | None = None
            if self._use_hlc:
                hlc_pt, hlc_l = self._hlc.tick()
            entry = LogEntry(
                term=self.current_term,
                op="delete",
                key=key,
                client_ts=client_ts,
                hlc_pt=hlc_pt,
                hlc_l=hlc_l,
            )
            self.log.append(entry)
            self._wal_append_entry(entry)
            index = len(self.log) - 1
            self._persist()

        successes = 1
        for peer_id in self.peers:
            if self._replicate_to_peer(peer_id):
                with self.lock:
                    if self.match_index.get(peer_id, -1) >= index:
                        successes += 1

        majority = (len(self.peers) + 1) // 2 + 1
        if successes >= majority:
            with self.lock:
                if index > self.commit_index:
                    self.commit_index = index
                    self._apply_commits()
                    self._persist()
            self._send_heartbeats()
            return True, "ok"
        self.metrics["replication_failures"] += 1
        return False, "replication_failed"

    def status(self) -> dict[str, Any]:
        with self.lock:
            return {
                "node_id": self.node_id,
                "bind": self.bind,
                "state": self.state,
                "term": self.current_term,
                "leader_id": self.leader_id,
                "log_length": len(self.log),
                "commit_index": self.commit_index,
                "kv_keys": len(self.kv),
            }

    def metrics_snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                **self.metrics,
                "state": self.state,
                "term": self.current_term,
                "log_length": len(self.log),
                "commit_index": self.commit_index,
                "kv_keys": len(self.kv),
            }

    def is_ready(self) -> bool:
        """True once this peer knows a leader or is the leader (cluster can make progress)."""
        with self.lock:
            if self.state == "leader":
                return True
            if self.state == "follower" and self.leader_id is not None:
                return True
            return False

    def prometheus_metrics(self) -> str:
        snap = self.metrics_snapshot()
        counters = {
            "dkvs_raft_put_requests_total": snap["put_requests"],
            "dkvs_raft_get_requests_total": snap["get_requests"],
            "dkvs_raft_delete_requests_total": snap["delete_requests"],
            "dkvs_raft_replication_failures_total": snap["replication_failures"],
            "dkvs_raft_request_errors_total": snap["request_errors"],
        }
        gauges = {
            "dkvs_raft_log_length": snap["log_length"],
            "dkvs_raft_commit_index": snap["commit_index"],
            "dkvs_raft_kv_keys": snap["kv_keys"],
            "dkvs_raft_term": snap["term"],
        }
        return render_prometheus(
            counters,
            gauges,
            labels={"node": self.node_id, "role": snap["state"]},
        )

    def _rpc_post(self, address: str, path: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        prob = float(os.environ.get("DKVS_FAULT_RPC_DROP_PROB", "0") or "0")
        if prob > 0.0 and random.random() < prob:
            self._log.debug("fault_injection: dropped RPC to %s", address)
            return None
        url = f"http://{address}{path}"
        req = request.Request(
            url=url,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with request.urlopen(req, timeout=1.2) as response:
                return json.loads(response.read().decode("utf-8"))
        except (error.URLError, TimeoutError, json.JSONDecodeError):
            return None


class RaftHandler(BaseHTTPRequestHandler):
    node: RaftNode

    def _path(self) -> str:
        return self.path.split("?", 1)[0]

    def _json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        p = self._path()
        if p == "/health":
            self._json(HTTPStatus.OK, {"ok": True})
            return
        if p == "/ready":
            if self.node.is_ready():
                self._json(HTTPStatus.OK, {"ready": True})
            else:
                self.send_response(HTTPStatus.SERVICE_UNAVAILABLE)
                self.send_header("Content-Type", "application/json")
                body = json.dumps({"ready": False}).encode("utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            return
        if p == "/raft/state":
            self._json(HTTPStatus.OK, self.node.status())
            return
        if p == "/metrics":
            self._json(HTTPStatus.OK, self.node.metrics_snapshot())
            return
        if p == "/metrics/prometheus":
            raw = self.node.prometheus_metrics()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(raw.encode("utf-8"))))
            self.end_headers()
            self.wfile.write(raw.encode("utf-8"))
            return
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            detail = self.node.get_detail(key)
            if detail is None:
                self._json(HTTPStatus.NOT_FOUND, {"error": "key_not_found"})
                return
            if detail.get("tombstone"):
                self._json(
                    HTTPStatus.OK,
                    {"key": key, "tombstone": True, "client_ts": detail["client_ts"]},
                )
                return
            self._json(
                HTTPStatus.OK,
                {
                    "key": key,
                    "value": detail["value"],
                    "client_ts": detail["client_ts"],
                },
            )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        payload = json.loads(body)

        p = self._path()
        if p == "/raft/request-vote":
            self._json(HTTPStatus.OK, self.node.handle_request_vote(payload))
            return
        if p == "/raft/append-entries":
            self._json(HTTPStatus.OK, self.node.handle_append_entries(payload))
            return
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            value = payload.get("value")
            if not isinstance(value, str):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "value_must_be_string"})
                return
            client_ts = payload.get("client_ts")
            if client_ts is not None and not isinstance(client_ts, int):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "client_ts_must_be_int"})
                return
            ok, reason = self.node.put(key, value, client_ts=client_ts)
            if ok:
                self._json(HTTPStatus.OK, {"ok": True})
                return
            leader_addr = self.node.peers.get(self.node.leader_id or "", "")
            self._json(
                HTTPStatus.CONFLICT,
                {"error": reason, "leader_id": self.node.leader_id, "leader_address": leader_addr},
            )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_DELETE(self) -> None:  # noqa: N802
        p = self._path()
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            length = int(self.headers.get("Content-Length", "0"))
            client_ts: int | None = None
            if length > 0:
                try:
                    body = self.rfile.read(length).decode("utf-8")
                    payload = json.loads(body)
                    ct = payload.get("client_ts")
                    if ct is not None and not isinstance(ct, int):
                        self._json(HTTPStatus.BAD_REQUEST, {"error": "client_ts_must_be_int"})
                        return
                    client_ts = ct
                except json.JSONDecodeError:
                    self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
                    return
            ok, reason = self.node.delete(key, client_ts=client_ts)
            if ok:
                self._json(HTTPStatus.OK, {"ok": True})
                return
            leader_addr = self.node.peers.get(self.node.leader_id or "", "")
            self._json(
                HTTPStatus.CONFLICT,
                {"error": reason, "leader_id": self.node.leader_id, "leader_address": leader_addr},
            )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def log_message(self, _format: str, *_args: Any) -> None:
        return


def run_server(node: RaftNode, ssl_context: Any = None) -> None:
    host, port_str = node.bind.split(":")
    server = ThreadingHTTPServer((host, int(port_str)), RaftHandler)
    if ssl_context is not None:
        server.socket = ssl_context.wrap_socket(server.socket, server_side=True)
    RaftHandler.node = node
    node.start()
    scheme = "https" if ssl_context else "http"
    node._log.info("listening %s://%s", scheme, node.bind)
    print(f"node={node.node_id} listening on {scheme}://{node.bind}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
        server.shutdown()


def parse_cluster(cluster: str, node_id: str) -> tuple[str, dict[str, str]]:
    mapping: dict[str, str] = {}
    for item in cluster.split(","):
        nid, addr = item.split("=")
        mapping[nid.strip()] = addr.strip()
    bind = mapping[node_id]
    peers = {nid: addr for nid, addr in mapping.items() if nid != node_id}
    return bind, peers


def main() -> None:
    dkvs_log.setup_logging("raft-kv")
    parser = argparse.ArgumentParser(description="Distributed KV store with Raft-like replication.")
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--cluster", required=True, help="Format: n1=127.0.0.1:5001,n2=127.0.0.1:5002")
    parser.add_argument(
        "--listen",
        default=None,
        help="Optional host:port to bind (default: this node's entry in --cluster). Use 0.0.0.0:PORT in Docker.",
    )
    parser.add_argument("--data-dir", default="./data")
    args = parser.parse_args()

    bind, peers = parse_cluster(args.cluster, args.node_id)
    listen = args.listen or bind
    node = RaftNode(
        node_id=args.node_id,
        bind=listen,
        peers=peers,
        data_dir=Path(args.data_dir),
    )
    try:
        ssl_ctx = load_server_ssl_context()
    except FileNotFoundError as exc:
        raise SystemExit(str(exc)) from exc
    run_server(node, ssl_ctx)


if __name__ == "__main__":
    main()
