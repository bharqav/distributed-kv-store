"""
Raft Consensus & Replication Manager (``RaftNode``).

Implements the Raft consensus protocol state machine across three roles:
``leader``, ``follower``, and ``candidate``. Coordinates randomized leader
elections, periodic heartbeat broadcasts, log replication to quorum, and
commit index advancement across peer nodes.

Safety invariants enforced
--------------------------
- **Election Safety**: at most one leader per term.
- **Leader Append-Only**: a leader never overwrites or deletes its log entries.
- **Log Matching**: if two logs contain an entry with the same index and term,
  then all preceding entries are identical.
- **State Machine Safety**: once a log entry is applied, no other node applies
  a different entry at the same index.

References
----------
- Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm", USENIX ATC 2014.
  https://raft.github.io/raft.pdf
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any
from urllib import error, request

from dkvs.clock.hlc import HybridLogicalClock
from dkvs.exceptions import NotLeaderError
from dkvs.observability.logging import setup_logging
from dkvs.observability.metrics import MetricsRegistry, render_prometheus
from dkvs.storage.engine import StorageEngine
from dkvs.storage.entry import LogEntry

__all__ = ["RaftNode"]

# ---------------------------------------------------------------------------
# Timing constants — chosen to satisfy the Raft timing requirement:
#   broadcastTime ≪ electionTimeout ≪ MTBF
#
# broadcastTime (RTT + RPC processing) is ~50–150 ms in LAN environments.
# We use 500 ms heartbeat intervals so followers do not time out prematurely.
# Election timeouts are randomised in [1.5, 3.0] s to break split-vote ties.
# ---------------------------------------------------------------------------
_HEARTBEAT_INTERVAL_SEC: float = 0.5
_ELECTION_TIMEOUT_MIN_SEC: float = 1.5
_ELECTION_TIMEOUT_MAX_SEC: float = 3.0
_RPC_TIMEOUT_SEC: float = 2.0

# How frequently the election monitor loop wakes to check the timeout.
_ELECTION_POLL_SEC: float = 0.15

# Maximum parallel RPC workers per node.
_RPC_POOL_WORKERS: int = 8


class RaftNode:
    """Consensus replication engine for a single shard replica group.

    Each ``RaftNode`` instance is responsible for one physical replica within
    a Raft peer group. It manages Raft state transitions, log replication,
    and the key-value state machine that results from applying committed log
    entries.

    Parameters
    ----------
    node_id:
        Unique string identifier for this replica (e.g. ``"n1"``).
    bind:
        ``"host:port"`` address this node listens on for HTTP requests.
    peers:
        Mapping of ``{node_id: "host:port"}`` for all *other* replicas.
        Must not include this node's own ``node_id``.
    data_dir:
        Directory for durable state (``*.json`` snapshot + ``*.raft.wal``).
    registry:
        Optional shared :class:`~dkvs.observability.metrics.MetricsRegistry`.
        If ``None``, a private registry is created.
    """

    def __init__(
        self,
        node_id: str,
        bind: str,
        peers: dict[str, str],
        data_dir: Path,
        registry: MetricsRegistry | None = None,
    ) -> None:
        self.node_id = node_id
        self.bind = bind
        self.peers = peers

        # Hybrid Logical Clock enabled via DKVS_HLC=1 environment variable.
        # When disabled, the system falls back to Last-Write-Wins on client_ts.
        self._use_hlc = os.environ.get("DKVS_HLC", "").lower() in ("1", "true", "yes")
        self.hlc = HybridLogicalClock()

        self.engine = StorageEngine(node_id=node_id, data_dir=data_dir, hlc=self.hlc)
        self.lock = threading.RLock()

        # Raft volatile state
        self.state: str = "follower"
        self.leader_id: str | None = None

        # Leader-only volatile state (reinitialized on each election win)
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

        # Timing
        self.last_heartbeat: float = time.time()
        self.election_timeout: float = self._new_election_timeout()
        self.running: bool = False

        self._rpc_pool = ThreadPoolExecutor(
            max_workers=_RPC_POOL_WORKERS,
            thread_name_prefix=f"raft-rpc-{node_id}",
        )
        self._log = setup_logging(f"raft-{node_id}")
        self.metrics = registry or MetricsRegistry(
            prefix="dkvs_raft", labels={"node": node_id}
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Start background daemon threads for election monitoring and heartbeats.

        Safe to call multiple times; subsequent calls are no-ops.
        """
        with self.lock:
            if self.running:
                return
            self.running = True
        threading.Thread(
            target=self._election_loop,
            daemon=True,
            name=f"election-{self.node_id}",
        ).start()
        threading.Thread(
            target=self._heartbeat_loop,
            daemon=True,
            name=f"heartbeat-{self.node_id}",
        ).start()
        self._log.info("started Raft consensus loops (state=%s)", self.state)

    def stop(self) -> None:
        """Stop background replication loops and persist final state to disk."""
        with self.lock:
            self.running = False
            self.engine.persist()
        self._rpc_pool.shutdown(wait=False)
        self._log.info("stopped Raft consensus loops")

    # ------------------------------------------------------------------
    # Background loops
    # ------------------------------------------------------------------

    def _election_loop(self) -> None:
        """Monitor heartbeat staleness and trigger elections when needed.

        Sleeps in short intervals to stay responsive without burning CPU.
        If the elapsed time since the last heartbeat from any leader exceeds
        the randomised ``election_timeout``, transitions to candidate and
        broadcasts RequestVote RPCs.
        """
        while self.running:
            time.sleep(_ELECTION_POLL_SEC)
            with self.lock:
                if self.state == "leader":
                    continue
                elapsed = time.time() - self.last_heartbeat
                if elapsed < self.election_timeout:
                    continue
            self._start_election()

    def _heartbeat_loop(self) -> None:
        """Broadcast AppendEntries RPCs at regular intervals while leader.

        Sending empty AppendEntries (heartbeats) prevents followers from
        timing out and starting unnecessary elections during periods of low
        write activity.
        """
        while self.running:
            time.sleep(_HEARTBEAT_INTERVAL_SEC)
            with self.lock:
                if self.state != "leader":
                    continue
            self._send_heartbeats()

    # ------------------------------------------------------------------
    # Election
    # ------------------------------------------------------------------

    def _new_election_timeout(self) -> float:
        """Return a fresh randomised election timeout in seconds.

        Randomisation is the primary mechanism for breaking split-vote ties.
        Each node independently picks a value in [MIN, MAX] so that one node
        nearly always times out first and wins the election.
        """
        return random.uniform(_ELECTION_TIMEOUT_MIN_SEC, _ELECTION_TIMEOUT_MAX_SEC)

    def _start_election(self) -> None:
        """Transition to candidate, increment term, and broadcast RequestVote RPCs."""
        with self.lock:
            self.state = "candidate"
            self.engine.current_term += 1
            self.engine.voted_for = self.node_id
            self.last_heartbeat = time.time()
            self.election_timeout = self._new_election_timeout()
            term = self.engine.current_term
            last_log_index = len(self.engine.log) - 1
            last_log_term = (
                self.engine.log[last_log_index].term if last_log_index >= 0 else 0
            )
            self.engine.persist()

        self._log.debug("starting election for term %d", term)
        payload = {
            "term": term,
            "candidate_id": self.node_id,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term,
        }

        futures = [
            self._rpc_pool.submit(self._rpc_post, peer_addr, "/raft/request-vote", payload)
            for peer_addr in self.peers.values()
        ]

        votes = 1  # self-vote
        majority = (len(self.peers) + 1) // 2 + 1
        for fut in as_completed(futures):
            response = fut.result()
            if not response:
                continue
            with self.lock:
                if response["term"] > self.engine.current_term:
                    self._become_follower(response["term"], None)
                    return
                if self.state == "candidate" and response.get("vote_granted"):
                    votes += 1
                    if votes >= majority:
                        self._become_leader()
                        return

    def _become_follower(self, term: int, leader_id: str | None) -> None:
        """Revert to follower state upon discovering a higher term or a valid leader.

        Must be called with ``self.lock`` held.
        """
        self.state = "follower"
        self.engine.current_term = term
        self.engine.voted_for = None
        self.leader_id = leader_id
        self.last_heartbeat = time.time()
        self.election_timeout = self._new_election_timeout()
        self.engine.persist()

    def _become_leader(self) -> None:
        """Assume leadership and initialise volatile leader state.

        ``next_index`` is optimistically set to one past the end of the local log.
        ``match_index`` starts at -1 (no confirmed replication). Both are refined
        as AppendEntries responses arrive.

        Must be called with ``self.lock`` held.
        """
        self.state = "leader"
        self.leader_id = self.node_id
        next_idx = len(self.engine.log)
        self.next_index = {peer: next_idx for peer in self.peers}
        self.match_index = {peer: -1 for peer in self.peers}
        self.engine.persist()
        self._log.info("elected leader for term %d", self.engine.current_term)
        self._send_heartbeats()

    # ------------------------------------------------------------------
    # Replication
    # ------------------------------------------------------------------

    def _send_heartbeats(self) -> None:
        """Fan-out AppendEntries RPCs (possibly with new entries) to all peers."""
        for peer_id in self.peers:
            self._rpc_pool.submit(self._replicate_to_peer, peer_id)

    def _replicate_to_peer(self, peer_id: str) -> bool:
        """Send AppendEntries RPC to one peer and handle the response.

        Returns ``True`` if the peer acknowledged the entries successfully.
        Decrements ``next_index`` on log-consistency failures so the leader
        can retry with an earlier prefix on the next heartbeat.
        """
        peer_addr = self.peers[peer_id]
        with self.lock:
            if self.state != "leader":
                return False
            next_idx = self.next_index.get(peer_id, len(self.engine.log))
            prev_idx = next_idx - 1
            prev_term = self.engine.log[prev_idx].term if prev_idx >= 0 else 0
            entries = [e.to_dict() for e in self.engine.log[next_idx:]]
            payload = {
                "term": self.engine.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_idx,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": self.engine.commit_index,
            }

        response = self._rpc_post(peer_addr, "/raft/append-entries", payload)
        if not response:
            return False

        with self.lock:
            if response["term"] > self.engine.current_term:
                self._become_follower(response["term"], None)
                return False
            if response.get("success"):
                self.match_index[peer_id] = prev_idx + len(entries)
                self.next_index[peer_id] = self.match_index[peer_id] + 1
                return True
            # Log inconsistency: back up and retry on next heartbeat.
            self.next_index[peer_id] = max(0, next_idx - 1)
            return False

    # ------------------------------------------------------------------
    # RPC handlers (called from HTTP server layer)
    # ------------------------------------------------------------------

    def handle_request_vote(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Handle incoming RequestVote RPC from a candidate.

        Grants a vote if:
        - The candidate's term is at least as large as ours, AND
        - We have not already voted for someone else this term, AND
        - The candidate's log is at least as up-to-date as ours.

        "Up-to-date" is defined per §5.4.1 of the Raft paper: the candidate
        has a higher last log term, or the same last log term with an equal or
        longer log.
        """
        with self.lock:
            term = int(payload["term"])
            candidate_id = payload["candidate_id"]
            candidate_last_idx = int(payload["last_log_index"])
            candidate_last_term = int(payload["last_log_term"])

            if term < self.engine.current_term:
                return {"term": self.engine.current_term, "vote_granted": False}
            if term > self.engine.current_term:
                self._become_follower(term, None)

            local_last_idx = len(self.engine.log) - 1
            local_last_term = (
                self.engine.log[local_last_idx].term if local_last_idx >= 0 else 0
            )
            # Candidate is at least as up-to-date if its last term is higher,
            # or its last term is equal and its log is at least as long.
            up_to_date = (candidate_last_term > local_last_term) or (
                candidate_last_term == local_last_term
                and candidate_last_idx >= local_last_idx
            )
            vote_granted = False
            if (
                self.engine.voted_for is None or self.engine.voted_for == candidate_id
            ) and up_to_date:
                self.engine.voted_for = candidate_id
                self.last_heartbeat = time.time()
                self.election_timeout = self._new_election_timeout()
                vote_granted = True
                self.engine.persist()
            return {"term": self.engine.current_term, "vote_granted": vote_granted}

    def handle_append_entries(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Handle incoming AppendEntries RPC (heartbeat or log replication) from a leader.

        Implements §5.3 of the Raft paper:
        1. Reject if term is stale.
        2. Accept leader and reset election timer.
        3. Check log consistency at ``prev_log_index`` / ``prev_log_term``.
        4. Append new entries, truncating any conflicting suffix.
        5. Advance commit index if leader's ``leader_commit`` is higher.
        6. Apply newly committed entries to the state machine.
        """
        with self.lock:
            term = int(payload["term"])
            if term < self.engine.current_term:
                return {"term": self.engine.current_term, "success": False}
            if term > self.engine.current_term or self.state != "follower":
                self._become_follower(term, payload.get("leader_id"))
            self.leader_id = payload.get("leader_id")
            self.last_heartbeat = time.time()
            self.election_timeout = self._new_election_timeout()

            prev_idx = int(payload["prev_log_index"])
            prev_term = int(payload["prev_log_term"])
            if prev_idx >= 0:
                if prev_idx >= len(self.engine.log):
                    return {"term": self.engine.current_term, "success": False}
                if self.engine.log[prev_idx].term != prev_term:
                    # Conflicting entry: truncate and force leader to retry.
                    self.engine.log = self.engine.log[:prev_idx]
                    self.engine.rewrite_wal()
                    self.engine.persist()
                    return {"term": self.engine.current_term, "success": False}

            entries = [LogEntry.from_dict(e) for e in payload.get("entries", [])]
            insert_pos = prev_idx + 1
            # Walk forward skipping entries already in our log that match.
            i = 0
            while i < len(entries):
                if insert_pos + i >= len(self.engine.log):
                    break
                if self.engine.log[insert_pos + i].term != entries[i].term:
                    self.engine.log = self.engine.log[: insert_pos + i]
                    break
                i += 1

            entries_added = False
            if i < len(entries):
                for new_entry in entries[i:]:
                    if new_entry.hlc_pt is not None and new_entry.hlc_l is not None:
                        self.hlc.observe_remote(new_entry.hlc_pt, new_entry.hlc_l)
                self.engine.log.extend(entries[i:])
                entries_added = True

            leader_commit = int(payload.get("leader_commit", -1))
            old_commit = self.engine.commit_index
            if leader_commit > self.engine.commit_index:
                self.engine.commit_index = min(leader_commit, len(self.engine.log) - 1)
            commit_advanced = self.engine.commit_index != old_commit

            if entries_added or commit_advanced:
                if commit_advanced:
                    self.engine.apply_commits()
                if entries_added:
                    self.engine.rewrite_wal()
                self.engine.persist()
            return {"term": self.engine.current_term, "success": True}

    # ------------------------------------------------------------------
    # Client operations
    # ------------------------------------------------------------------

    def put(self, key: str, value: str, client_ts: int | None = None) -> tuple[bool, str]:
        """Replicate a PUT command to a quorum of peers.

        Appends a ``put`` log entry to the leader's log, then fans out
        :meth:`_replicate_to_peer` calls. Commits if a majority acknowledges.

        Raises
        ------
        NotLeaderError
            If this node is not the current leader.
        """
        self.metrics.inc("put_requests")
        return self._replicate_write("put", key, value, client_ts)

    def delete(self, key: str, client_ts: int | None = None) -> tuple[bool, str]:
        """Replicate a DELETE tombstone command to a quorum of peers.

        Behaves identically to :meth:`put` but writes a ``delete`` log entry
        which causes the state machine to store a ``None`` tombstone for ``key``.

        Raises
        ------
        NotLeaderError
            If this node is not the current leader.
        """
        self.metrics.inc("delete_requests")
        return self._replicate_write("delete", key, None, client_ts)

    def _replicate_write(
        self,
        op: str,
        key: str,
        value: str | None,
        client_ts: int | None,
    ) -> tuple[bool, str]:
        """Append a write entry to the log and replicate it to a quorum.

        Shared implementation for :meth:`put` and :meth:`delete`. Returns
        ``(True, "ok")`` on majority acknowledgement or ``(False, "replication_failed")``
        if fewer than a majority of peers responded successfully.

        Must only be called on the current leader.
        """
        with self.lock:
            if self.state != "leader":
                raise NotLeaderError(
                    leader_id=self.leader_id,
                    leader_address=self.peers.get(self.leader_id or "", ""),
                )
            if client_ts is None:
                client_ts = int(time.time() * 1000)

            hlc_pt: int | None = None
            hlc_l: int | None = None
            if self._use_hlc:
                hlc_pt, hlc_l = self.hlc.tick()

            entry = LogEntry(
                term=self.engine.current_term,
                op=op,
                key=key,
                value=value,
                client_ts=client_ts,
                hlc_pt=hlc_pt,
                hlc_l=hlc_l,
            )
            index = self.engine.append_entry(entry)
            self.engine.persist()

        successes = 1  # count our own write
        for peer_id in self.peers:
            if self._replicate_to_peer(peer_id):
                with self.lock:
                    if self.match_index.get(peer_id, -1) >= index:
                        successes += 1

        majority = (len(self.peers) + 1) // 2 + 1
        if successes >= majority:
            with self.lock:
                if index > self.engine.commit_index:
                    self.engine.commit_index = index
                    self.engine.apply_commits()
                    self.engine.persist()
            self._send_heartbeats()
            return True, "ok"

        self.metrics.inc("replication_failures")
        return False, "replication_failed"

    def get(self, key: str) -> str | None:
        """Return the live value for ``key``, or ``None`` if absent or tombstoned."""
        self.metrics.inc("get_requests")
        with self.lock:
            r = self.engine.kv.get(key)
            if r is None or isinstance(r, str):
                return r
            return r.get("v")

    def get_detail(self, key: str) -> dict[str, Any] | None:
        """Return a detailed view of a key for coordinator quorum merging.

        Returns a dict with ``value``, ``client_ts``, ``tombstone``, and
        optionally ``hlc_pt`` / ``hlc_l`` fields when HLC is enabled.
        Returns ``None`` if the key has never been written.
        """
        self.metrics.inc("get_requests")
        with self.lock:
            r = self.engine.kv.get(key)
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

    # ------------------------------------------------------------------
    # Observability
    # ------------------------------------------------------------------

    def status(self) -> dict[str, Any]:
        """Return a diagnostic snapshot of current Raft state."""
        with self.lock:
            return {
                "node_id": self.node_id,
                "bind": self.bind,
                "state": self.state,
                "term": self.engine.current_term,
                "leader_id": self.leader_id,
                "log_length": len(self.engine.log),
                "commit_index": self.engine.commit_index,
                "kv_keys": len(self.engine.kv),
            }

    def metrics_snapshot(self) -> dict[str, Any]:
        """Return a snapshot of counters merged with current Raft state."""
        with self.lock:
            snap = self.metrics.snapshot_counters()
            return {
                **snap,
                "state": self.state,
                "term": self.engine.current_term,
                "log_length": len(self.engine.log),
                "commit_index": self.engine.commit_index,
                "kv_keys": len(self.engine.kv),
            }

    def is_ready(self) -> bool:
        """Return ``True`` once this node has a known leader or is the leader."""
        with self.lock:
            return self.state == "leader" or (
                self.state == "follower" and self.leader_id is not None
            )

    def prometheus_metrics(self) -> str:
        """Render Raft metrics in OpenMetrics / Prometheus exposition format."""
        snap = self.metrics_snapshot()
        counters = {
            "dkvs_raft_put_requests_total": snap.get("put_requests", 0),
            "dkvs_raft_get_requests_total": snap.get("get_requests", 0),
            "dkvs_raft_delete_requests_total": snap.get("delete_requests", 0),
            "dkvs_raft_replication_failures_total": snap.get("replication_failures", 0),
        }
        gauges = {
            "dkvs_raft_log_length": snap["log_length"],
            "dkvs_raft_commit_index": snap["commit_index"],
            "dkvs_raft_kv_keys": snap["kv_keys"],
            "dkvs_raft_term": snap["term"],
        }
        self.metrics.labels["role"] = snap["state"]
        return render_prometheus(counters, gauges, self.metrics.labels)

    # ------------------------------------------------------------------
    # Internal RPC transport
    # ------------------------------------------------------------------

    def _rpc_post(
        self, address: str, path: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Execute an HTTP POST RPC to a peer with optional fault injection.

        Set ``DKVS_FAULT_RPC_DROP_PROB=0.1`` to randomly drop 10 % of outbound
        RPCs, simulating network partitions for testing election stability.

        Returns the decoded JSON response, or ``None`` on any failure.
        """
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
            with request.urlopen(req, timeout=_RPC_TIMEOUT_SEC) as response:
                return json.loads(response.read().decode("utf-8"))
        except (error.URLError, TimeoutError, OSError, json.JSONDecodeError):
            return None
