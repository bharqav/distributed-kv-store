"""
Storage Engine & Durable State Machine.

Encapsulates node-local Raft persistent state (`current_term`, `voted_for`, `log`) and
the key-value state machine (`kv` map). Provides atomic disk snapshots via `os.replace`
and crash recovery by replaying the append-only Write-Ahead Log (`RaftWAL`).
"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Any

from dkvs.clock.hlc import HybridLogicalClock, hlc_compare
from dkvs.storage.entry import LogEntry
from dkvs.storage.wal import RaftWAL

__all__ = ["StorageEngine"]


class StorageEngine:
    """
    Thread-safe storage engine managing persistent Raft log, terms, and state machine view.
    Ensures durability through atomic temporary file replacement and WAL replay.
    """

    def __init__(self, node_id: str, data_dir: Path, hlc: HybridLogicalClock | None = None) -> None:
        self.node_id = node_id
        self.data_path = data_dir / f"{node_id}.json"
        self.wal = RaftWAL(data_dir / f"{node_id}.raft.wal")
        self.hlc = hlc or HybridLogicalClock()
        self.lock = threading.RLock()

        self.current_term: int = 0
        self.voted_for: str | None = None
        self.log: list[LogEntry] = []
        self.commit_index: int = -1
        self.last_applied: int = -1

        # Key-Value map: key -> {"v": str|None, "ts": int, "hlc_pt": int, "hlc_l": int}
        # "v": None represents a delete tombstone.
        self.kv: dict[str, Any] = {}
        self._last_persisted_state: tuple[Any, ...] | None = None

        self.load()

    def persist(self, force: bool = False) -> None:
        """
        Atomically write full state to disk and truncate WAL when state changes.
        Uses `*.json.tmp` + `os.replace` to prevent partial corruption during power loss.
        If `DKVS_PERSIST_FSYNC=1`, flushes and syncs directory and file handles.
        """
        with self.lock:
            state_sig = (
                self.current_term,
                self.voted_for,
                len(self.log),
                self.commit_index,
                self.last_applied,
                len(self.kv),
            )
            if not force and self._last_persisted_state == state_sig and self.data_path.exists():
                return
            self.data_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "current_term": self.current_term,
                "voted_for": self.voted_for,
                "log": [e.to_dict() for e in self.log],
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
            self._last_persisted_state = state_sig

    def load(self) -> None:
        """
        Load state from disk snapshot (`*.json`) and merge any uncheckpointed entries from WAL.
        Advances state machine (`kv`) up to `commit_index`.
        """
        with self.lock:
            log_len_after_json = 0
            if self.data_path.exists():
                try:
                    payload = json.loads(self.data_path.read_text(encoding="utf-8"))
                    self.current_term = int(payload.get("current_term", 0))
                    self.voted_for = payload.get("voted_for")
                    self.log = [LogEntry.from_dict(entry) for entry in payload.get("log", [])]
                    self.commit_index = int(payload.get("commit_index", -1))
                    self.last_applied = int(payload.get("last_applied", -1))
                    self.kv = payload.get("kv", {})
                    log_len_after_json = len(self.log)
                except json.JSONDecodeError:
                    pass

            extra = self.wal.read_all()
            for d in extra:
                e = LogEntry.from_dict(d)
                if not self.log or e != self.log[-1]:
                    self.log.append(e)

            if self.commit_index >= len(self.log):
                self.commit_index = max(-1, len(self.log) - 1)
            if len(self.log) > log_len_after_json or self.last_applied < self.commit_index:
                self.apply_commits()

    def append_entry(self, entry: LogEntry) -> int:
        """Append entry to memory and WAL, returning its index."""
        with self.lock:
            self.log.append(entry)
            self.wal.append(entry)
            return len(self.log) - 1

    def rewrite_wal(self) -> None:
        """Rewrite WAL when log entries are truncated during Raft conflict reconciliation."""
        with self.lock:
            self.wal.rewrite(self.log)

    def _incoming_beats_current(self, key: str, entry: LogEntry) -> bool:
        """Determine whether a new log entry supersedes the currently stored value.

        Resolution priority
        -------------------
        1. If **both** the incoming entry and the stored record carry HLC timestamps
           ``(hlc_pt, hlc_l)``, we use :func:`~dkvs.clock.hlc.hlc_compare` for
           causally-correct ordering.  This is the preferred path when all nodes
           run with ``DKVS_HLC=1``.
        2. If only the incoming entry has an HLC, it wins unconditionally (HLC
           nodes are assumed to have better clock discipline).
        3. If only the stored record has an HLC and the incoming entry does not,
           the stored record wins — we never regress from HLC-aware to LWW.
        4. If neither has an HLC, we fall back to Last-Write-Wins on ``client_ts``.
           Ties (``>=``) are broken in favour of the incoming entry.
        """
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

    def apply_commits(self) -> None:
        """Apply all committed log entries to the in-memory key-value state machine.

        Advances ``last_applied`` from its current position up to ``commit_index``,
        applying each log entry in sequence. Entries with operations other than
        ``put`` and ``delete`` are silently skipped for forward-compatibility.
        """
        with self.lock:
            while self.last_applied < self.commit_index:
                self.last_applied += 1
                entry = self.log[self.last_applied]
                ts = entry.client_ts if entry.client_ts is not None else 0

                if entry.op in ("put", "delete"):
                    if self._incoming_beats_current(entry.key, entry):
                        rec: dict[str, Any] = {
                            "v": entry.value if entry.op == "put" else None,
                            "ts": ts,
                        }
                        if entry.hlc_pt is not None:
                            rec["hlc_pt"] = entry.hlc_pt
                            rec["hlc_l"] = entry.hlc_l if entry.hlc_l is not None else 0
                        self.kv[entry.key] = rec
