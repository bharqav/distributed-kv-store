"""
Write-Ahead Log (WAL) for Raft Log Persistence.

Why a WAL?
Raft requires every node to durably record `term`, `voted_for`, and newly appended `log`
entries before answering RPCs (`append_entries`, `request_vote`, or client commands).
Rewriting the entire state file (`*.json`) on every log append is O(N) and creates
excessive disk write amplification under high write throughput.

The WAL provides an O(1) append-only file (`*.raft.wal`). When entries are added to Raft,
they are immediately appended to the WAL line-by-line using compact JSON separators.
When a full state checkpoint is taken (`_persist`), the WAL is truncated to zero length.
On crash recovery, the node loads the checkpoint `*.json` and replays any uncheckpointed
entries from `*.raft.wal`.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from dkvs.storage.entry import LogEntry


class RaftWAL:
    """
    Append-only Write-Ahead Log for Raft entries.
    Provides optional synchronous disk flushing when `DKVS_WAL_FSYNC=1`.
    """

    def __init__(self, path: Path) -> None:
        self.path = path

    def append(self, entry: LogEntry | dict[str, Any]) -> None:
        """Append a single log entry or dictionary to the WAL."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = entry.to_dict() if isinstance(entry, LogEntry) else entry
        line = json.dumps(payload, separators=(",", ":")) + "\n"
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line)
            if os.environ.get("DKVS_WAL_FSYNC", "").lower() in ("1", "true", "yes"):
                f.flush()
                os.fsync(f.fileno())

    def truncate(self) -> None:
        """Truncate the WAL file after a successful full-state checkpoint."""
        if self.path.exists():
            self.path.write_text("", encoding="utf-8")

    def read_all(self) -> list[dict[str, Any]]:
        """Read all valid JSON log entry lines from the WAL."""
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except json.JSONDecodeError:
                    # Partial write or corrupted trailing entry during crash
                    break
        return out

    def rewrite(self, entries: list[LogEntry | dict[str, Any]]) -> None:
        """Rewrite the entire WAL with the specified list of entries (e.g. log truncation)."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not entries:
            self.truncate()
            return
        payloads = [e.to_dict() if isinstance(e, LogEntry) else e for e in entries]
        body = "\n".join(json.dumps(p, separators=(",", ":")) for p in payloads) + "\n"
        self.path.write_text(body, encoding="utf-8")
