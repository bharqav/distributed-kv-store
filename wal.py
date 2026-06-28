"""Append-only WAL for Raft log entries; truncated after successful full-state persist."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


class RaftWAL:
    def __init__(self, path: Path) -> None:
        self.path = path

    def append(self, entry: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(entry, separators=(",", ":")) + "\n"
        with self.path.open("a", encoding="utf-8") as f:
            f.write(line)
            if os.environ.get("DKVS_WAL_FSYNC", "").lower() in ("1", "true", "yes"):
                f.flush()
                os.fsync(f.fileno())

    def truncate(self) -> None:
        if self.path.exists():
            self.path.write_text("")

    def read_all(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                out.append(json.loads(line))
        return out

    def rewrite(self, entries: list[dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not entries:
            self.truncate()
            return
        body = "\n".join(json.dumps(e, separators=(",", ":")) for e in entries) + "\n"
        self.path.write_text(body, encoding="utf-8")
