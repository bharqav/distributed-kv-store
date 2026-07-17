"""
Raft Replicated Log Entry Definition.

Represents an immutable state transition command appended to the Raft replicated log.
Supports operations: `put`, `delete`. Includes both physical `client_ts` and optional
Hybrid Logical Clock (`hlc_pt`, `hlc_l`) timestamps to resolve cross-replica ordering.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass
class LogEntry:
    """A single log entry inside a Raft replicated log."""

    term: int
    op: str
    key: str
    value: str | None = None
    client_ts: int | None = None
    hlc_pt: int | None = None
    hlc_l: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize log entry to a dictionary for WAL and Raft RPC payloads."""
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> LogEntry:
        """Deserialize a dictionary into a LogEntry instance."""
        return cls(
            term=int(payload["term"]),
            op=str(payload["op"]),
            key=str(payload["key"]),
            value=payload.get("value"),
            client_ts=int(payload["client_ts"]) if payload.get("client_ts") is not None else None,
            hlc_pt=int(payload["hlc_pt"]) if payload.get("hlc_pt") is not None else None,
            hlc_l=int(payload["hlc_l"]) if payload.get("hlc_l") is not None else None,
        )
