"""
Stateless Coordinator & Routing Engine (`Coordinator`).

Acts as the cluster entrypoint, mapping keys to responsible physical replicas via
`ConsistentHashRing`, enforcing read (`R`) and write (`W`) quorum fan-outs,
and dynamically rebuilding the hash ring when cluster membership changes (`/admin/membership`).
"""

from __future__ import annotations

import threading
from typing import Any

from dkvs.exceptions import ConfigurationError
from dkvs.observability.metrics import MetricsRegistry
from dkvs.routing.ring import ConsistentHashRing


def parse_nodes(nodes_str: str) -> dict[str, str]:
    """Parse comma-separated node mapping (`n1=127.0.0.1:5001,n2=127.0.0.1:5002`)."""
    nodes: dict[str, str] = {}
    for item in nodes_str.split(","):
        if not item.strip():
            continue
        try:
            node_id, addr = item.split("=", 1)
            nodes[node_id.strip()] = addr.strip()
        except ValueError as exc:
            raise ConfigurationError(f"invalid node specification string: {item!r}") from exc
    if not nodes:
        raise ConfigurationError("at least one node specification required")
    return nodes


class Coordinator:
    """
    Stateless coordinator engine for routing and quorum fan-out across shard replicas.
    """

    def __init__(
        self,
        nodes: dict[str, str],
        replication_factor: int = 3,
        vnodes: int = 64,
        default_r: int = 1,
        default_w: int = 1,
        registry: MetricsRegistry | None = None,
    ) -> None:
        if not nodes:
            raise ConfigurationError("nodes dictionary cannot be empty")
        self._lock = threading.RLock()
        self.nodes = dict(nodes)
        self._vnodes = vnodes
        self.replication_factor = replication_factor
        self.default_r = default_r
        self.default_w = default_w
        self.ring = ConsistentHashRing(sorted(self.nodes.keys()), vnodes=vnodes)
        self.metrics = registry or MetricsRegistry(prefix="dkvs_coordinator")

    def owners_for(self, key: str) -> list[tuple[str, str]]:
        """Return list of `(node_id, address)` tuples responsible for storing `key`."""
        with self._lock:
            node_ids = self.ring.owners_for(key, replication_factor=self.replication_factor)
            return [(node_id, self.nodes[node_id]) for node_id in node_ids]

    def update_membership(self, nodes: dict[str, str]) -> None:
        """
        Replace physical node map and rebuild the consistent hash ring.
        Thread-safe: holds `_lock` while replacing internal state.
        """
        if not nodes:
            raise ConfigurationError("nodes dictionary must be non-empty")
        with self._lock:
            self.nodes = dict(nodes)
            self.ring = ConsistentHashRing(sorted(self.nodes.keys()), vnodes=self._vnodes)
            if self.replication_factor > len(self.nodes):
                self.replication_factor = len(self.nodes)

    def state(self) -> dict[str, Any]:
        """Return snapshot of current coordinator configuration and hash ring state."""
        with self._lock:
            n = min(self.replication_factor, len(self.nodes))
            return {
                "nodes": dict(self.nodes),
                "N": n,
                "replication_factor": self.replication_factor,
                "ring_vnodes": self.ring.vnodes,
                "default_R": self.default_r,
                "default_W": self.default_w,
                "quorum_note": "Strong read/write overlap when R + W > N (per Dynamo-style tuning).",
            }
