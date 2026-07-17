"""
DKVS: Distributed Key-Value Store.

A production-grade, sharded, replicated distributed key-value store in Python.
Features Raft consensus per replica group, consistent hashing with virtual nodes,
tunable R/W quorums, Hybrid Logical Clocks (HLC), Write-Ahead Logs (WAL),
and Prometheus observability.
"""

from __future__ import annotations

__version__ = "0.1.0"
