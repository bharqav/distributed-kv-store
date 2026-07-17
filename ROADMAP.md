# Roadmap

DKVS is intentionally minimal today. Each roadmap item is a real engineering challenge, not feature padding.

---

## Current Status: v0.1.0

A single Raft consensus group across N replicas, with consistent-hash-based key routing and tunable quorum reads/writes. Suitable for demos, learning, and understanding distributed systems fundamentals.

---

## v0.2 — Log Compaction & Snapshots

**Problem:** The Raft log grows unboundedly. A node that restarts must replay the entire log to rebuild the KV state machine. For long-running nodes with millions of entries, this is unacceptable.

**Solution:** Periodic Raft snapshots (§7 of the Raft paper):
- Leader triggers snapshot when log exceeds a configurable size threshold
- Snapshot contains the full KV state machine at a known `last_included_index`
- Log is truncated to entries after the snapshot point
- `InstallSnapshot` RPC sends snapshots to lagging followers

**Engineering challenges:**
- Atomic snapshot-then-truncate to avoid data loss on crash
- `InstallSnapshot` RPC for followers that have fallen far behind
- Snapshot size vs. checkpoint frequency tradeoff

---

## v0.3 — Multi-Shard Raft Groups

**Problem:** Today, all replicas form a single Raft group, meaning every node stores every key. This does not scale horizontally.

**Solution:** One independent Raft group per hash ring partition:
- N physical nodes split into M shard groups (e.g. 9 nodes → 3 groups of 3)
- Each shard owns a segment of the token ring
- Coordinator routes keys to the responsible shard group
- Leader election and log replication are independent per shard

**Engineering challenges:**
- Mapping shard group IDs to token ring ranges
- Shard group membership management
- Cross-shard operations (transactions are out of scope)

---

## v0.4 — Gossip-Based Membership

**Problem:** Coordinator node membership is updated via a manual API call (`POST /admin/membership`). There is no automatic detection of node failures or joins.

**Solution:** Gossip protocol (SWIM or similar):
- Nodes periodically probe a random peer subset
- Failures detected via indirect probing + suspicion periods
- Membership changes propagate via piggyback gossip on heartbeats
- Coordinator subscribes to membership events and rebuilds ring automatically

**Engineering challenges:**
- SWIM failure detector parameters (probe interval, suspicion multiplier)
- Handling false positives (transient network partitions vs. real failures)
- Integrating membership events with Raft group reconfiguration

---

## v0.5 — LSM-Tree Storage Backend

**Problem:** The current storage engine is an in-memory dict backed by a JSON snapshot. For datasets larger than RAM, this is not viable.

**Solution:** Log-Structured Merge Tree (LSM-tree):
- MemTable: in-memory sorted map for recent writes
- WAL: already exists — extend to serve as MemTable's durability layer
- SSTables: immutable sorted files on disk, written when MemTable exceeds threshold
- Compaction: background merging of SSTables to bound read amplification
- Bloom filters: probabilistic existence checks to avoid unnecessary disk reads

**Engineering challenges:**
- Compaction strategy (size-tiered vs. leveled)
- Concurrent reads during compaction
- Integration with Raft commit pipeline (WAL doubles as Raft log)

---

## v0.6 — Production Hardening

Things a real production system would need that are currently out of scope:

- **Read-your-writes consistency**: clients always read from the replica they last wrote to
- **Linearisable reads**: leader lease or ReadIndex mechanism to avoid stale reads on followers
- **Backpressure**: flow control when followers lag behind the leader
- **Rate limiting**: per-client request throttling on the coordinator
- **gRPC transport**: replace HTTP/1.1 with gRPC for lower overhead and bidirectional streaming
- **Auth**: mTLS between nodes (not just client-to-node TLS)
- **Kubernetes**: Helm chart, pod disruption budgets, persistent volume claims

---

## What Will Not Be Added

- **Distributed transactions (2PC, Paxos-based)**: out of scope for a KV store
- **SQL layer**: this is not a relational database
- **Change data capture / streaming**: out of scope
- **Multi-region geo-replication**: requires fundamentally different consensus (Raft is single-DC optimised)

See [docs/future_work.md](docs/future_work.md) for an honest assessment of current limitations.
