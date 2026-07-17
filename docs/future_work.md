# Future Work & Current Limitations

DKVS is a production-**oriented** project, not a production-**ready** one.
This document is an honest assessment of current limitations and what real production
hardening would require.

---

## Current Limitations

### 1. In-Memory State Machine

The KV state machine is a Python `dict` in RAM. Once the data set exceeds available
memory, the system fails. A production system would use an LSM-tree (RocksDB, LevelDB,
or a custom implementation) with MemTable + SSTable + compaction.

**Impact**: Limited to data sets that fit in RAM. No background compaction.

### 2. No Log Compaction

The Raft log grows unboundedly. A node that restarts must replay the entire log to
rebuild the KV state. For a node that has processed 10M operations, startup could
take minutes.

**What's needed**: Raft §7 snapshots — periodic full-state snapshots that allow
log truncation, plus `InstallSnapshot` RPC for lagging followers.

### 3. Single Raft Group

All replicas form one Raft consensus group. Every write is replicated to every node.
There is no key-range partitioning at the consensus level.

**What's needed**: Multi-shard Raft groups (one per hash ring segment). Each shard
group is independent, allowing horizontal write scaling.

**Impact**: Write throughput is bounded by single-leader Raft replication speed.

### 4. No Linearisable Reads

Reads from follower nodes may return stale values. The `?R=N` quorum read reduces
staleness but does not eliminate it — a follower that lags by one heartbeat interval
(500 ms) will return a slightly old value.

**What's needed**: ReadIndex or lease-based reads (Raft §6.4) to guarantee
linearisable reads without going to disk.

### 5. No Automatic Membership Management

Adding or removing nodes requires a manual `POST /admin/membership` call to each
coordinator instance. There is no automatic failure detection or ring rebalancing.

**What's needed**: SWIM gossip protocol for failure detection, automatic ring updates
on membership changes, and data migration tooling.

### 6. No Backpressure or Rate Limiting

If clients send more requests than the system can handle, requests queue up in the
HTTP server thread pool until timeouts fire. There is no adaptive admission control.

**What's needed**: Token bucket rate limiting at the coordinator, configurable
concurrency limits, and graceful degradation (shed load before timing out).

### 7. HTTP/1.1 Transport

Every Raft RPC and coordinator fan-out uses HTTP/1.1. For high-throughput production
use, gRPC with HTTP/2 multiplexing and protocol buffers would reduce per-request
overhead significantly.

**What's needed**: Replace `urllib`-based RPC with a proper gRPC client/server.

### 8. No Multi-Node TLS Authentication

TLS is supported for client-to-node connections (`DKVS_TLS_CERT` + `DKVS_TLS_KEY`).
But inter-node Raft RPCs run over plain HTTP — any process on the same network
can forge AppendEntries or RequestVote messages.

**What's needed**: Mutual TLS for all inter-node communication.

### 9. No Durability Guarantees by Default

WAL and snapshot fsync are disabled by default. Kernel write buffers are flushed
asynchronously. A kernel crash (not just process crash) can lose up to a few seconds
of writes.

**What's needed**: Enable `DKVS_WAL_FSYNC=1` and `DKVS_PERSIST_FSYNC=1` for
strong durability. This significantly reduces write throughput.

---

## What Would Production Hardening Look Like?

A production-grade version of DKVS would require:

| Area | Work |
|------|------|
| Storage | LSM-tree backend (MemTable + SSTable + compaction + Bloom filters) |
| Consensus | Log compaction + snapshots + InstallSnapshot RPC |
| Sharding | Multi-shard Raft groups + range-based key routing |
| Reads | ReadIndex or leader leases for linearisable reads |
| Transport | gRPC + Protocol Buffers + HTTP/2 |
| Security | mTLS for inter-node, RBAC for client auth |
| Membership | SWIM gossip + automatic ring rebalancing |
| Ops | Kubernetes Helm chart + pod disruption budgets + automated backups |

This is roughly the scope of [etcd](https://etcd.io), [CockroachDB](https://www.cockroachlabs.com),
or [TiKV](https://tikv.org) — multi-year engineering efforts by large teams.

DKVS intentionally does not try to be these systems. Its value is demonstrating the
**core engineering concepts** in a codebase small enough to understand completely.

---

## Deliberate Non-Features

The following were considered and explicitly excluded:

- **Distributed transactions (2PC)**: adds significant complexity, out of scope for KV
- **SQL / relational layer**: this is a key-value store, not a database
- **Change data capture**: out of scope
- **Multi-region geo-replication**: Raft latency is not suitable for cross-region WAN

See [ROADMAP.md](../ROADMAP.md) for features that *will* be added in future versions.
