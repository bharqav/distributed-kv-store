# Architecture

DKVS is a distributed key-value store built from first principles. This document
explains the overall system design, how components relate, and why the design was
structured this way.

---

## System Overview

DKVS separates two concerns that are often conflated in simpler systems:

1. **Where should this key live?** (routing and sharding)
2. **Is this write safe to acknowledge?** (consensus and replication)

```mermaid
graph TB
    subgraph external [External]
        SDK[Python SDK]
        CLI[dkvs-cli]
        HTTP[HTTP Client]
    end

    subgraph coord [Coordinator — stateless, horizontally scalable]
        Ring[ConsistentHashRing\nVirtual nodes]
        Quorum[Quorum Fan-out\nR / W / N knobs]
        Merge[Merge Engine\nHLC ▸ LWW ▸ tombstone]
    end

    subgraph shard [Storage Node — one per replica]
        RaftNode[RaftNode\nconsensus state machine]
        Engine[StorageEngine\nKV state machine]
        WAL[RaftWAL\nappend-only log]
        Snapshot[JSON Snapshot\natomic os.replace]
    end

    SDK & CLI & HTTP --> coord
    Ring --> Quorum --> Merge
    Merge --> RaftNode
    RaftNode --> Engine
    Engine --> WAL
    Engine --> Snapshot
```

---

## Components

### Coordinator (`routing/coordinator.py`)

The coordinator is **stateless** — it holds no persistent state and can be run
as multiple instances behind a load balancer. Its responsibilities:

1. Parse the `--nodes` map and build a `ConsistentHashRing`
2. For each client request, determine the responsible replica set
3. Fan out reads/writes to `R` or `W` replicas concurrently
4. Merge read responses using `merge_read_results`
5. Enforce quorum: fail the request if fewer than R/W replicas respond

Because the coordinator is stateless, it is not a single point of failure.

### ConsistentHashRing (`routing/ring.py`)

Maps keys to physical nodes using SHA-256 hashed tokens on a ring `[0, 2^64-1]`.
Each physical node occupies `vnodes` positions on the ring (default 64) to
produce even statistical load distribution.

See [consistent_hashing.md](consistent_hashing.md) for the full design rationale.

### RaftNode (`storage/raft.py`)

Each storage node runs an independent instance of the Raft consensus state machine.
It manages:

- **Role transitions**: follower → candidate → leader → follower
- **Leader election**: randomised timeouts, RequestVote broadcast, majority vote
- **Log replication**: AppendEntries RPCs, prev-log consistency check, conflict resolution
- **Commit index**: advancement when a majority of `match_index` values exceed an entry

The `RaftNode` does not handle I/O directly — it delegates to `StorageEngine` for
all persistence and calls `_rpc_post` for inter-node HTTP communication.

### StorageEngine (`storage/engine.py`)

Manages all durable state for one replica:

- **Raft persistent state**: `current_term`, `voted_for`, `log` (array of `LogEntry`)
- **State machine**: `kv` (in-memory dict) built by applying committed log entries
- **Persistence**: atomic JSON snapshot via `os.replace` plus WAL for durability

The `StorageEngine` is deliberately separated from the Raft state machine so that
the storage backend could be swapped (e.g., to an LSM-tree) without touching the
consensus logic.

### RaftWAL (`storage/wal.py`)

An append-only file (`*.raft.wal`) that records log entries between full
checkpoints. Provides O(1) durability for individual log appends without
rewriting the entire state file.

See [wal.md](wal.md) for the full design.

### HybridLogicalClock (`clock/hlc.py`)

Optional causal ordering component. When `DKVS_HLC=1`, every write operation
is stamped with an HLC timestamp `(pt, l)`. The merge engine uses HLC comparison
to resolve conflicts across replicas rather than falling back to wall-clock LWW.

See [storage_engine.md](storage_engine.md) for conflict resolution semantics.

---

## Package Dependency Graph

```mermaid
graph LR
    transport --> storage
    transport --> routing
    routing --> exceptions
    routing --> observability
    storage --> clock
    storage --> exceptions
    storage --> observability
    client --> transport
    client --> routing
    client --> storage
    client --> exceptions
```

The dependency flow is strictly top-down. `storage` and `routing` are independent
subsystems. Neither depends on the other, which makes testing in isolation straightforward.

---

## Design Decisions

### Why Python?

Python's threading model (GIL) is acceptable here because the dominant cost in a
distributed KV store is **network I/O**, not CPU. `ThreadingHTTPServer` handles
concurrent connections, and `ThreadPoolExecutor` parallelises quorum fan-out.
The GIL does not block threads waiting on network or disk I/O.

### Why HTTP/JSON instead of gRPC?

Deliberate simplicity. HTTP/JSON means the system is inspectable with `curl`,
debuggable with a browser, and requires zero code generation. For a portfolio
project demonstrating distributed systems concepts, observability matters more
than raw throughput.

A gRPC transport layer is a natural v0.6 upgrade path.

### Why a monolithic shard group?

v0.1 intentionally uses a single Raft group across all nodes. This makes the
Raft semantics easy to reason about and test. Multi-shard Raft groups (one per
hash ring segment) are the v0.3 roadmap item.

### Why no external dependencies?

The entire system runs on Python's standard library. This eliminates:
- Version conflicts with existing Python environments
- External processes (no Redis, no ZooKeeper, no Kafka)
- Cognitive overhead of understanding framework internals

The tradeoff is more implementation code, which is intentional for a learning project.
