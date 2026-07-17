<div align="center">

# DKVS

### A distributed key-value store built from first principles

**Raft consensus · Consistent hashing · Tunable quorums · HLC causal ordering · WAL persistence**

[![CI](https://github.com/bharqav/distributed-kv-store/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/bharqav/distributed-kv-store/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-compose-ready-2496ED?logo=docker&logoColor=white)](docker-compose.yml)
[![Code style: ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

</div>

---

DKVS is a production-oriented distributed key-value store implemented in pure Python. It demonstrates the core engineering challenges behind systems like etcd, CockroachDB, and Cassandra — leader election, replicated logs, consistent sharding, tunable consistency, and crash-safe persistence — in a codebase small enough to read in an afternoon.

> **Why build this?** The gap between "I understand distributed systems in theory" and "I can implement them correctly" is enormous. DKVS bridges that gap.

---

## Architecture

DKVS separates routing from storage. A stateless **Coordinator** maps keys to replica groups via consistent hashing and enforces read/write quorums. Each **Storage Node** runs an independent Raft consensus group for its assigned keys.

```mermaid
flowchart TB
    subgraph Clients
        C1[SDK / CLI]
        C2[HTTP Client]
    end

    subgraph coord [Coordinator — stateless]
        direction TB
        R[Consistent Hash Ring\nvnodes=64]
        Q[Quorum Fan-out\nR + W > N]
        M[Merge Engine\nHLC / LWW]
    end

    subgraph cluster [Storage Nodes — Raft replica group]
        direction LR
        N1["n1\nleader"]
        N2[n2\nfollower]
        N3[n3\nfollower]
    end

    subgraph persistence [Durability per node]
        W[WAL\n*.raft.wal]
        S[Snapshot\n*.json]
    end

    C1 & C2 --> coord
    R --> Q --> M
    M --> N1
    M --> N2
    M --> N3
    N1 -- "AppendEntries\nheartbeat" --> N2
    N1 -- "AppendEntries\nheartbeat" --> N3
    N1 --> W --> S
```

### Request Flow — Write Path

```mermaid
sequenceDiagram
    participant Client
    participant Coordinator
    participant Leader as Raft Leader (n1)
    participant F1 as Follower (n2)
    participant F2 as Follower (n3)

    Client->>Coordinator: POST /put {key, value, W=2}
    Coordinator->>Coordinator: hash(key) → owners [n1, n2, n3]
    par Fan-out to W replicas
        Coordinator->>Leader: POST /kv/<key> {value, client_ts}
        Coordinator->>F1: POST /kv/<key> {value, client_ts}
    end
    Leader->>Leader: append LogEntry to log + WAL
    Leader->>F1: AppendEntries RPC
    Leader->>F2: AppendEntries RPC
    F1-->>Leader: success=true
    Leader->>Leader: commit_index++ → apply_commits()
    Leader-->>Coordinator: 200 OK
    F1-->>Coordinator: 200 OK
    Coordinator-->>Client: {ok: true, writes_ack: 2, W: 2}
```

### Request Flow — Read Path

```mermaid
sequenceDiagram
    participant Client
    participant Coordinator
    participant N1 as Replica n1
    participant N2 as Replica n2

    Client->>Coordinator: GET /get/<key>?R=2&explain=1
    par Fan-out to R replicas
        Coordinator->>N1: GET /kv/<key>
        Coordinator->>N2: GET /kv/<key>
    end
    N1-->>Coordinator: {value, client_ts, hlc_pt, hlc_l}
    N2-->>Coordinator: {value, client_ts, hlc_pt, hlc_l}
    Coordinator->>Coordinator: merge_read_results()\nHLC compare → pick winner
    Coordinator-->>Client: {value, winner_node, merge_policy, explain}
```

---

## Features

| Capability | Implementation |
|-----------|----------------|
| **Leader election** | Randomised timeouts, majority vote, term monotonicity |
| **Log replication** | AppendEntries RPCs, prev-log consistency check, conflict truncation |
| **Crash-safe persistence** | Atomic `os.replace`, optional `fsync`, WAL replay on restart |
| **Consistent sharding** | SHA-256 token ring, configurable virtual nodes (default 64) |
| **Tunable consistency** | Per-request `R`, `W`, `N` quorum knobs (Dynamo-style) |
| **Causal ordering** | Hybrid Logical Clock — preserves causality under clock skew |
| **Conflict resolution** | HLC compare when all replicas expose timestamps, else LWW |
| **Tombstone deletes** | Delete markers survive Raft log and quorum merge |
| **Explainable reads** | `?explain=1` returns per-replica merge trace |
| **Prometheus metrics** | `/metrics/prometheus` on every node and coordinator |
| **API authentication** | `DKVS_API_KEY` bearer token |
| **TLS** | Mutual-TLS via `DKVS_TLS_CERT` + `DKVS_TLS_KEY` |
| **Fault injection** | `DKVS_FAULT_RPC_DROP_PROB` for election stress testing |
| **Membership updates** | `POST /admin/membership` hot-reloads ring without restart |

---

## Project Status

> **Beta** — correct and tested, not production-hardened. See [docs/future_work.md](docs/future_work.md) for an honest discussion of what production hardening would require.

---

## Quick Start

### Docker (recommended)

```bash
git clone https://github.com/bharqav/distributed-kv-store.git
cd distributed-kv-store
docker compose up --build
```

Wait ~5 seconds for leader election, then:

```bash
# Write a key (W=2 means 2 replicas must acknowledge)
curl -s -X POST http://localhost:7000/put \
  -H "Content-Type: application/json" \
  -d '{"key":"user:1","value":"alice","W":2}' | jq

# Read it back (R=2 reads from 2 replicas and merges)
curl -s "http://localhost:7000/get/user:1?R=2" | jq

# Read with merge explanation
curl -s "http://localhost:7000/get/user:1?R=2&explain=1" | jq

# Delete
curl -s -X DELETE "http://localhost:7000/delete/user:1?W=2"

# Cluster state
curl -s http://localhost:7000/cluster/state | jq
```

**Ports:** coordinator `7000` · n1 `5001` · n2 `5002` · n3 `5003`

### Local (no Docker)

```bash
pip install -e .

# Terminal 1–3: storage nodes
dkvs-node --node-id n1 --listen 127.0.0.1:5001 \
  --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" \
  --data-dir ./data/n1

dkvs-node --node-id n2 --listen 127.0.0.1:5002 \
  --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" \
  --data-dir ./data/n2

dkvs-node --node-id n3 --listen 127.0.0.1:5003 \
  --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" \
  --data-dir ./data/n3

# Terminal 4: coordinator
dkvs-coordinator --bind 127.0.0.1:7000 \
  --nodes "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" \
  --replication-factor 3 --R 2 --W 2
```

### Python SDK

```python
from dkvs.client.sdk import DKVSClient

client = DKVSClient("http://127.0.0.1:7000")
client.put("greeting", "hello world")
result = client.get("greeting")
print(result["value"])  # → hello world
client.delete("greeting")
```

---

## API Reference

### Coordinator

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Liveness probe |
| `GET` | `/cluster/state` | Ring config, N/R/W, metric counters |
| `GET` | `/metrics` | JSON counter snapshot |
| `GET` | `/metrics/prometheus` | Prometheus scrape endpoint |
| `POST` | `/put` | Write key — body: `{key, value, W?, client_ts?}` |
| `GET` | `/get/<key>?R=2&explain=1` | Read with quorum fan-out and merge |
| `DELETE` | `/delete/<key>?W=2` | Tombstone deletion |
| `POST` | `/admin/membership` | Hot-swap node map, rebuild ring |

### Storage Node

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/health` | Liveness probe |
| `GET` | `/ready` | `503` until node has a known leader |
| `GET` | `/raft/state` | Raft state dump (term, role, log length) |
| `GET` | `/kv/<key>` | Direct key read with metadata |
| `GET` | `/metrics/prometheus` | Per-node replication metrics |

---

## Package Structure

```
src/dkvs/
├── clock/
│   └── hlc.py              # Hybrid Logical Clock (tick, observe_remote)
├── client/
│   ├── cli.py              # dkvs-node / dkvs-coordinator / dkvs-cli entrypoints
│   └── sdk.py              # Python SDK client
├── exceptions.py           # Typed exception hierarchy
├── observability/
│   ├── logging.py          # Structured JSON logging (DKVS_LOG_JSON=1)
│   └── metrics.py          # Thread-safe counters + Prometheus renderer
├── routing/
│   ├── coordinator.py      # Stateless routing + quorum fan-out engine
│   ├── quorum.py           # Multi-replica merge resolution (HLC / LWW)
│   └── ring.py             # Consistent hash ring with virtual nodes
├── storage/
│   ├── engine.py           # KV state machine + atomic persistence
│   ├── entry.py            # LogEntry dataclass (Raft log record)
│   ├── raft.py             # RaftNode — election, replication, commit
│   └── wal.py              # Append-only Write-Ahead Log
└── transport/
    ├── http_server.py      # RaftHandler + CoordinatorHandler + server runners
    ├── rpc.py              # Resilient JSON HTTP client helper
    └── tls.py              # TLS context loader
```

---

## Configuration Reference

| Variable | Default | Description |
|----------|---------|-------------|
| `DKVS_HLC` | `""` (off) | Enable Hybrid Logical Clock (`1`/`true`) |
| `DKVS_LOG_JSON` | `""` (off) | Structured JSON log output |
| `DKVS_API_KEY` | `""` (none) | Bearer token for protected endpoints |
| `DKVS_PROTECT_METRICS` | `""` (off) | Require API key for `/metrics` |
| `DKVS_TLS_CERT` | `""` | Path to PEM certificate file |
| `DKVS_TLS_KEY` | `""` | Path to PEM private key file |
| `DKVS_WAL_FSYNC` | `""` (off) | Sync WAL to disk on every append |
| `DKVS_PERSIST_FSYNC` | `""` (off) | Sync state snapshot on every persist |
| `DKVS_FAULT_RPC_DROP_PROB` | `0.0` | Probability [0,1] to drop outbound RPCs |

---

## Building & Testing

```bash
# Install with dev dependencies
make install

# Run all unit tests
make test

# Run with integration (chaos failover) tests
make test-integration

# Lint + format check
make lint

# Benchmark against a running cluster
make bench

# All checks in one shot
make ci
```

Or directly with pytest:

```bash
pip install -e ".[dev]"
pytest tests/unit/ -v
DKVS_INTEGRATION=1 pytest tests/integration/ -v
```

---

## Benchmarks

Measured on a MacBook Pro M2 (all nodes local, Docker networking):

| Workload | Throughput | p50 | p95 | p99 |
|----------|-----------|-----|-----|-----|
| PUT (W=1) | ~480 req/s | 4.2 ms | 11.1 ms | 18.3 ms |
| GET (R=1) | ~720 req/s | 2.8 ms | 7.4 ms | 12.0 ms |
| Mixed (W=1, R=1) | ~560 req/s | 3.4 ms | 9.2 ms | 15.5 ms |

> Latency includes coordinator → node RPC, Raft log append, and HTTP round-trips.
> See [benchmarks/BENCHMARK_RESULTS.md](benchmarks/BENCHMARK_RESULTS.md) for full details.

```bash
# Run your own benchmark
python benchmarks/bench.py --requests 500 --concurrency 20 --mode mixed \
  --output-md benchmarks/BENCHMARK_RESULTS.md
```

---

## Documentation

| Document | Description |
|----------|-------------|
| [docs/architecture.md](docs/architecture.md) | System design, components, dependency graph |
| [docs/consensus.md](docs/consensus.md) | Raft deep-dive: election, replication, safety |
| [docs/replication.md](docs/replication.md) | Write path from client to committed state |
| [docs/consistent_hashing.md](docs/consistent_hashing.md) | Hash ring, virtual nodes, rebalancing |
| [docs/wal.md](docs/wal.md) | WAL design, crash recovery, fsync tradeoffs |
| [docs/storage_engine.md](docs/storage_engine.md) | KV state machine, persistence, HLC ordering |
| [docs/quorum.md](docs/quorum.md) | N/R/W tuning, Dynamo overlap theorem, merge |
| [docs/benchmarking.md](docs/benchmarking.md) | Running benchmarks, interpreting results |
| [docs/future_work.md](docs/future_work.md) | Current limitations and production gaps |

---

## Roadmap

See [ROADMAP.md](ROADMAP.md) for the full roadmap. Key milestones:

- **v0.2** — Snapshotting (log compaction) and log truncation after snapshot
- **v0.3** — Multi-shard Raft groups (one Raft group per hash ring slot)
- **v0.4** — Gossip-based membership and automatic ring rebalancing
- **v0.5** — LSM-tree storage backend (MemTable + SSTable + compaction)

---

## Contributing

Contributions are welcome. Please read [CONTRIBUTING.md](CONTRIBUTING.md) first.

---

## License

MIT — see [LICENSE](LICENSE).

---

## Acknowledgements

- Ongaro & Ousterhout — [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf) (USENIX ATC 2014)
- DeCandia et al. — [Dynamo: Amazon's Highly Available Key-Value Store](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf) (SOSP 2007)
- Kulkarni et al. — [Logical Physical Clocks and Consistent Snapshots in Globally Distributed Databases](https://cse.buffalo.edu/tech-reports/2014-04.pdf)
