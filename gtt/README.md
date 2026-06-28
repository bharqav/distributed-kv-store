# DKVS — Distributed Key-Value Store

**Portfolio-grade** implementation of a sharded, replicated KV store: **Raft-style consensus** per replica group, **consistent hashing** with virtual nodes, **tunable R/W/N quorums**, **last-write-wins** timestamps with delete tombstones, **Prometheus metrics**, **Docker Compose** demo, and **CI**.

This repo is designed to **read like a serious systems project** on your GitHub and in interviews—not a toy CRUD app.

---

## Why this stands out (the “10/10 portfolio” checklist)

| Capability | What you can say in an interview |
|------------|----------------------------------|
| Replication + failover | Leader election, log replication, majority commit (Raft-style) |
| Horizontal sharding | Hash ring + vnodes; coordinator routes keys to replica sets |
| Tunable consistency | **N**, **R**, **W**; overlap **R + W > N** for stronger read/write coverage |
| Conflict handling | LWW via `client_ts`; optional **HLC** (`DKVS_HLC=1`) for better ordering under clock skew; tombstones for deletes |
| Debuggable reads | Coordinator `GET /get/<key>?explain=1` returns merge trace (LWW vs HLC) |
| Ops / observability | JSON + **Prometheus** text (`/metrics/prometheus`), readiness (`/ready`) |
| Reproducible demo | **Docker Compose** brings up 3 nodes + coordinator |
| Quality bar | Unit tests, `pyproject.toml`, GitHub Actions CI |

---

## Architecture (high level)

```mermaid
flowchart LR
  subgraph clients [Clients / CLI]
    C[HTTP]
  end
  subgraph coord [Coordinator]
    R[Consistent hash ring]
    Q[R/W quorum fan-out]
  end
  subgraph cluster [Replica group Raft-style]
    N1[n1]
    N2[n2]
    N3[n3]
  end
  C --> coord
  R --> Q
  Q --> N1
  Q --> N2
  Q --> N3
```

- **Storage nodes** (`raft_kv.py`): replicated log, state machine, persistence.
- **Coordinator** (`coordinator.py`): maps keys → owners, enforces **R**/**W**, merges reads.

See `ARCHITECTURE.md` for milestone mapping and trade-offs.

---

## Quick start (Docker — recommended for demos)

```bash
docker compose up --build
```

Wait until the cluster elects a leader (a few seconds), then:

```bash
curl -s -X POST http://localhost:7000/put -H "Content-Type: application/json" \
  -d '{"key":"user:1","value":"alice","W":2}'
curl -s "http://localhost:7000/get/user:1?R=2"
```

Ports: coordinator **7000**, nodes **5001–5003**. Nodes bind `0.0.0.0` inside containers; peer addresses use Docker DNS (`n1`, `n2`, `n3`).

---

## Local run (no Docker)

**Three terminals — storage nodes**

```powershell
python raft_kv.py --node-id n1 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
python raft_kv.py --node-id n2 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
python raft_kv.py --node-id n3 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
```

**Coordinator**

```powershell
python coordinator.py --bind 127.0.0.1:7000 --nodes "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --replication-factor 3 --R 2 --W 2
```

---

## API summary

### Coordinator

| Method | Path | Notes |
|--------|------|--------|
| GET | `/health` | Liveness |
| GET | `/cluster/state` | Ring, **N**, default **R**/**W**, counter snapshot |
| GET | `/metrics` | JSON counters |
| GET | `/metrics/prometheus` | Prometheus scrape |
| POST | `/put` | Body: `key`, `value`, optional `W`, `client_ts` |
| GET | `/get/<key>?R=2&explain=1` | Parallel reads; merge by **HLC** if all replicas expose it, else **LWW** on `client_ts`; `explain` adds trace |
| DELETE | `/delete/<key>?W=2&client_ts=...` | Quorum deletes |

### Storage node

| Method | Path | Notes |
|--------|------|--------|
| GET | `/ready` | **503** until peer knows a leader (or is leader) |
| GET | `/metrics/prometheus` | Per-node replication metrics |
| GET | `/kv/<key>` | Value + `client_ts`, optional `hlc_pt`/`hlc_l` when `DKVS_HLC=1`, or tombstone JSON |

---

## Benchmark (rough throughput / latency)

With Compose running:

```powershell
python benchmarks/bench.py --url http://127.0.0.1:7000 --requests 300 --concurrency 15 --mode mixed
```

Interpret numbers as **relative** (stdlib HTTP, single machine)—for interviews, show you know how to measure before optimizing.

---

## Tests & CI

```powershell
python -m unittest discover -v
```

**Chaos-lite integration** (subprocess cluster, kill leader, assert writes still work):

```powershell
$env:DKVS_INTEGRATION = "1"   # Unix: export DKVS_INTEGRATION=1
python -m unittest test_integration_failover -v
```

GitHub Actions sets `DKVS_INTEGRATION=1` so this runs in CI (`/.github/workflows/ci.yml`).

### Coordinator: dynamic membership (routing table)

Replace the hash ring’s physical node map **without restarting** the coordinator (routing only; storage nodes are unchanged):

- `GET /admin/membership` — current `nodes`, replication settings
- `POST /admin/membership` — body `{"nodes": "n1=host:port,n2=..."}` or `{"nodes": {"n1": "host:port"}}`

When `DKVS_API_KEY` is set, protect admin with the same key as other coordinator routes.

---

## Production-hardening features (implemented)

| Feature | How |
|--------|-----|
| **Crash-safe persist** | State written to `*.json.tmp` then `os.replace` (atomic on POSIX); optional `DKVS_PERSIST_FSYNC=1` |
| **WAL** | `*.raft.wal` append-only log entries; truncated after successful full persist; optional `DKVS_WAL_FSYNC=1` |
| **Structured logs** | `DKVS_LOG_JSON=1` → one JSON object per line on stderr |
| **TLS** | `DKVS_TLS_CERT` + `DKVS_TLS_KEY` (PEM) for HTTPS on nodes and coordinator |
| **API auth** | `DKVS_API_KEY` → require `X-Api-Key` or `Authorization: Bearer` (except `/health`; `/metrics*` public unless `DKVS_PROTECT_METRICS=1`) |
| **Request tracing** | Coordinator echoes/propagates `X-Request-ID` |
| **Fault injection** | `DKVS_FAULT_RPC_DROP_PROB=0.1` drops outbound Raft RPCs (chaos testing) |

## Honest scope (credibility)

This is a **deep vertical slice** of distributed KV ideas—not a drop-in replacement for DynamoDB or etcd. **Membership updates** rebuild the ring only; they do **not** move existing data. For a dry-run of which keys would change owners after a ring change, see `python scripts/rebalance_plan.py --help`.

**Coordinators:** the process is stateless—run **multiple instances** behind a load balancer with the same `--nodes` config; clients retry another VIP on failure. (Client-side hashing to a known node is an optional fallback if the LB is unreachable.)

Strong next steps: **embedded LSM (RocksDB)**, **Raft snapshot shipping**, **background rebalancing / anti-entropy**, **full Jepsen suite**.

---

## License

MIT — see `LICENSE`.
