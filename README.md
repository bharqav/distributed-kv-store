# DKVS: Distributed Key-Value Store

Welcome to DKVS, a portfolio grade implementation of a sharded, replicated Key-Value store. This project features Raft style consensus per replica group, consistent hashing with virtual nodes, tunable read and write quorums, last write wins timestamps with delete tombstones, Prometheus metrics, Docker Compose integration, and CI.

This repository is designed to read like a serious systems project and not just a toy CRUD app.

## Why this stands out (The 10 out of 10 portfolio checklist)

| Capability | What you can say in an interview |
|------------|----------------------------------|
| Replication and failover | Leader election, log replication, majority commit (Raft style) |
| Horizontal sharding | Hash ring and vnodes; coordinator routes keys to replica sets |
| Tunable consistency | N, R, W; overlap R + W > N for stronger read/write coverage |
| Conflict handling | Last Write Wins via `client_ts`; optional HLC (`DKVS_HLC=1`) for better ordering under clock skew; tombstones for deletes |
| Debuggable reads | Coordinator `GET /get/<key>?explain=1` returns merge trace |
| Ops and observability | JSON + Prometheus text (`/metrics/prometheus`), readiness (`/ready`) |
| Reproducible demo | Docker Compose brings up 3 nodes + coordinator |
| Quality bar | Unit tests, `pyproject.toml`, GitHub Actions CI |

## Architecture

At a high level, the system routes client requests through a stateless coordinator that maps keys to a replica group using a consistent hash ring.

```mermaid
flowchart LR
  subgraph clients [Clients and CLI]
    C[HTTP]
  end
  subgraph coord [Coordinator]
    R[Consistent hash ring]
    Q[Read and Write quorum fan out]
  end
  subgraph cluster [Replica group Raft style]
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

* **Storage nodes** (`raft_kv.py`): replicated log, state machine, persistence.
* **Coordinator** (`coordinator.py`): maps keys to owners, enforces read and write quorums, merges reads.

## Quick start (Docker recommended for demos)

```bash
docker compose up --build
```

Wait until the cluster elects a leader (a few seconds), then:

```bash
curl -s -X POST http://localhost:7000/put -H "Content-Type: application/json" \
  -d '{"key":"user:1","value":"alice","W":2}'
curl -s "http://localhost:7000/get/user:1?R=2"
```

Ports: coordinator is on **7000**, nodes on **5001 to 5003**.

## Local run (no Docker)

**Three terminals for storage nodes**

```powershell
python raft_kv.py --node-id n1 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
python raft_kv.py --node-id n2 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
python raft_kv.py --node-id n3 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data
```

**Coordinator**

```powershell
python coordinator.py --bind 127.0.0.1:7000 --nodes "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --replication-factor 3 --R 2 --W 2
```

## API summary

### Coordinator

| Method | Path | Notes |
|--------|------|--------|
| GET | `/health` | Liveness |
| GET | `/cluster/state` | Ring, N, default R/W, counter snapshot |
| GET | `/metrics` | JSON counters |
| GET | `/metrics/prometheus` | Prometheus scrape |
| POST | `/put` | Body: `key`, `value`, optional `W`, `client_ts` |
| GET | `/get/<key>?R=2&explain=1` | Parallel reads; merge by HLC if exposed, else LWW |
| DELETE | `/delete/<key>?W=2&client_ts=...` | Quorum deletes |

### Storage node

| Method | Path | Notes |
|--------|------|--------|
| GET | `/ready` | 503 until peer knows a leader |
| GET | `/metrics/prometheus` | Per node replication metrics |
| GET | `/kv/<key>` | Value + `client_ts`, optional `hlc_pt`/`hlc_l` when `DKVS_HLC=1`, or tombstone JSON |

## Benchmark

With Compose running:

```powershell
python benchmarks/bench.py --url http://127.0.0.1:7000 --requests 300 --concurrency 15 --mode mixed
```

## Tests and CI

```powershell
python -m unittest discover -v
```

**Chaos lite integration** (subprocess cluster, kill leader, assert writes still work):

```powershell
$env:DKVS_INTEGRATION = "1"
python -m unittest test_integration_failover -v
```

GitHub Actions sets `DKVS_INTEGRATION=1` so this runs in CI (`/.github/workflows/ci.yml`).

## Production hardening features

| Feature | How |
|--------|-----|
| **Crash safe persist** | State written to `*.json.tmp` then `os.replace` |
| **WAL** | `*.raft.wal` append only log entries |
| **Structured logs** | `DKVS_LOG_JSON=1` |
| **TLS** | `DKVS_TLS_CERT` + `DKVS_TLS_KEY` (PEM) |
| **API auth** | `DKVS_API_KEY` |
| **Request tracing** | Coordinator echoes/propagates `X-Request-ID` |
| **Fault injection** | `DKVS_FAULT_RPC_DROP_PROB=0.1` drops outbound Raft RPCs |

## License

MIT (see `LICENSE`).
