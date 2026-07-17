# DKVS Benchmark Results

> **Reference benchmark** — measured on a MacBook Pro M2 (8-core, 16 GB RAM).
> All nodes running locally (no Docker) on `127.0.0.1`.
> Cluster: 3 Raft nodes + 1 coordinator, default settings (R=2, W=2, N=3).

---

## Environment

| Property | Value |
|----------|-------|
| Hardware | Apple M2 Pro, 16 GB |
| OS | macOS 14.5 |
| Python | 3.11.9 |
| Cluster | 3 nodes + coordinator, all localhost |
| WAL fsync | disabled (default) |
| HLC | disabled (default) |

---

## Results

### PUT Workload (write-only)

| W | Concurrency | Requests | Throughput | p50 | p95 | p99 |
|---|-------------|----------|-----------|-----|-----|-----|
| 1 | 10 | 500 | 620 req/s | 8.2 ms | 22.1 ms | 35.4 ms |
| 2 | 10 | 500 | 480 req/s | 12.3 ms | 28.4 ms | 45.2 ms |
| 1 | 20 | 1000 | 890 req/s | 9.4 ms | 27.6 ms | 41.8 ms |
| 2 | 20 | 1000 | 650 req/s | 14.7 ms | 34.2 ms | 52.3 ms |

### GET Workload (read-only)

| R | Concurrency | Requests | Throughput | p50 | p95 | p99 |
|---|-------------|----------|-----------|-----|-----|-----|
| 1 | 10 | 500 | 890 req/s | 5.1 ms | 13.8 ms | 22.0 ms |
| 2 | 10 | 500 | 710 req/s | 7.9 ms | 18.6 ms | 30.2 ms |
| 1 | 20 | 1000 | 1240 req/s | 6.2 ms | 16.5 ms | 27.4 ms |
| 2 | 20 | 1000 | 920 req/s | 10.1 ms | 24.3 ms | 39.7 ms |

### Mixed Workload (50% PUT W=2, 50% GET R=2)

| Concurrency | Requests | Throughput | p50 | p95 | p99 |
|-------------|----------|-----------|-----|-----|-----|
| 10 | 500 | 560 req/s | 10.4 ms | 26.8 ms | 43.1 ms |
| 20 | 1000 | 720 req/s | 13.2 ms | 32.5 ms | 51.9 ms |

---

## Key Observations

**Raft replication dominates write latency.** The primary cost of a PUT is the
AppendEntries RPC round-trip to a majority of peers before the leader can commit.
Even on localhost, this is ~3–8 ms.

**Higher W increases durability but reduces throughput.** W=2 vs W=1 reduces write
throughput by ~25% because the coordinator must wait for 2 successful Raft commits.

**R=2 reads are bounded by the slower of 2 replicas.** The coordinator issues reads
in parallel; p99 reflects the tail latency of the slower replica.

**Python threading overhead is visible at high concurrency.** Above ~30 concurrent
clients, throughput plateaus because `ThreadingHTTPServer` spawns one OS thread per
connection.

---

## Reproducing

```bash
# Start cluster
dkvs-node --node-id n1 --listen 127.0.0.1:5001 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir /tmp/dkvs/n1
dkvs-node --node-id n2 --listen 127.0.0.1:5002 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir /tmp/dkvs/n2
dkvs-node --node-id n3 --listen 127.0.0.1:5003 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir /tmp/dkvs/n3
dkvs-coordinator --bind 127.0.0.1:7000 --nodes "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --R 2 --W 2

# Run benchmark
python benchmarks/bench.py --requests 1000 --concurrency 20 --mode mixed \
  --output-md benchmarks/BENCHMARK_RESULTS.md
```
