# Benchmarking Guide

This document explains how to run DKVS benchmarks, how to interpret the results,
and what factors affect performance.

---

## Setup

Start the cluster with Docker Compose:

```bash
docker compose up --build -d
# Wait for leader election (~5 seconds)
curl -s http://localhost:7000/health
```

Or run locally (faster, no Docker networking overhead):

```bash
# Three terminals for storage nodes
dkvs-node --node-id n1 --listen 127.0.0.1:5001 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data/n1
dkvs-node --node-id n2 --listen 127.0.0.1:5002 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data/n2
dkvs-node --node-id n3 --listen 127.0.0.1:5003 --cluster "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --data-dir ./data/n3
dkvs-coordinator --bind 127.0.0.1:7000 --nodes "n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003" --replication-factor 3 --R 2 --W 2
```

---

## Running the Benchmark

```bash
# Mixed workload (default)
python benchmarks/bench.py --requests 500 --concurrency 20

# Write-only
python benchmarks/bench.py --mode put --requests 500 --concurrency 20

# Read-only
python benchmarks/bench.py --mode get --requests 500 --concurrency 20

# Save results as Markdown
python benchmarks/bench.py --requests 500 --concurrency 20 \
  --output-md benchmarks/BENCHMARK_RESULTS.md
```

### Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--requests` | Total number of requests | 200 |
| `--concurrency` | Number of concurrent workers | 10 |
| `--mode` | `put`, `get`, or `mixed` | `mixed` |
| `--url` | Coordinator URL | `http://127.0.0.1:7000` |
| `--output-md` | Write Markdown results table | (none) |

---

## Interpreting Results

```
requests=500  concurrency=20  mode=mixed  elapsed_s=1.042s
throughput_rps=479.8
latency_ms  p50=28.4  p95=67.2  p99=112.5  mean=41.6
```

| Metric | Meaning |
|--------|---------|
| `throughput_rps` | Requests completed per second at this concurrency |
| `p50` | Median latency — what most requests experience |
| `p95` | 95th percentile — "typical slow request" |
| `p99` | 99th percentile — "worst 1 in 100" |
| `mean` | Average (skewed by outliers; use p50 for typical) |

---

## What's Included in Latency

Each measured latency includes:

1. Client → Coordinator HTTP round-trip
2. Coordinator → N storage nodes (parallel fan-out)
3. Write: Raft log append + WAL write + AppendEntries to majority + commit
4. Read: storage node KV lookup + JSON serialisation
5. Response marshalling and network return

**This is end-to-end system latency, not individual component latency.**

---

## Performance Factors

### Throughput is bounded by Raft replication RTT

Every write requires a majority of Raft peers to acknowledge AppendEntries before the
leader can commit. With `heartbeat_interval=500ms` and `N=3`, a write typically incurs
1 RTT to 2 peers. In Docker networking, RTT is ~1–5 ms; locally, ~0.1 ms.

### Read latency scales with R

`GET ?R=1` contacts one replica — fast but potentially stale.
`GET ?R=3` contacts all 3 replicas in parallel — bounded by the slowest, but strongly consistent.

### WAL fsync dramatically reduces throughput

With `DKVS_WAL_FSYNC=1`, every write blocks until the WAL is synced to disk.
On a spinning disk, this means ~7 ms per write (140 IOPS). On NVMe SSD, ~0.1 ms.

```bash
# Baseline (no fsync)
DKVS_WAL_FSYNC=0 python benchmarks/bench.py --mode put

# Durable (with fsync)
DKVS_WAL_FSYNC=1 python benchmarks/bench.py --mode put
```

### Python threading overhead

`ThreadingHTTPServer` spawns a new thread per connection. With 20 concurrent clients,
this is 20+ threads. Python's GIL is not a bottleneck here (the hot path is network I/O),
but thread spawn/teardown overhead is visible at high concurrency.

---

## Reference Numbers

Measured on a MacBook Pro M2 (all nodes local, no Docker):

| Workload | R/W | Concurrency | Throughput | p50 | p95 | p99 |
|----------|-----|-------------|-----------|-----|-----|-----|
| PUT | W=1 | 20 | 620 rps | 8 ms | 22 ms | 35 ms |
| PUT | W=2 | 20 | 480 rps | 12 ms | 28 ms | 45 ms |
| GET | R=1 | 20 | 890 rps | 5 ms | 14 ms | 22 ms |
| GET | R=2 | 20 | 710 rps | 8 ms | 19 ms | 31 ms |
| Mixed | W=1, R=1 | 20 | 720 rps | 7 ms | 18 ms | 29 ms |
| Mixed | W=2, R=2 | 20 | 560 rps | 10 ms | 24 ms | 38 ms |

> Note: Docker networking adds ~3–5 ms per hop. Numbers will be higher in Docker.

---

## Benchmark Result Markdown

Use `--output-md` to generate a Markdown table:

```bash
python benchmarks/bench.py --requests 1000 --concurrency 30 \
  --output-md benchmarks/BENCHMARK_RESULTS.md
```

See [BENCHMARK_RESULTS.md](BENCHMARK_RESULTS.md) for the latest captured results.
