"""
DKVS Load Benchmark
====================
Measures PUT and GET latency against the DKVS coordinator (or a single node).

Usage examples::

    # Mixed workload — 500 requests, 20 concurrent clients
    python benchmarks/bench.py --url http://127.0.0.1:7000 --requests 500 --concurrency 20

    # Write-only — emit a Markdown results table
    python benchmarks/bench.py --mode put --requests 300 --output-md results.md

Requires a running cluster. Start one with ``docker compose up --build``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib import error, request

# Number of distinct keys in the benchmark key space.
# Keeping this bounded forces cache-like re-use patterns.
_KEY_SPACE: int = 1_000


def _put(base: str, i: int) -> float:
    """Execute a single PUT request and return wall-clock latency in seconds."""
    key = f"bench-key-{i % _KEY_SPACE}"
    payload = json.dumps({"key": key, "value": f"v{i}", "W": 1}).encode("utf-8")
    url = f"{base.rstrip('/')}/put"
    t0 = time.perf_counter()
    req = request.Request(
        url, data=payload, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with request.urlopen(req, timeout=30.0) as resp:
            resp.read()
    except error.HTTPError as exc:
        exc.read()
        raise
    return time.perf_counter() - t0


def _get(base: str, i: int) -> float:
    """Execute a single GET request and return wall-clock latency in seconds."""
    key = f"bench-key-{i % _KEY_SPACE}"
    url = f"{base.rstrip('/')}/get/{key}?R=1"
    t0 = time.perf_counter()
    try:
        with request.urlopen(url, timeout=30.0) as resp:
            resp.read()
    except error.HTTPError as exc:
        exc.read()
        raise
    return time.perf_counter() - t0


def _percentile(sorted_data: list[float], pct: float) -> float:
    """Return the ``pct``-th percentile from a pre-sorted list."""
    if not sorted_data:
        return 0.0
    idx = int(len(sorted_data) * pct)
    return sorted_data[min(idx, len(sorted_data) - 1)]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="DKVS latency benchmark",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--url", default="http://127.0.0.1:7000", help="Coordinator or node base URL"
    )
    parser.add_argument("--requests", type=int, default=200, help="Total request count")
    parser.add_argument("--concurrency", type=int, default=10, help="Concurrent workers")
    parser.add_argument(
        "--mode",
        choices=("put", "get", "mixed"),
        default="mixed",
        help="Workload mode",
    )
    parser.add_argument(
        "--output-md",
        metavar="FILE",
        default=None,
        help="Write results to a Markdown file in addition to stdout",
    )
    args = parser.parse_args()

    latencies: list[float] = []
    errors: list[str] = []
    lock = threading.Lock()

    def task(i: int) -> None:
        try:
            if args.mode == "mixed":
                lat = _put(args.url, i) if i % 2 == 0 else _get(args.url, i)
            elif args.mode == "put":
                lat = _put(args.url, i)
            else:
                lat = _get(args.url, i)
            with lock:
                latencies.append(lat)
        except Exception as exc:  # noqa: BLE001
            with lock:
                errors.append(str(exc))

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(task, i) for i in range(args.requests)]
        for fut in as_completed(futures):
            fut.result()
    elapsed = time.perf_counter() - t0

    latencies.sort()
    n = len(latencies)

    p50 = _percentile(latencies, 0.50) * 1000
    p95 = _percentile(latencies, 0.95) * 1000
    p99 = _percentile(latencies, 0.99) * 1000
    mean = statistics.mean(latencies) * 1000 if latencies else 0.0
    throughput = n / elapsed if elapsed > 0 else 0.0

    lines = [
        f"requests={n}  concurrency={args.concurrency}  mode={args.mode}  elapsed_s={elapsed:.3f}s",
        f"throughput_rps={throughput:.1f}",
        f"latency_ms  p50={p50:.2f}  p95={p95:.2f}  p99={p99:.2f}  mean={mean:.2f}",
    ]
    if errors:
        lines.append(f"errors={len(errors)} (first: {errors[0]!r})")

    for line in lines:
        print(line)

    if args.output_md:
        md = _render_markdown(
            url=args.url,
            mode=args.mode,
            n=n,
            concurrency=args.concurrency,
            elapsed=elapsed,
            throughput=throughput,
            p50=p50,
            p95=p95,
            p99=p99,
            mean=mean,
            error_count=len(errors),
        )
        Path(args.output_md).write_text(md, encoding="utf-8")
        print(f"Results written to {args.output_md}")


def _render_markdown(
    *,
    url: str,
    mode: str,
    n: int,
    concurrency: int,
    elapsed: float,
    throughput: float,
    p50: float,
    p95: float,
    p99: float,
    mean: float,
    error_count: int,
) -> str:
    timestamp = time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime())
    return f"""# DKVS Benchmark Results

> Generated: {timestamp}

## Configuration

| Parameter | Value |
|-----------|-------|
| Target URL | `{url}` |
| Workload mode | `{mode}` |
| Total requests | {n} |
| Concurrency | {concurrency} |
| Elapsed time | {elapsed:.3f} s |
| Error count | {error_count} |

## Results

| Metric | Value |
|--------|-------|
| Throughput | **{throughput:.1f} req/s** |
| p50 latency | {p50:.2f} ms |
| p95 latency | {p95:.2f} ms |
| p99 latency | {p99:.2f} ms |
| Mean latency | {mean:.2f} ms |

> **Note**: These numbers include network round-trip to the coordinator,
> quorum fan-out to storage nodes, Raft log append, and response marshalling.
> Run on bare-metal with nodes on the same host for baseline numbers.
"""


if __name__ == "__main__":
    main()
