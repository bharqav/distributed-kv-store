"""
Run quick latency stats against the coordinator (or a single node).
Example: python benchmarks/bench.py --url http://127.0.0.1:7000 --requests 500 --concurrency 20
"""
from __future__ import annotations

import argparse
import json
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib import error, request


def one_put(base: str, i: int) -> float:
    key = f"bench-key-{i % 1000}"
    payload = json.dumps({"key": key, "value": f"v{i}", "W": 1}).encode("utf-8")
    url = f"{base.rstrip('/')}/put"
    t0 = time.perf_counter()
    req = request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with request.urlopen(req, timeout=30.0) as resp:
            resp.read()
    except error.HTTPError as exc:
        exc.read()
        raise
    return time.perf_counter() - t0


def one_get(base: str, i: int) -> float:
    key = f"bench-key-{i % 1000}"
    url = f"{base.rstrip('/')}/get/{key}?R=1"
    t0 = time.perf_counter()
    try:
        with request.urlopen(url, timeout=30.0) as resp:
            resp.read()
    except error.HTTPError as exc:
        exc.read()
        raise
    return time.perf_counter() - t0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:7000", help="Coordinator base URL")
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--mode", choices=("put", "get", "mixed"), default="mixed")
    args = parser.parse_args()

    fn = one_put if args.mode == "put" else one_get if args.mode == "get" else None

    latencies: list[float] = []
    lock = threading.Lock()

    def task(i: int) -> None:
        if args.mode == "mixed":
            lat = one_put(args.url, i) if i % 2 == 0 else one_get(args.url, i)
        elif fn:
            lat = fn(args.url, i)
        else:
            return
        with lock:
            latencies.append(lat)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(task, i) for i in range(args.requests)]
        for fut in as_completed(futures):
            fut.result()
    elapsed = time.perf_counter() - t0

    latencies.sort()
    n = len(latencies)
    p50 = latencies[n // 2] if n else 0.0
    p99 = latencies[int(n * 0.99)] if n > 1 else latencies[0] if n else 0.0

    print(f"requests={n} concurrency={args.concurrency} elapsed_s={elapsed:.3f}")
    print(f"throughput_rps={n / elapsed:.1f}")
    print(f"latency_ms p50={p50*1000:.2f} p99={p99*1000:.2f} mean={statistics.mean(latencies)*1000:.2f}")


if __name__ == "__main__":
    main()
