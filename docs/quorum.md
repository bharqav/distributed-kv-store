# Quorum Mechanics

DKVS exposes Dynamo-style tunable consistency through the `N`, `R`, and `W` parameters.
This document explains what these parameters mean, the overlap theorem that makes them
useful, and how the merge engine resolves conflicting replica responses.

---

## N, R, W Parameters

| Parameter | Meaning | Default |
|-----------|---------|---------|
| `N` | Number of replica nodes responsible for a key (replication factor) | 3 |
| `R` | Minimum replicas that must respond to a read | 2 |
| `W` | Minimum replicas that must acknowledge a write | 2 |

These are passed to the coordinator at startup:
```bash
dkvs-coordinator --replication-factor 3 --R 2 --W 2
```

They can also be overridden per-request:
```bash
curl "http://localhost:7000/get/mykey?R=3"          # strong read
curl -X POST http://localhost:7000/put -d '{"W":1}' # fast write
```

---

## The Overlap Theorem

The key insight from the Dynamo paper:

> **If `R + W > N`, then the read set and write set must overlap.**

With `N=3, R=2, W=2`: `R + W = 4 > N = 3`, so any read quorum of 2 nodes must
include at least one node that participated in the last write quorum of 2 nodes.

```
Nodes:   n1    n2    n3
Write:   [✓]  [✓]  [ ]    (W=2: n1 and n2 acknowledged)
Read:    [ ]  [✓]  [✓]    (R=2: n2 and n3 respond)
Overlap: [n2]             ← n2 guaranteed to have the latest write
```

This guarantees that at least one responding reader has the latest write — but the
merge engine must still select the winner from the responses.

### Weak quorum (R + W ≤ N)

With `R=1, W=1` (maximum throughput, minimum consistency):

```
Write:   [✓]  [ ]  [ ]    (only n1)
Read:    [ ]  [ ]  [✓]    (only n3 — missed the write)
```

n3 returns a stale value or `not_found`. Suitable for applications that can tolerate
eventual consistency (e.g. session data, cache-like workloads).

---

## Read Fan-Out

When the coordinator receives a GET request:

```python
owners = ring.owners_for(key, replication_factor=N)  # e.g. [n1, n2, n3]
r = min(R, len(owners))
targets = owners[:r]  # select the R closest owners

# Fan out in parallel
with ThreadPoolExecutor(max_workers=r) as pool:
    futures = [pool.submit(fetch, node, addr) for node, addr in targets]
    results = [fut.result() for fut in as_completed(futures)]

kind, merged = merge_read_results(results)
```

The coordinator only contacts the first `R` nodes in ring order (not all N). This
means weak-quorum reads (`R=1`) are as fast as a single-replica lookup.

---

## Merge Resolution

`merge_read_results` implements a two-phase decision:

```mermaid
flowchart TD
    A[Collect responses\nfrom R replicas] --> B{Any 200 OK\nresponses?}
    B -->|none| C[return not_found]
    B -->|yes| D{All responding\nnodes have HLC?}
    D -->|yes| E[merge_policy = hlc\nuse hlc_compare to pick winner]
    D -->|no| F[merge_policy = lww_client_ts\nuse max client_ts to pick winner]
    E --> G{winner kind?}
    F --> G
    G -->|tombstone| H[return not_found\nreason=tombstone]
    G -->|value| I[return ok\nvalue=winner.value]
```

### HLC merge

When all responding replicas return `hlc_pt` and `hlc_l` fields (enabled via
`DKVS_HLC=1` on storage nodes), the merge uses:

```python
def hlc_compare(a: tuple[int, int], b: tuple[int, int]) -> int:
    if a[0] != b[0]:
        return (a[0] > b[0]) - (a[0] < b[0])  # compare physical time
    return (a[1] > b[1]) - (a[1] < b[1])       # tie-break on logical counter
```

HLC comparison preserves causal ordering even under clock skew: if event A
happened before B, then `HLC(A) < HLC(B)` regardless of wall-clock differences
between nodes.

### LWW merge

When any responding replica lacks HLC fields, `merge_policy` falls back to
`lww_client_ts`: the response with the largest `client_ts` wins. The `client_ts`
is set by the coordinator at write time:

```python
client_ts = int(time.time() * 1000)  # millisecond epoch
```

This is vulnerable to clock skew — if the coordinator's clock is behind, an
earlier write may have a larger `client_ts` than a later write. Use `DKVS_HLC=1`
to eliminate this risk.

---

## Explainable Reads

Pass `?explain=1` to get a detailed merge trace:

```bash
curl "http://localhost:7000/get/mykey?R=3&explain=1"
```

```json
{
  "value": "alice",
  "merge_policy": "hlc",
  "winner_node": "n2",
  "explain": {
    "trace": [
      {"node": "n1", "included": true, "kind": "value", "client_ts": 100, "hlc": {"pt": 1000, "l": 0}, "winner": false},
      {"node": "n2", "included": true, "kind": "value", "client_ts": 50, "hlc": {"pt": 2000, "l": 0}, "winner": true},
      {"node": "n3", "included": false, "reason": "non_200_or_empty_body"}
    ],
    "policy_note": "HLC used because every replica returned hlc_pt/hlc_l"
  }
}
```

This is valuable for debugging stale reads, diagnosing clock skew, and understanding
why a specific replica's value was selected.

---

## Quorum Configuration Guide

| Use case | N | R | W | Notes |
|----------|---|---|---|-------|
| Strong consistency | 3 | 2 | 2 | Default. Overlap guaranteed (R+W=4>3). |
| Durable writes only | 3 | 1 | 2 | Fast reads, durable writes |
| Fast reads only | 3 | 1 | 3 | All replicas must acknowledge writes |
| High throughput | 3 | 1 | 1 | Eventual consistency only |
| Single-replica dev | 1 | 1 | 1 | No replication — development only |
