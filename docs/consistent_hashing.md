# Consistent Hashing

This document explains why DKVS uses consistent hashing, how the ring is constructed,
and what happens to key placement when cluster membership changes.

---

## The Problem: Naive Sharding

The simplest approach to distributing keys across `N` nodes is modular hashing:

```
node = nodes[hash(key) % N]
```

This works perfectly as long as `N` never changes. But when a node is added or removed:

- **N → N+1**: most keys map to a new node (roughly `N/(N+1)` of all keys)
- **N → N-1**: similar migration magnitude

For a cluster with millions of keys, adding a single node triggers massive data movement —
every key that maps to a new node must be migrated. This causes thundering-herd rebalancing
that can saturate network and disk.

---

## The Solution: Consistent Hashing

Consistent hashing maps both nodes and keys onto a continuous ring `[0, 2^64 - 1]`.

```
Ring: 0 ─────────────────────────────────── 2^64

Tokens:    [n1#3]  [n2#1]  [n1#1]  [n3#2]  [n2#2]  [n3#1]  [n1#2]
           ↑       ↑       ↑       ↑       ↑       ↑       ↑
```

To find the node responsible for a key:
1. Compute `h = SHA-256(key)` truncated to 64 bits
2. Walk clockwise on the ring until the first token `>= h`
3. The owner of that token is the responsible node

**Property**: when a node joins or leaves, only `1/N` of keys need to move on average.

```mermaid
graph LR
    subgraph ring [" "]
        direction TB
        k1[key: foo\nh=0x2A...] --> n1[n1 token\n0x2B...]
        k2[key: bar\nh=0x8F...] --> n2[n2 token\n0x91...]
        k3[key: baz\nh=0xFF...] --> n1wrap[n1 token\n0x05...\n(wrap-around)]
    end
```

---

## Virtual Nodes

With one token per physical node, the ring has non-uniform spacing — some nodes own
large token arcs, others own small ones, leading to uneven load distribution.

Virtual nodes (`vnodes`) solve this: each physical node is assigned `vnodes` tokens
derived by hashing `"nodeid#i"` for `i in 0..vnodes-1`. With `vnodes=64` (the default),
each physical node has 64 interleaved positions on the ring.

```
Physical nodes: n1, n2, n3
Virtual tokens per node: 64
Total tokens on ring: 192
```

The 192 tokens are sorted and evenly interleaved, so each physical node owns
approximately 1/3 of the token arc. For `vnodes=64`, the standard deviation of
load per node is roughly `σ ≈ 1/√64 = 12.5%` — much better than `σ ≈ 57.7%`
for a single token per node.

---

## Replication Factor

To support replication, `owners_for(key, replication_factor=R)` walks clockwise
from the key's primary token, collecting distinct physical nodes until `R` unique
nodes are found.

```python
# routing/ring.py
def owners_for(self, key: str, replication_factor: int) -> list[str]:
    h = _hash_u64(key)
    idx = bisect_left(self.tokens, h)
    selected, seen, cursor = [], set(), idx % len(self.tokens)
    while len(selected) < replication_factor:
        node = self.owners[cursor]
        if node not in seen:
            selected.append(node)
            seen.add(node)
        cursor = (cursor + 1) % len(self.owners)
    return selected
```

For `replication_factor=3`, the three clockwise-closest distinct nodes store each key.
This means a key's replicas are spread evenly around the ring rather than clustered.

---

## Membership Changes

When the coordinator receives `POST /admin/membership`, it:

1. Replaces the node map
2. Calls `ConsistentHashRing(sorted(nodes))` to rebuild the ring from scratch
3. Clamps `replication_factor` to `len(nodes)` if necessary

**There is no automatic data migration.** Key routing immediately reflects the new
ring, but existing data on nodes does not move. Use `scripts/rebalance_plan.py` to
compute which keys need to move and plan a migration.

### Why no automatic rebalancing?

Automatic rebalancing requires:
1. Detecting which keys are now "wrongly placed" under the new ring
2. Reading those keys from old nodes and writing them to new nodes
3. Coordinating the migration with ongoing reads/writes

This is a significant engineering effort (it's what Cassandra's `nodetool rebuild`
does). For v0.1, manual or script-driven rebalancing is the intended approach.

---

## Alternatives Considered

| Alternative | Tradeoff |
|------------|----------|
| Modular hashing | Simple, but O(N) key migration on topology changes |
| Range-based sharding (etcd-style) | Better locality, but requires a shard map service |
| Rendezvous hashing | Similar properties to consistent hashing, fewer tokens |
| Jump consistent hashing | Fast lookup, but harder to handle heterogeneous node weights |

Consistent hashing with virtual nodes is the standard choice for AP/Dynamo-style
systems (Cassandra, Riak, Voldemort) because it combines simplicity with uniform
load distribution.

---

## References

- Karger et al., "Consistent Hashing and Random Trees", STOC 1997
- DeCandia et al., "Dynamo: Amazon's Highly Available Key-Value Store", SOSP 2007
