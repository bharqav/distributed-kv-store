# Replication

This document traces the exact path a write operation takes from client request
to committed, durable state across the replica group.

---

## Write Path (end-to-end)

```mermaid
flowchart TD
    A[Client: PUT key=x value=42] --> B[Coordinator]
    B --> B1[hash ring: owner = n1, n2, n3]
    B --> C{Fan-out to W replicas}
    C -->|POST /kv/x| D1[n1 RaftNode]
    C -->|POST /kv/x| D2[n2 RaftNode]
    C -->|POST /kv/x| D3[n3 RaftNode]

    D1 -->|leader| E[Append LogEntry to log + WAL]
    D2 -->|not leader| F2[return 409 not_leader]
    D3 -->|not leader| F3[return 409 not_leader]

    E --> G[Replicate to peers via AppendEntries]
    G -->|success| H1[n2 appends + WAL]
    G -->|success| H2[n3 appends + WAL]
    H1 -->|ack| I[Leader: match_index updated]
    H2 -->|ack| I
    I --> J{majority ack?}
    J -->|yes| K[commit_index++ → apply_commits\npersist snapshot]
    J -->|no| L[return replication_failed]
    K --> M[return 200 OK]
    M --> N[Coordinator: writes_ack ≥ W?]
    N -->|yes| O[Client: ok=true]
    N -->|no| P[Client: 502 write_quorum_not_met]
```

### Key observations

1. **Coordinator fan-out is parallel** — all W replica requests happen concurrently
   via `ThreadPoolExecutor`. The coordinator does not know which node is the leader.

2. **Only the leader can commit** — follower nodes return `409 Not Leader` for write
   requests. The coordinator sends to all `N` owners hoping at least one is the leader.
   This is why `W ≤ N`; in practice only the leader acknowledges successfully.

3. **Raft replication happens synchronously on the critical path** — `put()` and
   `delete()` block until a majority of Raft peers acknowledge the log entry. This
   gives strong durability guarantees but means write latency includes at least
   one RTT to a majority of peers.

---

## Follower Replication

After the leader appends an entry to its log:

```
Leader log:  [..., {term=2, op=put, key=x, value=42, client_ts=1234}]
                                                       ↑ index=5
```

The leader sends:
```json
AppendEntries {
  "term": 2,
  "leader_id": "n1",
  "prev_log_index": 4,
  "prev_log_term": 2,
  "entries": [{"term": 2, "op": "put", "key": "x", "value": "42", ...}],
  "leader_commit": 4
}
```

The follower:
1. Checks `prev_log_index=4, prev_log_term=2` matches its local log
2. Appends the new entry at index 5
3. Updates `last_heartbeat` (suppresses its election timer)
4. Returns `{"success": true}`

### Log Conflict Resolution

If the follower's log has a conflicting entry at `insert_pos + i` (different term from
the leader's entry at the same position), the follower **truncates** its log at that
position and overwrites it with the leader's version.

```python
# From storage/raft.py, handle_append_entries:
if self.engine.log[insert_pos + i].term != entries[i].term:
    self.engine.log = self.engine.log[: insert_pos + i]
    break
```

This is safe because conflicting entries were never committed (committed entries have
a majority and are present in the leader's log).

---

## Commit Index Propagation

The leader advances its `commit_index` to the highest index for which a majority of
`match_index` values are `>= index`. This is **not** tracked explicitly in the code —
instead, the `put()` method directly counts how many peers acknowledge `>= index`:

```python
successes = 1  # self
for peer_id in self.peers:
    if self._replicate_to_peer(peer_id):
        if self.match_index.get(peer_id, -1) >= index:
            successes += 1

if successes >= majority:
    self.engine.commit_index = index
    self.engine.apply_commits()
```

The updated `commit_index` is piggy-backed on the next heartbeat's `leader_commit`
field, which is how followers learn they can apply entries to their state machines.

---

## Failure Modes

### Leader Fails Before Replication

Entry is in the leader's log but not replicated. After re-election, the new leader
starts with its own log. The uncommitted entry is eventually truncated when the
new leader sends AppendEntries with its own version.

**Client experience**: the PUT returns an error (no quorum / connection reset). The
client must retry. The retry reaches the new leader and succeeds.

### Follower Lags Behind

The follower's `next_index` on the leader is decremented each time replication fails.
On the next heartbeat, the leader retries with an earlier prefix until the follower
finds a common base entry.

**Client experience**: no impact. The write is acknowledged once a majority responds,
regardless of lagging followers.

### Network Partition (minority)

If a minority of nodes (`< N/2`) are partitioned away, the majority continues to elect
leaders and process writes normally. The minority nodes cannot elect a leader
(cannot reach majority quorum) and become read-only followers.

When the partition heals, the minority followers rejoin, discover the leader's higher
term, and truncate any conflicting entries before catching up.

**Client experience**: writes to the majority partition succeed normally. Writes routed
to minority nodes return `not_leader` errors.

### Network Partition (majority)

If a majority of nodes are partitioned away, the entire cluster becomes unavailable for
writes. This is the CP tradeoff — DKVS prioritises consistency over availability during
majority failures.

**Client experience**: all writes fail with replication errors until the partition heals.
