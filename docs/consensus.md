# Consensus (Raft)

DKVS uses the Raft consensus algorithm to ensure that a set of replica nodes agree on a
totally ordered sequence of write operations. This document explains what Raft guarantees,
how the implementation maps to the paper, and what tradeoffs were made.

**Reference**: Ongaro & Ousterhout, _"In Search of an Understandable Consensus Algorithm"_,
USENIX ATC 2014. https://raft.github.io/raft.pdf

---

## What Raft Guarantees

Raft provides **strong consistency** within a single replica group:

1. **Election Safety** — at most one leader is elected per term
2. **Leader Append-Only** — a leader never modifies or deletes existing log entries
3. **Log Matching** — if two logs agree on an entry at index `i`, they agree on all entries before `i`
4. **Leader Completeness** — once an entry is committed, all future leaders contain that entry
5. **State Machine Safety** — all nodes apply the same entries in the same order

These five invariants together guarantee that the key-value state machine is identical
across all replicas once entries are committed.

---

## Roles

```mermaid
stateDiagram-v2
    [*] --> Follower : startup

    Follower --> Candidate : election timeout\n(no heartbeat received)
    Candidate --> Leader : majority vote\nreceived
    Candidate --> Follower : higher term\ndiscovered
    Leader --> Follower : higher term\ndiscovered in RPC
    Candidate --> Candidate : split vote\n(restart election)
```

Every node starts as a **follower**. If a follower does not receive a heartbeat from a
leader within its `election_timeout` (randomised in [1.5, 3.0] s), it transitions to
**candidate** and broadcasts `RequestVote` RPCs.

A candidate becomes **leader** if it receives votes from a strict majority of nodes
(including itself). The leader sends periodic `AppendEntries` RPCs (heartbeats) to
prevent followers from timing out.

---

## Leader Election

```mermaid
sequenceDiagram
    participant F1 as Follower n1\n(times out first)
    participant F2 as Follower n2
    participant F3 as Follower n3

    Note over F1: election_timeout expires
    F1->>F1: state=candidate, term++, vote for self
    par
        F1->>F2: RequestVote{term=2, last_log_index=-1}
        F1->>F3: RequestVote{term=2, last_log_index=-1}
    end
    F2-->>F1: vote_granted=true
    F1->>F1: votes=2 ≥ majority(2) → become leader
    par
        F1->>F2: AppendEntries{term=2, entries=[]}
        F1->>F3: AppendEntries{term=2, entries=[]}
    end
```

### Why randomised timeouts?

If all nodes used the same timeout, they would all start elections simultaneously,
producing split votes (each node votes for itself) and requiring multiple rounds to
elect a leader. Randomisation in `[MIN, MAX]` means one node nearly always times
out first, wins the election, and sends heartbeats that suppress the others.

### Term monotonicity

Every node maintains `current_term`, a monotonically increasing integer. Whenever a
node observes a term higher than its own, it immediately reverts to follower state.
This is the mechanism by which stale leaders are deposed (e.g. a leader that was
network-partitioned and rejoins the cluster).

---

## Log Replication

Once elected, the leader accepts write requests from clients, appends them to its local
log, and replicates them to followers via `AppendEntries` RPCs.

```mermaid
sequenceDiagram
    participant Client
    participant Leader as n1 (Leader)
    participant F1 as n2 (Follower)
    participant F2 as n3 (Follower)

    Client->>Leader: PUT key=x value=42
    Leader->>Leader: append LogEntry{term=2, op=put, key=x, value=42}
    Leader->>Leader: persist to WAL

    par replicate
        Leader->>F1: AppendEntries{prev=(-1,0), entries=[...], commit=-1}
        Leader->>F2: AppendEntries{prev=(-1,0), entries=[...], commit=-1}
    end

    F1->>F1: append entry, persist WAL
    F1-->>Leader: success=true, match_index=0

    Leader->>Leader: match_index[n2]=0 → majority achieved\ncommit_index=0\napply_commits()
    Leader-->>Client: ok=true
```

### Consistency check (prev_log_index, prev_log_term)

Each `AppendEntries` RPC includes the index and term of the log entry immediately
preceding the new entries. A follower only accepts the new entries if its log contains
an entry at that index with that term. This is the **Log Matching** invariant.

If a follower's log diverges (e.g. it was leader in a previous term and appended
uncommitted entries), the leader decrements `next_index` for that follower and retries
with an earlier prefix, effectively truncating the follower's divergent suffix.

---

## Commit and Apply

An entry is **committed** when the leader has received `AppendEntries` acknowledgements
from a majority of nodes (including itself), advancing `commit_index` to that entry's
index. The leader then broadcasts the updated `commit_index` in subsequent heartbeats,
allowing followers to advance their own `commit_index`.

Once an entry is committed, `apply_commits` walks from `last_applied + 1` to
`commit_index`, executing each entry against the KV state machine:

- `put` → `kv[key] = {"v": value, "ts": client_ts}`
- `delete` → `kv[key] = {"v": None, "ts": client_ts}` (tombstone)

**Why not apply on append?** Applying entries before they are committed would violate
State Machine Safety — the entry might be rolled back if the leader fails before
a majority acknowledgement.

---

## Persistence

Raft requires three pieces of state to be durable before responding to any RPC:

| State | Where stored |
|-------|-------------|
| `current_term` | JSON snapshot (`*.json`) |
| `voted_for` | JSON snapshot (`*.json`) |
| `log` (new entries) | WAL (`*.raft.wal`) appended first; snapshot on checkpoint |

The WAL provides O(1) durability for individual log appends. The JSON snapshot
provides a compact checkpoint. On restart, the node loads the snapshot and replays
any WAL entries appended since the last checkpoint.

See [wal.md](wal.md) for the full persistence design.

---

## Timing Parameters

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Heartbeat interval | 500 ms | Below minimum election timeout to prevent false timeouts |
| Election timeout | 1.5–3.0 s (random) | Randomised to break split-vote ties |
| RPC timeout | 2.0 s | Must be less than election timeout to avoid timeout chains |
| Election poll | 150 ms | Check timeout frequently without burning CPU |

The timing constraint from the Raft paper is: `broadcastTime ≪ electionTimeout ≪ MTBF`.
On a LAN, broadcast RTT is ~1 ms; we use 500 ms heartbeats for reliability under Docker networking.

---

## What Raft Does NOT Guarantee

- **Linearisable reads** from followers — a follower may serve stale data between
  heartbeats. Only reads from the current leader are guaranteed up-to-date. The
  current implementation does not enforce leader-only reads at the API level.

- **Availability during leader election** — writes are rejected with `NotLeaderError`
  for up to `election_timeout` seconds during a leader transition. The coordinator
  SDK should implement retry with backoff.

- **Partition tolerance beyond minority failures** — if a majority of nodes fail,
  the cluster becomes unavailable until nodes recover. This is the fundamental
  CP tradeoff (CAP theorem).
