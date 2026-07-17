# Storage Engine

The `StorageEngine` manages all durable state for a single DKVS replica: the Raft
persistent state, the replicated log, and the key-value state machine derived from
applying committed log entries.

---

## Responsibilities

| Responsibility | How |
|---------------|-----|
| Raft persistent state | `current_term`, `voted_for` stored in JSON snapshot |
| Replicated log | `list[LogEntry]` in memory, durably backed by WAL + snapshot |
| KV state machine | In-memory `dict` built by replaying committed log entries |
| Atomic persistence | Writes to `*.json.tmp`, then `os.replace` to `*.json` |
| Crash recovery | Loads snapshot, replays WAL, re-applies uncommitted commits |

---

## Key-Value Record Format

The in-memory `kv` dict stores:

```python
kv: dict[str, dict] = {
    "user:1": {
        "v": "alice",         # str | None (None = tombstone)
        "ts": 1720000000000,  # client_ts in milliseconds
        "hlc_pt": 1720000000100,  # optional: HLC physical time
        "hlc_l": 3,               # optional: HLC logical counter
    }
}
```

A `None` value for `"v"` represents a **delete tombstone**. Tombstones are necessary
for correct quorum merge: without tombstones, a deleted key might reappear if a
replica that missed the delete returns its stale value.

---

## Conflict Resolution

When a log entry is applied to the state machine, `_incoming_beats_current` determines
whether it supersedes the currently stored value. This is called even for replay after
restart, ensuring idempotent application of the same entry.

### Resolution priority

```mermaid
flowchart TD
    A{Incoming entry\nhas HLC?} -->|yes| B{Current record\nhas HLC?}
    A -->|no| C{Current record\nhas HLC?}
    B -->|yes| D[Use hlc_compare\nHLC with higher pt wins\ntie-break on logical l]
    B -->|no| E[Incoming wins\nHLC > LWW unconditionally]
    C -->|yes| F[Current wins\nnever regress from HLC to LWW]
    C -->|no| G[Use client_ts LWW\nlarger ts wins\nties go to incoming]
```

The rationale for **never regressing from HLC to LWW** is that an HLC-enabled replica
has already incorporated clock skew correction into its timestamps. Allowing a plain
`client_ts` write to overwrite an HLC write would corrupt causal ordering.

---

## Persistence

### Atomic Snapshot

```
persist() flow:
  1. Serialise full state → JSON string
  2. Write to *.json.tmp (may be partial if crash here)
  3. os.replace(*.json.tmp, *.json)  ← atomic on POSIX + Windows
  4. wal.truncate()  ← WAL entries are now captured in snapshot
```

The `*.json.tmp` file is a safety net: if the process crashes between steps 1 and 3,
the original `*.json` is intact. If it crashes between steps 3 and 4, the WAL contains
entries already in the snapshot; `load()` deduplicates them.

### Change Detection (dirty check)

`persist()` computes a state signature tuple before writing:

```python
state_sig = (current_term, voted_for, len(log), commit_index, last_applied, len(kv))
if state_sig == self._last_persisted_state and data_path.exists():
    return  # no change — skip disk write
```

This avoids redundant I/O when heartbeats trigger `persist()` with unchanged state.

---

## Log Entry Structure

Each `LogEntry` carries all information needed to apply the entry to any replica's
state machine:

```python
@dataclass
class LogEntry:
    term: int          # Raft term when entry was created
    op: str            # "put" or "delete"
    key: str           # KV key
    value: str | None  # None for delete operations
    client_ts: int | None   # millisecond epoch timestamp from client
    hlc_pt: int | None      # HLC physical time (set when DKVS_HLC=1)
    hlc_l: int | None       # HLC logical counter
```

Log entries are immutable once appended. Any conflict during Raft log reconciliation
is resolved by truncating entries from the conflicting index onward, not by modifying them.

---

## State Machine Application

`apply_commits()` is called whenever `commit_index > last_applied`:

```python
while self.last_applied < self.commit_index:
    self.last_applied += 1
    entry = self.log[self.last_applied]
    if entry.op in ("put", "delete"):
        if self._incoming_beats_current(entry.key, entry):
            self.kv[entry.key] = build_record(entry)
```

The `if self._incoming_beats_current` guard ensures idempotency: replaying the same
log entry (e.g. after a snapshot + WAL reload) does not overwrite a newer value that
was applied before the crash.

---

## Thread Safety

All public methods on `StorageEngine` acquire `self.lock` (a `threading.RLock`).
The `RaftNode` also holds `self.lock` (a separate `threading.RLock`) around sequences
of storage operations that must be atomic from the consensus perspective.

The two-lock design intentionally separates storage safety from consensus safety.
`StorageEngine.lock` protects the storage data structures. `RaftNode.lock` protects
the Raft state machine transitions.
