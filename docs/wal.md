# Write-Ahead Log (WAL)

The WAL provides O(1) durable log entry appends without rewriting the entire
state snapshot on every write. This document explains the design, lifecycle,
and crash recovery semantics.

---

## Why a WAL?

Raft requires each node to durably record three things before answering any RPC:

1. `current_term` (before voting or granting votes)
2. `voted_for` (before granting a vote)
3. New `log` entries (before acknowledging an AppendEntries)

The naive approach — rewrite the entire `*.json` state file on every change — is
**O(log_length)** per operation. For a log with 100,000 entries, every append requires
serialising and writing all 100,000 entries. Under write-heavy workloads this creates
severe write amplification.

The WAL solves this: log entries are appended to `*.raft.wal` as compact JSON lines
(O(1)). The full state file is only rewritten at **checkpoint** time, after which the
WAL is truncated to zero.

---

## File Layout

```
data/
├── n1.json          ← periodic full-state snapshot (atomic os.replace)
├── n1.json.tmp      ← ephemeral temp file during write (deleted after os.replace)
├── n1.raft.wal      ← append-only log entries since last checkpoint
```

---

## Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Empty : startup (no data)
    [*] --> LoadSnapshot : startup (*.json exists)

    LoadSnapshot --> ReplayWAL : merge WAL entries\nnewer than snapshot
    ReplayWAL --> Running : state machine ready

    Empty --> Running : fresh start

    state Running {
        Append : append LogEntry to WAL\nO(1) write
        Checkpoint : write full *.json snapshot\ntruncate WAL to 0
        Append --> Append : normal operation
        Append --> Checkpoint : persist() called\n(after commit or election)
        Checkpoint --> Append
    }
```

### Append (normal path)

```python
# storage/wal.py
def append(self, entry: LogEntry) -> None:
    line = json.dumps(entry.to_dict(), separators=(",", ":")) + "\n"
    with self.path.open("a", encoding="utf-8") as f:
        f.write(line)
        if DKVS_WAL_FSYNC:
            f.flush(); os.fsync(f.fileno())
```

Each entry is a single compact JSON line. Opening in append mode (`"a"`) is atomic
on POSIX filesystems: each `write()` call is guaranteed to be at the end of the file.

### Checkpoint (persist path)

```python
# storage/engine.py
def persist(self) -> None:
    # 1. Write full state to temp file
    tmp = self.data_path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(full_state))
    # 2. Atomically rename (crash-safe)
    os.replace(tmp, self.data_path)
    # 3. Truncate WAL — entries are now captured in snapshot
    self.wal.truncate()
```

`os.replace` is atomic on POSIX and Windows (when source and destination are on the
same filesystem). If the process crashes between step 1 and 2, the `.tmp` file is
left behind but the `.json` is still valid. If the process crashes between step 2 and
step 3, the WAL contains entries already captured in the snapshot — `load()` deduplicates
by checking `entry != log[-1]`.

---

## Crash Recovery

On startup, `StorageEngine.load()` executes:

```python
# 1. Load snapshot (if exists)
if self.data_path.exists():
    payload = json.loads(self.data_path.read_text())
    self.current_term, self.voted_for, self.log, ... = ...

# 2. Replay WAL entries appended after last snapshot
extra = self.wal.read_all()
for d in extra:
    e = LogEntry.from_dict(d)
    if not self.log or e != self.log[-1]:   # deduplicate if WAL not truncated
        self.log.append(e)

# 3. Apply any commits not yet applied
if len(self.log) > log_len_after_json or self.last_applied < self.commit_index:
    self.apply_commits()
```

### WAL read robustness

```python
def read_all(self) -> list[dict]:
    for line in self.path.read_text().splitlines():
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            break  # partial write at crash boundary — stop here
    return out
```

A partial WAL write (process killed mid-line) produces an invalid JSON line.
`read_all` stops at the first invalid line and discards everything after it.
This is safe because partial entries were never acknowledged to the leader.

---

## fsync Options

By default, WAL appends are **not** fsynced. This means O(1) appends are fast, but
a kernel buffer flush (not an explicit `fsync`) is required before data reaches disk.
On most operating systems, buffered writes are flushed within a few seconds.

For stronger durability guarantees:

```bash
DKVS_WAL_FSYNC=1        # fsync WAL on every append
DKVS_PERSIST_FSYNC=1    # fsync snapshot file after os.replace
```

With both enabled, DKVS provides **synchronous write durability** comparable to
PostgreSQL's `synchronous_commit = on`. The tradeoff is higher write latency
(each write incurs one disk flush for WAL + one for snapshot).

---

## Alternatives

| Alternative | Tradeoff |
|------------|----------|
| Rewrite full state on every append | Simple, O(N) write amplification |
| SQLite WAL mode | More robust, but adds a runtime dependency |
| RocksDB WAL | Production-grade, but heavyweight for this project's scope |
| Binary log format | More compact, but harder to inspect and debug |

The text JSON WAL format is intentionally inspectable with standard tools:

```bash
# Human-readable WAL inspection
cat data/n1.raft.wal | python -m json.tool
```
