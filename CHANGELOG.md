# Changelog

All notable changes to DKVS are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added
- Comprehensive `docs/` directory with architecture, consensus, replication, WAL, storage, quorum, and benchmarking guides
- `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`, `SUPPORT.md`, `ROADMAP.md`
- `CHANGELOG.md` (this file)
- `.editorconfig` for consistent editor behaviour
- `Makefile` with `install`, `test`, `lint`, `format`, `bench`, `docker-*`, `clean` targets
- GitHub Actions: separate lint job, Python 3.11/3.12 matrix, dedicated integration job
- GitHub Actions: release workflow (`v*.*.*` tags → GitHub Release + wheel)
- Dependabot for GitHub Actions and pip
- PR template and issue templates (bug report, feature request)
- `tests/unit/test_storage.py` — StorageEngine coverage: tombstones, HLC ordering, LWW fallback, WAL crash-recovery
- `tests/unit/test_quorum_merge.py` — merge_read_results coverage: HLC/LWW/tombstone/explain/partial quorum
- `benchmarks/bench.py` — p95 percentile, `--output-md` flag, error collection instead of crash-on-first
- `benchmarks/BENCHMARK_RESULTS.md` — reference benchmark numbers

### Changed
- `src/dkvs/storage/raft.py` — extracted duplicated `put`/`delete` replication body into `_replicate_write()`; named timing constants replace magic numbers; expanded docstrings
- `src/dkvs/storage/engine.py` — `__all__` export; improved `_incoming_beats_current` docstring with decision tree
- `src/dkvs/routing/ring.py` — `__all__` export; added `__len__` and `__repr__` to `ConsistentHashRing`
- `tests/unit/test_raft.py` — expanded with `handle_append_entries` consistency tests and WAL recovery test
- `tests/integration/test_failover.py` — fixed missing `from typing import Any` import
- `pyproject.toml` — added `[dev]` optional dependencies, `[tool.mypy]`, `[tool.ruff.format]`, `[tool.coverage.run]`, `addopts` for pytest

---

## [0.1.0] — 2026-07-01

### Added
- Raft consensus state machine (`leader`, `follower`, `candidate`)
- Leader election with randomised timeouts
- Log replication with majority commit
- Persistent Raft state (`current_term`, `voted_for`, `log`) via atomic JSON snapshot
- Write-Ahead Log (`*.raft.wal`) with O(1) appends and checkpoint-truncate lifecycle
- Key-value state machine applied from committed log entries
- Delete tombstones with Last-Write-Wins timestamp ordering
- Hybrid Logical Clock (HLC) for causal ordering across replicas (`DKVS_HLC=1`)
- Consistent hash ring with configurable virtual nodes
- Stateless Coordinator with quorum read fan-out and merge
- Quorum merge: HLC comparison when all replicas return `hlc_pt/hlc_l`, else LWW
- Explainable reads (`?explain=1`) — per-replica merge trace
- Prometheus metrics (`/metrics/prometheus`) on nodes and coordinator
- TLS support (`DKVS_TLS_CERT`, `DKVS_TLS_KEY`)
- API key authentication (`DKVS_API_KEY`)
- `X-Request-ID` propagation through coordinator
- Fault injection (`DKVS_FAULT_RPC_DROP_PROB`) for election stress testing
- Docker Compose demo (3 nodes + coordinator)
- Python SDK (`DKVSClient`)
- CLI (`dkvs-node`, `dkvs-coordinator`, `dkvs-cli`)
- Unit tests for Raft, consistent hash ring, HLC, quorum, WAL
- Integration chaos failover test (kill leader, assert re-election and continued writes)
- GitHub Actions CI

[Unreleased]: https://github.com/bharqav/distributed-kv-store/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/bharqav/distributed-kv-store/releases/tag/v0.1.0
