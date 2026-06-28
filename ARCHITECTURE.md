# DKVS Architecture and Delivery Plan

This document maps your PRD to a practical build path.

## Current implementation (available now)

- **Replication model**: leader-based replication (Raft-style, single shard group)
- **Operations**: `PUT`, `GET`, `DELETE`
- **Durability**: node-local JSON persistence (term, vote, log, commit state, KV view)
- **Interfaces**: REST API + CLI client (`cli.py`)
- **Observability**: JSON metrics (`/metrics`), **Prometheus text** (`/metrics/prometheus`), readiness (`/ready` on nodes)
- **Sharding**: coordinator with consistent hashing and virtual nodes (`coordinator.py`, `hash_ring.py`)
- **Quorum reads/writes**: tunable **R**, **W**, **N** on coordinator; parallel fan-out; merge reads using **HLC** when every replica returns `hlc_pt`/`hlc_l` (set `DKVS_HLC=1` on nodes), else **LWW** on `client_ts` (`coordinator.py`, `raft_kv.py`, `hlc.py`)
- **Explainable reads**: `GET /get/<key>?explain=1` returns which replicas participated and which merge policy won
- **Reproducible demo**: `docker-compose.yml` + `Dockerfile` (3 nodes + coordinator; `--listen 0.0.0.0` for container bind)
- **CI**: GitHub Actions runs `unittest` discovery (`.github/workflows/ci.yml`), including **chaos-lite failover** (`test_integration_failover.py` when `DKVS_INTEGRATION=1`)
- **Membership (coordinator)**: `POST /admin/membership` updates the physical node map and rebuilds the hash ring (no automatic data migration). Use `scripts/rebalance_plan.py` to sample which keys would change replica sets after a membership change
- **Operations**: multiple stateless coordinator processes can share config behind a load balancer; clients use standard retry/failover to another endpoint
- **Production-oriented**: atomic state file + optional fsync; per-node **WAL** (`*.raft.wal`); JSON stderr logging; optional TLS (env); coordinator **API key** + `X-Request-ID`; optional **RPC drop** fault injection for tests

## Component boundaries

- **Transport/API layer**: `RaftHandler` (`raft_kv.py`)
- **Consensus + replication manager**: `RaftNode` (`raft_kv.py`)
- **State machine / storage view**: in-memory map with durable replay from local persisted log

## Planned target architecture (aligned to PRD)

1. **Partitioning layer**
   - Consistent hashing ring
   - Virtual nodes per physical node
   - Coordinator routes keys to shard owners

2. **Replication layer**
   - Option A: leader-based per shard (Raft groups)
   - Option B: leaderless mode (Dynamo-style with quorum)
   - Quorum knobs: `N`, `R`, `W`

3. **Failure handling**
   - Gossip-based node liveness
   - Hinted handoff queue
   - Anti-entropy repair

4. **Storage engine**
   - WAL + MemTable + SSTable
   - Background compaction
   - Bloom filters on read path

5. **Operations platform**
   - Prometheus metrics
   - Tracing hooks
   - Docker + Kubernetes deployment manifests

## Milestone execution plan

- **Phase 1 (Week 1-2)**: single-node core + REST + tests
- **Phase 2 (Week 3-4)**: consistent hashing and sharding router (implemented baseline)
- **Phase 3 (Week 5-6)**: replication and quorum controls (coordinator **R**/**W** + node `client_ts` / tombstones)
- **Phase 4 (Week 7-8)**: gossip and failure recovery
- **Phase 5 (Week 9-10)**: WAL/LSM implementation
- **Phase 6 (Week 11-12)**: observability, hardening, benchmarks

## Interview/demo storyline

- Start with leader election and replicated commit demo across 3 nodes.
- Show failover behavior by stopping the leader and continuing writes on new leader.
- Show metrics and durability after restart.
- Close with roadmap and trade-offs (CAP, consistency vs latency).
