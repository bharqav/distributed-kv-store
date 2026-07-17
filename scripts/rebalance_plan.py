#!/usr/bin/env python3
"""
Dry-run: compare consistent-hash replica sets for keys before vs after a membership change.

Does not move data — only prints which keys would need migration if you changed the ring.
Run from repo root: python scripts/rebalance_plan.py --help
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dkvs.routing.coordinator import parse_nodes  # noqa: E402
from dkvs.routing.ring import ConsistentHashRing  # noqa: E402


def _ring_node_ids(nodes_str: str) -> list[str]:
    return sorted(parse_nodes(nodes_str).keys())


def main() -> None:
    p = argparse.ArgumentParser(
        description="Plan shard ownership changes after coordinator membership update (routing only, no data movement)."
    )
    p.add_argument("--old-nodes", required=True, help="e.g. n1=127.0.0.1:5001,n2=127.0.0.1:5002,n3=127.0.0.1:5003")
    p.add_argument("--new-nodes", required=True, help="Target membership string (same format)")
    p.add_argument("--vnodes", type=int, default=64)
    p.add_argument("--replication-factor", type=int, default=3)
    p.add_argument(
        "--keys",
        default="",
        help="Comma-separated keys to sample (default: built-in demo keys)",
    )
    args = p.parse_args()

    old_ids = _ring_node_ids(args.old_nodes)
    new_ids = _ring_node_ids(args.new_nodes)
    rf_old = min(args.replication_factor, len(old_ids))
    rf_new = min(args.replication_factor, len(new_ids))

    ring_old = ConsistentHashRing(old_ids, vnodes=args.vnodes)
    ring_new = ConsistentHashRing(new_ids, vnodes=args.vnodes)

    if args.keys.strip():
        keys = [k.strip() for k in args.keys.split(",") if k.strip()]
    else:
        keys = ["user:1", "user:2", "session:abc", "cart:42", "config:app"]

    moved = 0
    for key in keys:
        o_old = ring_old.owners_for(key, replication_factor=rf_old)
        o_new = ring_new.owners_for(key, replication_factor=rf_new)
        if o_old != o_new:
            moved += 1
            print(f"MIGRATE\t{key!r}\t{o_old}\t->\t{o_new}")
        else:
            print(f"same\t{key!r}\t{o_old}")

    print(f"\n# summary: {moved}/{len(keys)} keys would change replica sets (vnodes={args.vnodes} rf<={args.replication_factor}).")
    print("# Next steps: implement a background copier + delete-after-verify; this script is planning only.")


if __name__ == "__main__":
    main()
