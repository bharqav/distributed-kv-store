"""
Command-Line Interface (`dkvs-cli`, `dkvs-node`, `dkvs-coordinator`).

Provides command-line utilities for starting storage nodes (`dkvs-node`),
starting the coordinator (`dkvs-coordinator`), and interacting with the cluster (`dkvs-cli`).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from dkvs.client.sdk import DKVSClient
from dkvs.exceptions import DKVSError, KeyNotFoundError
from dkvs.routing.coordinator import Coordinator, parse_nodes
from dkvs.storage.raft import RaftNode
from dkvs.transport.http_server import run_coordinator_server, run_node_server
from dkvs.transport.tls import load_server_ssl_context


def run_cli() -> None:
    """Entrypoint for `dkvs-cli` client command."""
    parser = argparse.ArgumentParser(description="DKVS Distributed Key-Value Store CLI")
    parser.add_argument("--url", default="http://127.0.0.1:7000", help="Coordinator or node URL")
    parser.add_argument("--api-key", default=None, help="Optional X-Api-Key for protected endpoints")
    subparsers = parser.add_subparsers(dest="cmd", required=True)

    get_p = subparsers.add_parser("get", help="Get a key")
    get_p.add_argument("key", help="Key name")
    get_p.add_argument("-R", "--read-quorum", type=int, default=None, help="Read quorum R")
    get_p.add_argument("--explain", action="store_true", help="Include detailed replica merge trace")

    put_p = subparsers.add_parser("put", help="Put a key-value pair")
    put_p.add_argument("key", help="Key name")
    put_p.add_argument("value", help="Value string")
    put_p.add_argument("-W", "--write-quorum", type=int, default=None, help="Write quorum W")

    del_p = subparsers.add_parser("delete", help="Delete a key")
    del_p.add_argument("key", help="Key name")
    del_p.add_argument("-W", "--write-quorum", type=int, default=None, help="Write quorum W")

    subparsers.add_parser("state", help="Get cluster configuration state")
    subparsers.add_parser("metrics", help="Get metrics counters snapshot")

    args = parser.parse_args()
    client = DKVSClient(coordinator_url=args.url, api_key=args.api_key)

    try:
        if args.cmd == "get":
            res = client.get(args.key, r=args.read_quorum, explain=args.explain)
            print(json.dumps(res, indent=2))
        elif args.cmd == "put":
            res = client.put(args.key, args.value, w=args.write_quorum)
            print(json.dumps(res, indent=2))
        elif args.cmd == "delete":
            res = client.delete(args.key, w=args.write_quorum)
            print(json.dumps(res, indent=2))
        elif args.cmd == "state":
            print(json.dumps(client.cluster_state(), indent=2))
        elif args.cmd == "metrics":
            print(json.dumps(client.metrics(), indent=2))
    except KeyNotFoundError:
        print(f"Key not found: {args.key}", file=sys.stderr)
        sys.exit(1)
    except DKVSError as exc:
        print(f"DKVS Error: {exc}", file=sys.stderr)
        sys.exit(2)


def run_node() -> None:
    """Entrypoint for `dkvs-node` storage server command."""
    parser = argparse.ArgumentParser(description="Run a DKVS Raft Storage Replica Node")
    parser.add_argument("--node-id", required=True, help="Unique identifier (e.g. n1)")
    parser.add_argument("--listen", required=True, help="Bind address (e.g. 0.0.0.0:5001)")
    parser.add_argument("--cluster", required=True, help="Peer map (e.g. n1=127.0.0.1:5001,n2=127.0.0.1:5002)")
    parser.add_argument("--data-dir", default="./data", help="Directory for state and WAL storage")
    args = parser.parse_args()

    peers = parse_nodes(args.cluster)
    node = RaftNode(
        node_id=args.node_id,
        bind=args.listen,
        peers=peers,
        data_dir=Path(args.data_dir),
    )
    ssl_ctx = load_server_ssl_context()
    run_node_server(node, ssl_context=ssl_ctx)


def run_coordinator() -> None:
    """Entrypoint for `dkvs-coordinator` routing server command."""
    parser = argparse.ArgumentParser(description="Run a DKVS Routing Coordinator")
    parser.add_argument("--bind", default="0.0.0.0:7000", help="Listen address")
    parser.add_argument("--nodes", required=True, help="Node mapping (n1=n1:5001,n2=n2:5002)")
    parser.add_argument("--replication-factor", type=int, default=3, help="Replication factor N")
    parser.add_argument("--vnodes", type=int, default=64, help="Virtual nodes per physical node")
    parser.add_argument("--R", type=int, default=2, help="Default read quorum R")
    parser.add_argument("--W", type=int, default=2, help="Default write quorum W")
    args = parser.parse_args()

    nodes = parse_nodes(args.nodes)
    coordinator = Coordinator(
        nodes=nodes,
        replication_factor=args.replication_factor,
        vnodes=args.vnodes,
        default_r=args.R,
        default_w=args.W,
    )
    ssl_ctx = load_server_ssl_context()
    run_coordinator_server(coordinator, bind=args.bind, ssl_context=ssl_ctx)


def main() -> None:
    """Default module execution (`python -m dkvs.client.cli`)."""
    run_cli()


if __name__ == "__main__":
    main()
