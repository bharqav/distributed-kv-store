"""
HTTP Handlers & Server Lifecycle Runners (`RaftHandler`, `CoordinatorHandler`).

Implements multi-threaded HTTP request handlers for both Storage Nodes (`raft_kv`)
and the Routing Coordinator (`coordinator`). Handles API authentication (`DKVS_API_KEY`),
metrics protection (`DKVS_PROTECT_METRICS`), request tracing (`X-Request-ID`),
and concurrent quorum execution (`ThreadPoolExecutor`).
"""

from __future__ import annotations

import json
import os
import ssl
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib import parse

from dkvs.exceptions import NotLeaderError
from dkvs.routing.coordinator import Coordinator
from dkvs.routing.quorum import merge_read_results
from dkvs.storage.raft import RaftNode
from dkvs.transport.rpc import http_json_request


def _is_public_coordinator_path(path: str) -> bool:
    if path == "/health":
        return True
    if path.startswith("/metrics"):
        return os.environ.get("DKVS_PROTECT_METRICS", "").lower() not in ("1", "true", "yes")
    return False


def _is_auth_ok(handler: BaseHTTPRequestHandler) -> bool:
    key = os.environ.get("DKVS_API_KEY", "").strip()
    if not key:
        return True
    got = (handler.headers.get("X-Api-Key") or "").strip()
    auth = handler.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        got = auth[7:].strip()
    return got == key


class RaftHandler(BaseHTTPRequestHandler):
    """HTTP Request Handler for a single Raft replica storage node."""

    node: RaftNode

    def _path(self) -> str:
        return self.path.split("?", 1)[0]

    def _json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        p = self._path()
        if p == "/health":
            self._json(HTTPStatus.OK, {"ok": True})
            return
        if p == "/ready":
            if self.node.is_ready():
                self._json(HTTPStatus.OK, {"ready": True})
            else:
                self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"ready": False})
            return
        if p == "/raft/state":
            self._json(HTTPStatus.OK, self.node.status())
            return
        if p == "/metrics":
            self._json(HTTPStatus.OK, self.node.metrics_snapshot())
            return
        if p == "/metrics/prometheus":
            raw = self.node.prometheus_metrics()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(raw.encode("utf-8"))))
            self.end_headers()
            self.wfile.write(raw.encode("utf-8"))
            return
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            detail = self.node.get_detail(key)
            if detail is None:
                self._json(HTTPStatus.NOT_FOUND, {"error": "key_not_found"})
                return
            if detail.get("tombstone"):
                self._json(
                    HTTPStatus.OK,
                    {"key": key, "tombstone": True, "client_ts": detail["client_ts"]},
                )
                return
            self._json(
                HTTPStatus.OK,
                {
                    "key": key,
                    "value": detail["value"],
                    "client_ts": detail["client_ts"],
                },
            )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        try:
            payload = json.loads(body) if body else {}
        except json.JSONDecodeError:
            self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
            return

        p = self._path()
        if p == "/raft/request-vote":
            self._json(HTTPStatus.OK, self.node.handle_request_vote(payload))
            return
        if p == "/raft/append-entries":
            self._json(HTTPStatus.OK, self.node.handle_append_entries(payload))
            return
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            value = payload.get("value")
            if not isinstance(value, str):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "value_must_be_string"})
                return
            client_ts = payload.get("client_ts")
            if client_ts is not None and not isinstance(client_ts, int):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "client_ts_must_be_int"})
                return
            try:
                ok, reason = self.node.put(key, value, client_ts=client_ts)
                if ok:
                    self._json(HTTPStatus.OK, {"ok": True})
                    return
                leader_addr = self.node.peers.get(self.node.leader_id or "", "")
                self._json(
                    HTTPStatus.CONFLICT,
                    {"error": reason, "leader_id": self.node.leader_id, "leader_address": leader_addr},
                )
            except NotLeaderError as exc:
                self._json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": "not_leader",
                        "leader_id": exc.leader_id,
                        "leader_address": exc.leader_address,
                    },
                )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_DELETE(self) -> None:  # noqa: N802
        p = self._path()
        if p.startswith("/kv/"):
            key = p.split("/kv/", 1)[1]
            length = int(self.headers.get("Content-Length", "0"))
            client_ts: int | None = None
            if length > 0:
                try:
                    body = self.rfile.read(length).decode("utf-8")
                    payload = json.loads(body) if body else {}
                    ct = payload.get("client_ts")
                    if ct is not None and not isinstance(ct, int):
                        self._json(HTTPStatus.BAD_REQUEST, {"error": "client_ts_must_be_int"})
                        return
                    client_ts = ct
                except json.JSONDecodeError:
                    self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
                    return
            try:
                ok, reason = self.node.delete(key, client_ts=client_ts)
                if ok:
                    self._json(HTTPStatus.OK, {"ok": True})
                    return
                leader_addr = self.node.peers.get(self.node.leader_id or "", "")
                self._json(
                    HTTPStatus.CONFLICT,
                    {"error": reason, "leader_id": self.node.leader_id, "leader_address": leader_addr},
                )
            except NotLeaderError as exc:
                self._json(
                    HTTPStatus.CONFLICT,
                    {
                        "error": "not_leader",
                        "leader_id": exc.leader_id,
                        "leader_address": exc.leader_address,
                    },
                )
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def log_message(self, _format: str, *_args: Any) -> None:
        return


class CoordinatorHandler(BaseHTTPRequestHandler):
    """HTTP Request Handler for the stateless routing and quorum fan-out coordinator."""

    coordinator: Coordinator

    def _json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        rid = self.headers.get("X-Request-ID") or str(uuid.uuid4())
        self.send_header("X-Request-ID", rid)
        self.end_headers()
        self.wfile.write(body)

    def _path_only(self) -> str:
        return self.path.split("?", 1)[0]

    def _query_int(self, name: str, default: int) -> int:
        _, _, q = self.path.partition("?")
        if not q:
            return default
        qs = parse.parse_qs(q)
        if name not in qs:
            return default
        try:
            return int(qs[name][0])
        except (ValueError, IndexError):
            return default

    def _query_bool(self, name: str) -> bool:
        _, _, q = self.path.partition("?")
        if not q:
            return False
        qs = parse.parse_qs(q)
        if name not in qs:
            return False
        return qs[name][0].lower() in ("1", "true", "yes", "on")

    def do_GET(self) -> None:  # noqa: N802
        p = self._path_only()
        if p == "/health":
            self._json(HTTPStatus.OK, {"ok": True})
            return
        if not _is_public_coordinator_path(p) and not _is_auth_ok(self):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return
        m = self.coordinator.metrics
        if p == "/cluster/state":
            payload = self.coordinator.state()
            payload["counters"] = m.snapshot_counters()
            self._json(HTTPStatus.OK, payload)
            return
        if p == "/admin/membership":
            self._json(HTTPStatus.OK, self.coordinator.state())
            return
        if p == "/metrics":
            self._json(HTTPStatus.OK, {"counters": m.snapshot_counters()})
            return
        if p == "/metrics/prometheus":
            raw = m.prometheus_text()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(raw.encode("utf-8"))))
            rid = self.headers.get("X-Request-ID") or str(uuid.uuid4())
            self.send_header("X-Request-ID", rid)
            self.end_headers()
            self.wfile.write(raw.encode("utf-8"))
            return
        if p.startswith("/get/"):
            m.inc("get_requests")
            key = p.split("/get/", 1)[1]
            owners = self.coordinator.owners_for(key)
            n_eff = len(owners)
            r = self._query_int("R", self.coordinator.default_r)
            r = max(1, min(r, n_eff))
            targets = owners[:r]

            def fetch_one(item: tuple[str, str]) -> tuple[str, int, dict[str, Any] | None]:
                node_id, addr = item
                status, body = http_json_request("GET", f"http://{addr}/kv/{key}")
                return node_id, status, body

            results: list[tuple[str, int, dict[str, Any] | None]] = []
            with ThreadPoolExecutor(max_workers=min(8, len(targets))) as pool:
                futures = [pool.submit(fetch_one, t) for t in targets]
                for fut in as_completed(futures):
                    results.append(fut.result())

            answered = sum(
                1 for _nid, st, _body in results if st in (HTTPStatus.OK, HTTPStatus.NOT_FOUND)
            )
            if answered < r:
                m.inc("get_quorum_failed")
                self._json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {
                        "error": "read_quorum_not_met",
                        "required_R": r,
                        "replica_responses": answered,
                        "owners": [node for node, _ in owners],
                    },
                )
                return

            want_explain = self._query_bool("explain")
            kind, merged = merge_read_results(results, explain=want_explain)
            if kind == "not_found":
                m.inc("get_not_found")
                self._json(
                    HTTPStatus.NOT_FOUND,
                    {
                        "error": "key_not_found",
                        "owners": [node for node, _ in owners],
                        "R": r,
                        "N": n_eff,
                        **merged,
                    },
                )
                return

            merged["key"] = key
            merged["owners"] = [node for node, _ in owners]
            merged["R"] = r
            merged["N"] = n_eff
            merged["quorum_strong"] = r + self.coordinator.default_w > n_eff
            m.inc("get_success")
            self._json(HTTPStatus.OK, merged)
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        path = self._path_only()
        if not _is_public_coordinator_path(path) and not _is_auth_ok(self):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return
        m = self.coordinator.metrics
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        try:
            payload = json.loads(body) if body else {}
        except json.JSONDecodeError:
            self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
            return

        if path == "/admin/membership":
            from dkvs.routing.coordinator import parse_nodes

            nodes_raw = payload.get("nodes")
            if isinstance(nodes_raw, str):
                try:
                    new_nodes = parse_nodes(nodes_raw)
                except ValueError as exc:
                    self._json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                    return
            elif isinstance(nodes_raw, dict):
                new_nodes = {str(k): str(v) for k, v in nodes_raw.items()}
            else:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "nodes_must_be_string_or_object"})
                return
            try:
                self.coordinator.update_membership(new_nodes)
            except ValueError as exc:
                self._json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
                return
            m.inc("membership_updates")
            self._json(HTTPStatus.OK, {"ok": True, **self.coordinator.state()})
            return

        if path != "/put":
            self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            return

        m.inc("put_requests")
        key = payload.get("key")
        value = payload.get("value")
        if not isinstance(key, str) or not isinstance(value, str):
            self._json(HTTPStatus.BAD_REQUEST, {"error": "key_and_value_must_be_strings"})
            return

        w = payload.get("W", self.coordinator.default_w)
        if not isinstance(w, int) or w < 1:
            self._json(HTTPStatus.BAD_REQUEST, {"error": "W_must_be_positive_int"})
            return

        client_ts = payload.get("client_ts")
        if client_ts is None:
            client_ts = int(time.time() * 1000)
        elif not isinstance(client_ts, int):
            self._json(HTTPStatus.BAD_REQUEST, {"error": "client_ts_must_be_int"})
            return

        owners = self.coordinator.owners_for(key)
        n_eff = len(owners)
        w = min(w, n_eff)
        body_out = {"value": value, "client_ts": client_ts}

        def write_one(item: tuple[str, str]) -> tuple[str, int]:
            node_id, addr = item
            status, _ = http_json_request("POST", f"http://{addr}/kv/{key}", body_out)
            return node_id, status

        successes: list[str] = []
        with ThreadPoolExecutor(max_workers=min(8, len(owners))) as pool:
            futures = [pool.submit(write_one, o) for o in owners]
            for fut in as_completed(futures):
                node_id, status = fut.result()
                if status == HTTPStatus.OK:
                    successes.append(node_id)

        if len(successes) >= w:
            m.inc("put_quorum_success")
            self._json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "owners": [node for node, _ in owners],
                    "written_to": successes,
                    "W": w,
                    "writes_ack": len(successes),
                    "N": n_eff,
                    "client_ts": client_ts,
                    "quorum_strong": self.coordinator.default_r + w > n_eff,
                },
            )
            return
        m.inc("put_quorum_failed")
        self._json(
            HTTPStatus.BAD_GATEWAY,
            {
                "error": "write_quorum_not_met",
                "required_W": w,
                "writes_ack": len(successes),
                "owners": [node for node, _ in owners],
            },
        )

    def do_DELETE(self) -> None:  # noqa: N802
        path_only = self._path_only()
        if not _is_public_coordinator_path(path_only) and not _is_auth_ok(self):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return
        m = self.coordinator.metrics
        if not path_only.startswith("/delete/"):
            self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            return
        m.inc("delete_requests")
        key = path_only.split("/delete/", 1)[1]
        w = self._query_int("W", self.coordinator.default_w)
        client_ts = self._query_int("client_ts", int(time.time() * 1000))

        owners = self.coordinator.owners_for(key)
        n_eff = len(owners)
        w = max(1, min(w, n_eff))

        def delete_one(item: tuple[str, str]) -> tuple[str, int]:
            node_id, addr = item
            status, _ = http_json_request(
                "DELETE",
                f"http://{addr}/kv/{key}",
                {"client_ts": client_ts},
            )
            return node_id, status

        successes: list[str] = []
        with ThreadPoolExecutor(max_workers=min(8, len(owners))) as pool:
            futures = [pool.submit(delete_one, o) for o in owners]
            for fut in as_completed(futures):
                node_id, status = fut.result()
                if status == HTTPStatus.OK:
                    successes.append(node_id)

        if len(successes) >= w:
            m.inc("delete_quorum_success")
            self._json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "owners": [node for node, _ in owners],
                    "deleted_on": successes,
                    "W": w,
                    "deletes_ack": len(successes),
                    "N": n_eff,
                    "client_ts": client_ts,
                },
            )
            return
        m.inc("delete_quorum_failed")
        self._json(
            HTTPStatus.BAD_GATEWAY,
            {
                "error": "delete_quorum_not_met",
                "required_W": w,
                "deletes_ack": len(successes),
                "owners": [node for node, _ in owners],
            },
        )

    def log_message(self, _format: str, *_args: Any) -> None:
        return


def run_node_server(node: RaftNode, ssl_context: ssl.SSLContext | None = None) -> None:
    """Start and run the HTTP server for a Raft replica node until interrupted."""
    host, port_str = node.bind.split(":")
    server = ThreadingHTTPServer((host, int(port_str)), RaftHandler)
    if ssl_context is not None:
        server.socket = ssl_context.wrap_socket(server.socket, server_side=True)
    RaftHandler.node = node
    node.start()
    scheme = "https" if ssl_context else "http"
    print(f"node={node.node_id} listening on {scheme}://{node.bind}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        node.stop()
        server.shutdown()


def run_coordinator_server(
    coordinator: Coordinator,
    bind: str,
    ssl_context: ssl.SSLContext | None = None,
) -> None:
    """Start and run the HTTP server for the Coordinator until interrupted."""
    host, port_str = bind.split(":")
    server = ThreadingHTTPServer((host, int(port_str)), CoordinatorHandler)
    if ssl_context is not None:
        server.socket = ssl_context.wrap_socket(server.socket, server_side=True)
    CoordinatorHandler.coordinator = coordinator
    scheme = "https" if ssl_context else "http"
    print(f"coordinator listening on {scheme}://{bind} (R={coordinator.default_r} W={coordinator.default_w})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
