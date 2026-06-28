import argparse
import json
import os
import ssl
import threading
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import error, parse, request

import dkvs_log
from hash_ring import ConsistentHashRing
from hlc import hlc_compare
from http_support import load_server_ssl_context
from metrics_export import render_prometheus


def parse_nodes(nodes_str: str) -> dict[str, str]:
    nodes: dict[str, str] = {}
    for item in nodes_str.split(","):
        node_id, addr = item.split("=")
        nodes[node_id.strip()] = addr.strip()
    return nodes


def _coordinator_public_path(path: str) -> bool:
    if path == "/health":
        return True
    if path.startswith("/metrics"):
        return os.environ.get("DKVS_PROTECT_METRICS", "").lower() not in ("1", "true", "yes")
    return False


def _coordinator_auth_ok(handler: BaseHTTPRequestHandler) -> bool:
    key = os.environ.get("DKVS_API_KEY", "").strip()
    if not key:
        return True
    got = (handler.headers.get("X-Api-Key") or "").strip()
    auth = handler.headers.get("Authorization", "")
    if auth.startswith("Bearer "):
        got = auth[7:].strip()
    return got == key


def merge_read_results(
    results: list[tuple[str, int, dict | None]],
    *,
    explain: bool = False,
) -> tuple[str, dict]:
    """
    Merge replica reads: prefer HLC when all merge candidates expose (hlc_pt, hlc_l);
    otherwise last-write-wins on client_ts. Optional explain trace for debugging.
    """
    trace: list[dict] = []
    candidates: list[dict] = []

    for node_id, status, body in results:
        if status != HTTPStatus.OK or not body:
            if explain:
                trace.append(
                    {
                        "node": node_id,
                        "http_status": status,
                        "included": False,
                        "reason": "non_200_or_empty_body",
                    }
                )
            continue
        hlc = None
        if body.get("hlc_pt") is not None:
            hlc = (int(body["hlc_pt"]), int(body.get("hlc_l", 0)))
        if body.get("tombstone"):
            ts = int(body.get("client_ts", 0))
            cand = {
                "node": node_id,
                "kind": "tombstone",
                "client_ts": ts,
                "hlc": hlc,
            }
        elif "value" in body:
            ts = int(body.get("client_ts", 0))
            cand = {
                "node": node_id,
                "kind": "value",
                "value": body["value"],
                "client_ts": ts,
                "hlc": hlc,
            }
        else:
            if explain:
                trace.append({"node": node_id, "http_status": status, "included": False, "reason": "no_mergeable_fields"})
            continue
        candidates.append(cand)
        if explain:
            trace.append(
                {
                    "node": node_id,
                    "http_status": status,
                    "included": True,
                    "kind": cand["kind"],
                    "client_ts": cand["client_ts"],
                    "hlc": {"pt": hlc[0], "l": hlc[1]} if hlc else None,
                }
            )

    if not candidates:
        out: dict = {}
        if explain:
            out["explain"] = {"trace": trace, "merge_policy": "none", "winner": None}
        return "not_found", out

    all_have_hlc = all(c.get("hlc") is not None for c in candidates)
    merge_policy = "hlc" if all_have_hlc else "lww_client_ts"

    best = candidates[0]
    for c in candidates[1:]:
        if merge_policy == "hlc":
            assert best["hlc"] is not None and c["hlc"] is not None
            if hlc_compare(c["hlc"], best["hlc"]) > 0:
                best = c
        else:
            if c["client_ts"] > best["client_ts"]:
                best = c

    if explain:
        for step in trace:
            if step.get("included") and step.get("node") == best["node"]:
                step["winner"] = True
            elif step.get("included"):
                step["winner"] = False

    extras: dict = {
        "merge_policy": merge_policy,
        "winner_node": best["node"],
    }
    if explain:
        extras["explain"] = {
            "trace": trace,
            "merge_policy": merge_policy,
            "winner": best["node"],
            "policy_note": (
                "HLC used because every replica returned hlc_pt/hlc_l (enable DKVS_HLC=1 on storage nodes)."
                if merge_policy == "hlc"
                else "LWW on client_ts because some replicas lacked HLC fields."
            ),
        }

    if best["kind"] == "tombstone":
        return "not_found", {
            "client_ts": best["client_ts"],
            "reason": "tombstone",
            **extras,
        }
    return "ok", {
        "key": None,
        "value": best["value"],
        "client_ts": best["client_ts"],
        **extras,
    }


class CoordinatorMetrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._c: dict[str, int] = defaultdict(int)

    def inc(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._c[name] += n

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._c)

    def prometheus_text(self) -> str:
        snap = self.snapshot()
        counters = {f"dkvs_coordinator_{k}_total": v for k, v in snap.items()}
        return render_prometheus(counters, {}, labels={})


class Coordinator:
    def __init__(
        self,
        nodes: dict[str, str],
        replication_factor: int,
        vnodes: int,
        default_r: int,
        default_w: int,
    ) -> None:
        self._membership_lock = threading.RLock()
        self.nodes = dict(nodes)
        self._vnodes = vnodes
        self.replication_factor = replication_factor
        self.default_r = default_r
        self.default_w = default_w
        self.ring = ConsistentHashRing(sorted(self.nodes.keys()), vnodes=vnodes)
        self.metrics = CoordinatorMetrics()

    def owners_for(self, key: str) -> list[tuple[str, str]]:
        with self._membership_lock:
            node_ids = self.ring.owners_for(key, replication_factor=self.replication_factor)
            return [(node_id, self.nodes[node_id]) for node_id in node_ids]

    def update_membership(self, nodes: dict[str, str]) -> None:
        """Replace the physical node map and rebuild the hash ring (coordinator routing only)."""
        if not nodes:
            raise ValueError("nodes must be non-empty")
        with self._membership_lock:
            self.nodes = dict(nodes)
            self.ring = ConsistentHashRing(sorted(self.nodes.keys()), vnodes=self._vnodes)
            if self.replication_factor > len(self.nodes):
                self.replication_factor = len(self.nodes)

    def state(self) -> dict:
        with self._membership_lock:
            n = min(self.replication_factor, len(self.nodes))
            return {
                "nodes": dict(self.nodes),
                "N": n,
                "replication_factor": self.replication_factor,
                "ring_vnodes": self.ring.vnodes,
                "default_R": self.default_r,
                "default_W": self.default_w,
                "quorum_note": "Strong read/write overlap when R + W > N (per Dynamo-style tuning).",
            }


class CoordinatorHandler(BaseHTTPRequestHandler):
    coordinator: Coordinator

    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        rid = self.headers.get("X-Request-ID") or str(uuid.uuid4())
        self.send_header("X-Request-ID", rid)
        self.end_headers()
        self.wfile.write(body)

    def _request(self, method: str, url: str, payload: dict | None = None) -> tuple[int, dict | None]:
        data = None
        headers = {}
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = request.Request(url=url, data=data, headers=headers, method=method)
        try:
            with request.urlopen(req, timeout=2.0) as response:
                raw = response.read().decode("utf-8")
                return response.status, json.loads(raw) if raw else {}
        except error.HTTPError as exc:
            body = exc.read().decode("utf-8")
            try:
                return exc.code, json.loads(body) if body else {}
            except json.JSONDecodeError:
                return exc.code, {"error": body}
        except (error.URLError, TimeoutError):
            return HTTPStatus.BAD_GATEWAY, None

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
        m = self.coordinator.metrics
        p = self._path_only()
        if p == "/health":
            self._json(HTTPStatus.OK, {"ok": True})
            return
        if not _coordinator_public_path(p) and not _coordinator_auth_ok(self):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return
        if p == "/cluster/state":
            payload = self.coordinator.state()
            payload["counters"] = m.snapshot()
            self._json(HTTPStatus.OK, payload)
            return
        if p == "/admin/membership":
            self._json(HTTPStatus.OK, self.coordinator.state())
            return
        if p == "/metrics":
            self._json(HTTPStatus.OK, {"counters": m.snapshot()})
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
            key = self._path_only().split("/get/", 1)[1]
            owners = self.coordinator.owners_for(key)
            n_eff = len(owners)
            r = self._query_int("R", self.coordinator.default_r)
            r = max(1, min(r, n_eff))

            targets = owners[:r]

            def fetch_one(item: tuple[str, str]) -> tuple[str, int, dict | None]:
                node_id, addr = item
                status, body = self._request("GET", f"http://{addr}/kv/{key}")
                return node_id, status, body

            results: list[tuple[str, int, dict | None]] = []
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
                        "owners": [n for n, _ in owners],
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
                        "owners": [n for n, _ in owners],
                        "R": r,
                        "N": n_eff,
                        **merged,
                    },
                )
                return

            merged["key"] = key
            merged["owners"] = [n for n, _ in owners]
            merged["R"] = r
            merged["N"] = n_eff
            merged["quorum_strong"] = r + self.coordinator.default_w > n_eff
            m.inc("get_success")
            self._json(HTTPStatus.OK, merged)
            return
        self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if not _coordinator_public_path(path) and not _coordinator_auth_ok(self):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return
        m = self.coordinator.metrics
        if path == "/admin/membership":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_json"})
                return
            nodes_raw = payload.get("nodes")
            if isinstance(nodes_raw, str):
                try:
                    new_nodes = parse_nodes(nodes_raw)
                except ValueError:
                    self._json(HTTPStatus.BAD_REQUEST, {"error": "invalid_nodes_string"})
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
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        payload = json.loads(body)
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
            status, _ = self._request("POST", f"http://{addr}/kv/{key}", body_out)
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
                    "owners": [n for n, _ in owners],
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
                "owners": [n for n, _ in owners],
            },
        )

    def do_DELETE(self) -> None:  # noqa: N802
        path_only = self._path_only()
        if not _coordinator_public_path(path_only) and not _coordinator_auth_ok(self):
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
            status, _ = self._request(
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
                    "owners": [n for n, _ in owners],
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
                "owners": [n for n, _ in owners],
            },
        )

    def log_message(self, _format: str, *_args) -> None:
        return


def main() -> None:
    dkvs_log.setup_logging("coordinator")
    parser = argparse.ArgumentParser(description="DKVS coordinator with consistent hashing and R/W quorum.")
    parser.add_argument("--bind", default="127.0.0.1:7000")
    parser.add_argument("--nodes", required=True, help="Format: n1=127.0.0.1:5001,n2=127.0.0.1:5002")
    parser.add_argument("--replication-factor", type=int, default=3)
    parser.add_argument("--vnodes", type=int, default=64)
    parser.add_argument("--R", type=int, default=1, dest="default_r", help="Default read quorum")
    parser.add_argument("--W", type=int, default=1, dest="default_w", help="Default write quorum")
    args = parser.parse_args()

    nodes = parse_nodes(args.nodes)
    coordinator = Coordinator(
        nodes,
        replication_factor=args.replication_factor,
        vnodes=args.vnodes,
        default_r=args.default_r,
        default_w=args.default_w,
    )
    CoordinatorHandler.coordinator = coordinator

    host, port = args.bind.split(":")
    server = ThreadingHTTPServer((host, int(port)), CoordinatorHandler)
    ssl_ctx = load_server_ssl_context()
    if ssl_ctx is not None:
        server.socket = ssl_ctx.wrap_socket(server.socket, server_side=True)
    scheme = "https" if ssl_ctx else "http"
    print(f"coordinator listening on {scheme}://{args.bind} (default R={args.default_r} W={args.default_w})")
    server.serve_forever()


if __name__ == "__main__":
    main()
