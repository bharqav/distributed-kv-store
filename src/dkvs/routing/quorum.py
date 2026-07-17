"""
Quorum Read Merge Resolution (`merge_read_results`).

Why Quorum Merging?
In a Dynamo-style or hybrid quorum storage system (`N` replicas, read quorum `R`, write quorum `W`),
overlap is guaranteed whenever `R + W > N`. When reading from `R` replicas, different nodes
may hold divergent versions due to network partitions or asynchronous replication lags.

`merge_read_results` reconciles responses across `R` replicas:
1. If every responding candidate exposes Hybrid Logical Clock (`hlc_pt`, `hlc_l`), merging uses `hlc_compare`
   to pick the causally latest version.
2. Otherwise, falls back to Last-Write-Wins on physical `client_ts`.
3. If the winning candidate is a delete tombstone, returns `not_found` with reason `tombstone`.
4. If `explain=1` is requested, generates a comprehensive audit trace showing every replica's
   contribution and why the winner was selected.
"""

from __future__ import annotations

from http import HTTPStatus
from typing import Any

from dkvs.clock.hlc import hlc_compare


def merge_read_results(
    results: list[tuple[str, int, dict[str, Any] | None]],
    *,
    explain: bool = False,
) -> tuple[str, dict[str, Any]]:
    """
    Merge multiple replica responses (`node_id`, `http_status`, `body`).
    Returns a tuple `(status_kind, merged_payload)` where `status_kind` is `"ok"` or `"not_found"`.
    """
    trace: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []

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

        ts = int(body.get("client_ts", 0))
        if body.get("tombstone"):
            cand = {
                "node": node_id,
                "kind": "tombstone",
                "client_ts": ts,
                "hlc": hlc,
            }
        elif "value" in body:
            cand = {
                "node": node_id,
                "kind": "value",
                "value": body["value"],
                "client_ts": ts,
                "hlc": hlc,
            }
        else:
            if explain:
                trace.append(
                    {
                        "node": node_id,
                        "http_status": status,
                        "included": False,
                        "reason": "no_mergeable_fields",
                    }
                )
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
        out: dict[str, Any] = {}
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

    extras: dict[str, Any] = {
        "merge_policy": merge_policy,
        "winner_node": best["node"],
    }
    if explain:
        extras["explain"] = {
            "trace": trace,
            "merge_policy": merge_policy,
            "winner": best["node"],
            "policy_note": (
                "HLC used because every replica returned hlc_pt/hlc_l (enable DKVS_HLC=1 on nodes)."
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
