"""
Unit tests for quorum read merge resolution (``merge_read_results``).

Covers: HLC merge, LWW merge, tombstone merge, empty candidate sets,
partial quorum (some replicas returning non-200), and explain mode output.
"""

from __future__ import annotations

import unittest
from http import HTTPStatus
from typing import Any

from dkvs.routing.quorum import merge_read_results


def _ok(node: str, value: str, ts: int, hlc: tuple[int, int] | None = None) -> tuple[str, int, dict[str, Any]]:
    body: dict[str, Any] = {"value": value, "client_ts": ts}
    if hlc:
        body["hlc_pt"], body["hlc_l"] = hlc
    return (node, HTTPStatus.OK, body)


def _tombstone(node: str, ts: int, hlc: tuple[int, int] | None = None) -> tuple[str, int, dict[str, Any]]:
    body: dict[str, Any] = {"tombstone": True, "client_ts": ts}
    if hlc:
        body["hlc_pt"], body["hlc_l"] = hlc
    return (node, HTTPStatus.OK, body)


def _miss(node: str) -> tuple[str, int, dict[str, Any] | None]:
    return (node, HTTPStatus.NOT_FOUND, None)


def _err(node: str) -> tuple[str, int, None]:
    return (node, HTTPStatus.INTERNAL_SERVER_ERROR, None)


class TestMergeReadResultsLWW(unittest.TestCase):
    """Last-Write-Wins merge when no replica exposes HLC fields."""

    def test_single_replica(self) -> None:
        kind, body = merge_read_results([_ok("n1", "alice", ts=100)])
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "alice")

    def test_newer_ts_wins(self) -> None:
        results = [_ok("n1", "old", ts=50), _ok("n2", "new", ts=200)]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "new")
        self.assertEqual(body["winner_node"], "n2")
        self.assertEqual(body["merge_policy"], "lww_client_ts")

    def test_tie_broken_by_first_candidate_wins_iteration(self) -> None:
        """Equal timestamps: first candidate in results wins (stable iteration)."""
        results = [_ok("n1", "a", ts=100), _ok("n2", "b", ts=100)]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "a")

    def test_empty_results_returns_not_found(self) -> None:
        kind, body = merge_read_results([])
        self.assertEqual(kind, "not_found")

    def test_all_non_200_returns_not_found(self) -> None:
        results = [_miss("n1"), _err("n2"), _err("n3")]
        kind, _ = merge_read_results(results)
        self.assertEqual(kind, "not_found")

    def test_mix_of_ok_and_error_replicas(self) -> None:
        """Available replica should win even if peers are unreachable."""
        results = [_err("n1"), _ok("n2", "alive", ts=300), _err("n3")]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "alive")


class TestMergeReadResultsHLC(unittest.TestCase):
    """HLC-based merge when all responding replicas expose hlc_pt/hlc_l."""

    def test_higher_pt_wins_regardless_of_client_ts(self) -> None:
        results = [
            _ok("n1", "old", ts=9999, hlc=(1000, 0)),
            _ok("n2", "new", ts=1, hlc=(2000, 0)),
        ]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "new")
        self.assertEqual(body["merge_policy"], "hlc")

    def test_same_pt_higher_logical_wins(self) -> None:
        results = [
            _ok("n1", "first", ts=100, hlc=(1000, 1)),
            _ok("n2", "second", ts=100, hlc=(1000, 9)),
        ]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "second")

    def test_mixed_hlc_and_no_hlc_falls_back_to_lww(self) -> None:
        """If any replica lacks HLC fields, fall back to LWW."""
        results = [
            _ok("n1", "hlc_node", ts=10, hlc=(9999, 0)),
            _ok("n2", "lww_node", ts=999),  # no hlc
        ]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["merge_policy"], "lww_client_ts")
        self.assertEqual(body["value"], "lww_node")  # higher client_ts wins


class TestMergeReadResultsTombstones(unittest.TestCase):
    def test_tombstone_returns_not_found(self) -> None:
        kind, body = merge_read_results([_tombstone("n1", ts=100)])
        self.assertEqual(kind, "not_found")
        self.assertEqual(body.get("reason"), "tombstone")

    def test_newer_value_beats_older_tombstone(self) -> None:
        results = [_tombstone("n1", ts=50), _ok("n2", "revived", ts=200)]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(body["value"], "revived")

    def test_newer_tombstone_beats_older_value(self) -> None:
        results = [_ok("n1", "old_value", ts=50), _tombstone("n2", ts=200)]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "not_found")
        self.assertEqual(body.get("reason"), "tombstone")

    def test_tombstone_with_hlc_wins_over_older_hlc_value(self) -> None:
        results = [
            _ok("n1", "stale", ts=1, hlc=(500, 0)),
            _tombstone("n2", ts=1, hlc=(1000, 0)),
        ]
        kind, body = merge_read_results(results)
        self.assertEqual(kind, "not_found")
        self.assertEqual(body.get("reason"), "tombstone")


class TestMergeReadResultsExplain(unittest.TestCase):
    def test_explain_mode_includes_trace(self) -> None:
        results = [_ok("n1", "v", ts=100), _err("n2")]
        kind, body = merge_read_results(results, explain=True)
        self.assertEqual(kind, "ok")
        explain = body.get("explain")
        self.assertIsNotNone(explain)
        trace = explain.get("trace", [])
        self.assertEqual(len(trace), 2)
        nodes_in_trace = {t["node"] for t in trace}
        self.assertIn("n1", nodes_in_trace)
        self.assertIn("n2", nodes_in_trace)

    def test_explain_marks_winner(self) -> None:
        results = [_ok("n1", "old", ts=10), _ok("n2", "new", ts=999)]
        _, body = merge_read_results(results, explain=True)
        trace = body["explain"]["trace"]
        winner_nodes = [t["node"] for t in trace if t.get("winner")]
        self.assertEqual(winner_nodes, ["n2"])

    def test_explain_empty_results(self) -> None:
        kind, body = merge_read_results([], explain=True)
        self.assertEqual(kind, "not_found")
        explain = body.get("explain")
        self.assertIsNotNone(explain)
        self.assertIsNone(explain.get("winner"))


if __name__ == "__main__":
    unittest.main()
