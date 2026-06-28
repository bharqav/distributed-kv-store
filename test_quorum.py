import unittest
from http import HTTPStatus

from coordinator import merge_read_results


class QuorumMergeTests(unittest.TestCase):
    def test_merge_prefers_higher_ts_value(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "old", "client_ts": 1}),
            ("b", HTTPStatus.OK, {"value": "new", "client_ts": 5}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "new")
        self.assertEqual(payload["client_ts"], 5)

    def test_merge_tombstone_wins_if_newer(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "x", "client_ts": 1}),
            ("b", HTTPStatus.OK, {"tombstone": True, "client_ts": 10}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "not_found")
        self.assertEqual(payload.get("reason"), "tombstone")

    def test_merge_ignores_non_200(self) -> None:
        results = [
            ("a", HTTPStatus.NOT_FOUND, {"error": "key_not_found"}),
            ("b", HTTPStatus.OK, {"value": "only", "client_ts": 3}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "only")

    def test_merge_hlc_overrides_lower_client_ts(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "high_ts", "client_ts": 100, "hlc_pt": 10, "hlc_l": 0}),
            ("b", HTTPStatus.OK, {"value": "wins_via_hlc", "client_ts": 1, "hlc_pt": 20, "hlc_l": 0}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "wins_via_hlc")
        self.assertEqual(payload["merge_policy"], "hlc")

    def test_merge_mixed_hlc_falls_back_to_lww(self) -> None:
        results = [
            ("a", HTTPStatus.OK, {"value": "a", "client_ts": 1, "hlc_pt": 999, "hlc_l": 0}),
            ("b", HTTPStatus.OK, {"value": "b", "client_ts": 50}),
        ]
        kind, payload = merge_read_results(results)
        self.assertEqual(kind, "ok")
        self.assertEqual(payload["value"], "b")
        self.assertEqual(payload["merge_policy"], "lww_client_ts")

    def test_explain_includes_trace(self) -> None:
        results = [
            ("n1", HTTPStatus.OK, {"value": "x", "client_ts": 5}),
        ]
        kind, payload = merge_read_results(results, explain=True)
        self.assertEqual(kind, "ok")
        self.assertIn("explain", payload)
        self.assertEqual(payload["explain"]["merge_policy"], "lww_client_ts")
        self.assertEqual(payload["explain"]["winner"], "n1")


if __name__ == "__main__":
    unittest.main()
