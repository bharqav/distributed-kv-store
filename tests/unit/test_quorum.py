"""Table-driven unit tests for quorum merging and explainable traces."""

from __future__ import annotations

import unittest
from http import HTTPStatus

from dkvs.routing.quorum import merge_read_results


class QuorumMergeTests(unittest.TestCase):
    def test_table_driven_quorum_merging(self) -> None:
        cases = [
            # LWW on physical client_ts when HLC absent
            (
                "lww_client_ts",
                [
                    ("n1", HTTPStatus.OK, {"value": "old", "client_ts": 100}),
                    ("n2", HTTPStatus.OK, {"value": "new", "client_ts": 200}),
                ],
                "ok",
                "new",
                200,
            ),
            # Tombstone wins if newer client_ts
            (
                "tombstone_wins",
                [
                    ("n1", HTTPStatus.OK, {"value": "val", "client_ts": 100}),
                    ("n2", HTTPStatus.OK, {"tombstone": True, "client_ts": 150}),
                ],
                "not_found",
                None,
                150,
            ),
            # HLC overrides lower client_ts when both nodes provide HLC
            (
                "hlc_overrides_client_ts",
                [
                    ("n1", HTTPStatus.OK, {"value": "hlc_high", "client_ts": 50, "hlc_pt": 1000, "hlc_l": 2}),
                    ("n2", HTTPStatus.OK, {"value": "hlc_low", "client_ts": 999, "hlc_pt": 1000, "hlc_l": 1}),
                ],
                "ok",
                "hlc_high",
                50,
            ),
            # Non-200 responses ignored
            (
                "ignore_non_200",
                [
                    ("n1", HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "crash"}),
                    ("n2", HTTPStatus.OK, {"value": "alive", "client_ts": 10}),
                ],
                "ok",
                "alive",
                10,
            ),
        ]
        for name, inputs, exp_status, exp_val, exp_ts in cases:
            with self.subTest(case=name):
                status, out = merge_read_results(inputs, explain=True)
                self.assertEqual(status, exp_status)
                self.assertEqual(out.get("value"), exp_val)
                self.assertEqual(out.get("client_ts"), exp_ts)
                expected_winner = out["winner_node"] if status == "ok" else out.get("winner_node")
                self.assertEqual(out["explain"]["winner"], expected_winner)


if __name__ == "__main__":
    unittest.main()
