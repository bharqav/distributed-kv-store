import unittest

from metrics_export import render_prometheus


class MetricsExportTests(unittest.TestCase):
    def test_render_includes_labels(self) -> None:
        text = render_prometheus(
            {"foo_total": 2},
            {"bar": 1.5},
            labels={"job": "dkvs"},
        )
        self.assertIn('foo_total{job="dkvs"} 2', text)
        self.assertIn('bar{job="dkvs"} 1.5', text)


if __name__ == "__main__":
    unittest.main()
