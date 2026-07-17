"""
Prometheus Metrics Exposition & Registration.

Implements thread-safe metrics registration and OpenMetrics / Prometheus text
rendering without relying on external dependencies (`prometheus_client`).
Keeping metrics lightweight and dependency-free ensures minimal overhead and
zero dependency conflicts while conforming to standard scraping endpoints (`/metrics/prometheus`).
"""

from __future__ import annotations

import threading
from collections import defaultdict
from typing import Any


def render_prometheus(
    counters: dict[str, int | float],
    gauges: dict[str, int | float],
    labels: dict[str, str] | None = None,
) -> str:
    """
    Render counters and gauges into OpenMetrics/Prometheus text format (version 0.0.4).

    Every series includes `# TYPE <name> <type>` headers and consistent label formatting.
    Sorts keys lexicographically to ensure deterministic output for scraping and testing.
    """
    label_str = ""
    if labels:
        parts = [f'{k}="{v}"' for k, v in sorted(labels.items())]
        label_str = "{" + ",".join(parts) + "}"

    lines: list[str] = []
    for name, val in sorted(counters.items()):
        lines.append(f"# TYPE {name} counter")
        lines.append(f"{name}{label_str} {int(val)}")
    for name, val in sorted(gauges.items()):
        lines.append(f"# TYPE {name} gauge")
        if isinstance(val, float):
            lines.append(f"{name}{label_str} {val:.6g}")
        else:
            lines.append(f"{name}{label_str} {int(val)}")
    return "\n".join(lines) + "\n" if lines else ""


class MetricsRegistry:
    """
    Thread-safe registry for atomic counter increments and gauge snapshots.
    Used by coordinator and storage nodes to track throughput, errors, and state.
    """

    def __init__(self, prefix: str = "dkvs", labels: dict[str, str] | None = None) -> None:
        self._lock = threading.Lock()
        self.prefix = prefix
        self.labels = labels or {}
        self._counters: dict[str, int] = defaultdict(int)
        self._gauges: dict[str, int | float] = {}

    def inc(self, name: str, value: int = 1) -> None:
        """Atomically increment a counter metric by `value`."""
        with self._lock:
            self._counters[name] += value

    def set_gauge(self, name: str, value: int | float) -> None:
        """Atomically set a gauge metric value."""
        with self._lock:
            self._gauges[name] = value

    def snapshot_counters(self) -> dict[str, int]:
        """Return a thread-safe copy of all counters."""
        with self._lock:
            return dict(self._counters)

    def snapshot_gauges(self) -> dict[str, int | float]:
        """Return a thread-safe copy of all gauges."""
        with self._lock:
            return dict(self._gauges)

    def prometheus_text(self) -> str:
        """Render all registered counters and gauges into Prometheus text format."""
        with self._lock:
            counters = {f"{self.prefix}_{k}_total": v for k, v in self._counters.items()}
            gauges = {f"{self.prefix}_{k}": v for k, v in self._gauges.items()}
            return render_prometheus(counters, gauges, self.labels)
