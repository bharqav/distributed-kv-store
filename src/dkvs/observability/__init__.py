"""Observability package: structured logging and Prometheus metrics exposition."""

from __future__ import annotations

from dkvs.observability.logging import setup_logging
from dkvs.observability.metrics import MetricsRegistry, render_prometheus

__all__ = ["MetricsRegistry", "render_prometheus", "setup_logging"]
