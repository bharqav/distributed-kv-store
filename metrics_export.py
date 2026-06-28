"""Minimal Prometheus text exposition (no external deps)."""


def render_prometheus(
    counters: dict[str, int | float],
    gauges: dict[str, int | float],
    labels: dict[str, str],
) -> str:
    """Build OpenMetrics-style lines with consistent labels on every series."""
    lb = ""
    if labels:
        parts = [f'{k}="{v}"' for k, v in sorted(labels.items())]
        lb = "{" + ",".join(parts) + "}"
    lines: list[str] = []
    for name, val in sorted(counters.items()):
        lines.append(f"# TYPE {name} counter")
        lines.append(f"{name}{lb} {int(val)}")
    for name, val in sorted(gauges.items()):
        lines.append(f"# TYPE {name} gauge")
        lines.append(f"{name}{lb} {float(val)}")
    return "\n".join(lines) + "\n"
