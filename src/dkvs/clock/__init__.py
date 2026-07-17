"""Clock package: Hybrid Logical Clock (HLC) for distributed causal ordering."""

from __future__ import annotations

from dkvs.clock.hlc import HybridLogicalClock, hlc_compare

__all__ = ["HybridLogicalClock", "hlc_compare"]
