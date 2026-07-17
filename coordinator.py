#!/usr/bin/env python3
"""Backward-compatible entrypoint wrapper for DKVS Routing Coordinator."""

from __future__ import annotations

from dkvs.client.cli import run_coordinator

if __name__ == "__main__":
    run_coordinator()
