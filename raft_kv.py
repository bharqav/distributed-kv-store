#!/usr/bin/env python3
"""Backward-compatible entrypoint wrapper for DKVS Raft Storage Node."""

from __future__ import annotations

from dkvs.client.cli import run_node

if __name__ == "__main__":
    run_node()
