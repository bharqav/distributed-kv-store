#!/usr/bin/env python3
"""Backward-compatible entrypoint wrapper for DKVS CLI Client."""

from __future__ import annotations

from dkvs.client.cli import run_cli

if __name__ == "__main__":
    run_cli()
