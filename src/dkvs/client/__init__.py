"""Client package: Python SDK (`DKVSClient`) and command-line interface (`dkvs-cli`)."""

from __future__ import annotations

from dkvs.client.cli import main as cli_main
from dkvs.client.sdk import DKVSClient

__all__ = ["DKVSClient", "cli_main"]
