"""
DKVS Exception Hierarchy.

Defines explicit, structured exceptions for distributed key-value store operations,
including consensus errors, quorum routing failures, and configuration errors.
Using specific exception types avoids generic RuntimeError handling and allows
callers to cleanly differentiate retryable transient errors (like election in progress)
from fatal errors or client errors.
"""

from __future__ import annotations


class DKVSError(Exception):
    """Base class for all DKVS domain exceptions."""


class ConfigurationError(DKVSError):
    """Raised when cluster or node configuration parameters are invalid."""


class StorageError(DKVSError):
    """Raised when disk persistence, WAL append, or state machine execution fails."""


class ConsensusError(DKVSError):
    """Base class for errors during Raft consensus operations."""


class NotLeaderError(ConsensusError):
    """
    Raised when a write request is sent to a follower node.
    Contains the known leader ID and address if available, enabling client redirect.
    """

    def __init__(
        self,
        message: str = "node is not the current Raft leader",
        leader_id: str | None = None,
        leader_address: str | None = None,
    ) -> None:
        super().__init__(message)
        self.leader_id = leader_id
        self.leader_address = leader_address


class ReplicationError(ConsensusError):
    """Raised when a leader fails to replicate a log entry to a quorum of peers."""


class QuorumNotMetError(DKVSError):
    """
    Raised when the coordinator cannot satisfy the requested read (R) or write (W)
    quorum across the responsible shard replicas.
    """

    def __init__(
        self,
        operation: str,
        required: int,
        acknowledged: int,
        owners: list[str],
    ) -> None:
        message = (
            f"{operation.upper()} quorum not met: required={required}, "
            f"acknowledged={acknowledged}, owners={owners}"
        )
        super().__init__(message)
        self.operation = operation
        self.required = required
        self.acknowledged = acknowledged
        self.owners = owners


class KeyNotFoundError(DKVSError):
    """Raised when a key does not exist or has been deleted (tombstone)."""
