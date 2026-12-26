"""Exception hierarchy for memory5d Core v1.1+."""

from __future__ import annotations

from pathlib import Path


class Memory5DError(Exception):
    """Base exception for all memory5d errors."""


class FirewallViolationError(Memory5DError):
    """Raised when the Memory Integrity Firewall blocks a write attempt."""


class AuthorizationError(Memory5DError):
    """Raised when an actor lacks authority for an operation (fail-closed)."""


class ImmutabilityError(Memory5DError):
    """Raised when an operation attempts to mutate or delete immutable history."""


class IdempotencyConflictError(Memory5DError):
    """Raised when an existing request_id is reused with a different payload."""


class StorageError(Memory5DError):
    """Raised on database, backup, integrity, or router lifecycle failures."""


class ValidationError(Memory5DError):
    """Raised when inputs violate schema, tag separation, or domain rules."""


class MigrationError(Memory5DError):
    """Base exception for forward-only database schema migration failures."""


class MigrationIntegrityError(MigrationError):
    """Raised on migration checksum mismatch or pre/post-flight integrity/FK failure."""


class PostCommitMigrationIntegrityError(MigrationIntegrityError):
    """Raised when post-COMMIT verification fails after a migration has already committed.

    Because SQLite COMMIT has already completed, automatic rollback is no longer
    possible and manual recovery from ``backup_path`` is required.
    """

    def __init__(
        self,
        message: str,
        *,
        backup_path: Path | None = None,
        committed: bool = True,
    ) -> None:
        super().__init__(message)
        self.backup_path = backup_path
        self.committed = committed


class UnsupportedSchemaVersionError(MigrationError):
    """Raised when opening a database whose schema_version is newer than supported."""
