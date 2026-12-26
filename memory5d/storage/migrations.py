"""Forward-only, fail-safe SQLite schema migration engine (1.0.0 -> 1.1.0+).

Baseline Checksum Semantics:
    ``BASELINE_1_0_0_MIGRATION`` carries a deterministic SHA-256 checksum bound to
    the exact frozen ``v1.0.0-core-baseline`` ``schema.sql`` definition (normalized
    to LF newlines) plus canonical baseline manifest metadata.
    - What it proves: canonical identity of the frozen Core v1.0.0 schema definition
      recorded as the baseline anchor inside ``schema_migrations``.
    - What it does NOT prove: it does not retroactively guarantee that an unhashed
      pre-existing 1.0.0 database file was never externally altered prior to
      upgrading to 1.1.0.

Locking & Backup Consistency Protocol:
    To avoid holding SQLite write locks during potentially lengthy online backup I/O
    while preventing stale pre-migration backups:
    1. Record ``PRAGMA data_version`` and live ``schema_version`` on the open
       connection immediately before calling ``backup_database()``.
    2. Take a standalone online WAL backup via ``sqlite3.Connection.backup()``
       (using a ``mode=ro`` read connection so concurrent writers are not blocked).
    3. Acquire ``BEGIN EXCLUSIVE`` and immediately re-read ``PRAGMA data_version``
       and live ``schema_version``.
    4. If another connection committed any write between Step 1 and Step 3,
       ``PRAGMA data_version`` (or ``schema_version``) will have changed: ``ROLLBACK``,
       remove the stale backup, and retry up to ``max_backup_attempts`` (default 3).
    5. Inside ``BEGIN EXCLUSIVE``, rebuild ``pending_chain`` from ``live_version``,
       execute all pending statements + optional Python ``step`` callables, run
       pre-COMMIT ``PRAGMA foreign_key_check`` and full ledger completeness/checksum
       verification, and only then execute ``COMMIT``.
    6. After ``COMMIT``, run post-COMMIT ``PRAGMA integrity_check``,
       ``PRAGMA foreign_key_check``, and ledger verification. Any post-COMMIT failure
       preserves ``backup_path`` and raises ``PostCommitMigrationIntegrityError``
       explicitly stating that ``COMMIT`` already completed and manual recovery from
       ``backup_path`` is required.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import inspect
import json
from pathlib import Path
import re
import sqlite3
import textwrap
import time

from memory5d.exceptions import (
    MigrationError,
    MigrationIntegrityError,
    PostCommitMigrationIntegrityError,
    StorageError,
    UnsupportedSchemaVersionError,
)

BASELINE_SCHEMA_VERSION = "1.0.0"
CURRENT_SCHEMA_VERSION = "1.3.1"
BASELINE_TAG = "v1.0.0-core-baseline"

# Exact SHA-256 of normalized (LF, stripped) v1.0.0-core-baseline:memory5d/storage/schema.sql
FROZEN_V1_0_0_SCHEMA_SHA256 = (
    "e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d"
)

_SCHEMA_MIGRATIONS_1_1_0_SQL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version      TEXT PRIMARY KEY,
    description  TEXT NOT NULL,
    checksum     TEXT NOT NULL,
    applied_at   TEXT NOT NULL,
    execution_ms INTEGER NOT NULL CHECK (execution_ms >= 0),
    status       TEXT NOT NULL CHECK (status = 'applied')
);

CREATE TRIGGER IF NOT EXISTS trg_schema_migrations_no_update
BEFORE UPDATE ON schema_migrations
BEGIN
    SELECT RAISE(ABORT, 'schema_migrations is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_schema_migrations_no_delete
BEFORE DELETE ON schema_migrations
BEGIN
    SELECT RAISE(ABORT, 'schema_migrations is an append-only ledger and cannot be deleted');
END;
""".strip()

_AIR_EDGES_1_2_0_SQL = """
CREATE TABLE IF NOT EXISTS air_edges (
    edge_id             TEXT PRIMARY KEY,
    src_earth_id        TEXT REFERENCES earth(memory_id),
    src_water_id        TEXT REFERENCES water(event_id),
    dst_earth_id        TEXT REFERENCES earth(memory_id),
    dst_water_id        TEXT REFERENCES water(event_id),
    edge_type           TEXT NOT NULL CHECK (
                            edge_type IN ('causes', 'fixes', 'corrects', 'contradicts', 'supports', 'relates_to')
                        ),
    rationale           TEXT NOT NULL,
    confidence          REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    verification_status TEXT NOT NULL CHECK (
                            verification_status IN ('unverified', 'verified', 'disputed', 'rejected')
                        ),
    provenance_id       TEXT NOT NULL REFERENCES provenance(provenance_id),
    approval_id         TEXT REFERENCES approvals(approval_id),
    is_deleted          INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    CHECK ((src_earth_id IS NOT NULL) + (src_water_id IS NOT NULL) = 1),
    CHECK ((dst_earth_id IS NOT NULL) + (dst_water_id IS NOT NULL) = 1),
    CHECK (src_earth_id IS NULL OR length(src_earth_id) > 0),
    CHECK (src_water_id IS NULL OR length(src_water_id) > 0),
    CHECK (dst_earth_id IS NULL OR length(dst_earth_id) > 0),
    CHECK (dst_water_id IS NULL OR length(dst_water_id) > 0),
    CHECK (
        NOT (src_earth_id IS NOT NULL AND src_earth_id = dst_earth_id)
        AND NOT (src_water_id IS NOT NULL AND src_water_id = dst_water_id)
    ),
    CHECK (verification_status != 'verified' OR approval_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_air_src_earth
    ON air_edges(src_earth_id, is_deleted)
    WHERE src_earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_src_water
    ON air_edges(src_water_id, is_deleted)
    WHERE src_water_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_dst_earth
    ON air_edges(dst_earth_id, is_deleted)
    WHERE dst_earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_dst_water
    ON air_edges(dst_water_id, is_deleted)
    WHERE dst_water_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_air_edges_unique_active
    ON air_edges (
        COALESCE(src_earth_id, ''),
        COALESCE(src_water_id, ''),
        COALESCE(dst_earth_id, ''),
        COALESCE(dst_water_id, ''),
        edge_type
    )
    WHERE is_deleted = 0;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_no_delete
BEFORE DELETE ON air_edges
BEGIN
    SELECT RAISE(ABORT, 'air_edges records cannot be hard-deleted; use soft-delete');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_immutable_fields
BEFORE UPDATE ON air_edges
WHEN
    NEW.edge_id       IS NOT OLD.edge_id OR
    NEW.src_earth_id  IS NOT OLD.src_earth_id OR
    NEW.src_water_id  IS NOT OLD.src_water_id OR
    NEW.dst_earth_id  IS NOT OLD.dst_earth_id OR
    NEW.dst_water_id  IS NOT OLD.dst_water_id OR
    NEW.edge_type     IS NOT OLD.edge_type OR
    NEW.rationale     IS NOT OLD.rationale OR
    NEW.provenance_id IS NOT OLD.provenance_id OR
    NEW.created_at    IS NOT OLD.created_at OR
    (OLD.approval_id IS NOT NULL AND NEW.approval_id IS NOT OLD.approval_id) OR
    (OLD.is_deleted = 1 AND NEW.is_deleted != 1)
BEGIN
    SELECT RAISE(ABORT, 'air_edges immutable columns, write-once approval_id, and write-once is_deleted cannot be altered');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_approval_binding_insert
BEFORE INSERT ON air_edges
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'air_edges'
      AND target_id = NEW.edge_id
)
BEGIN
    SELECT RAISE(ABORT, 'air_edges approval_id must reference an approved approvals row targeting this edge_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_approval_binding_update
BEFORE UPDATE ON air_edges
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'air_edges'
      AND target_id = NEW.edge_id
)
BEGIN
    SELECT RAISE(ABORT, 'air_edges approval_id must reference an approved approvals row targeting this edge_id');
END;
""".strip()

_FIFTH_DIM_1_3_0_SQL = """
CREATE TABLE IF NOT EXISTS memory_suppressions (
    suppression_id     TEXT PRIMARY KEY,
    earth_id           TEXT REFERENCES earth(memory_id),
    water_id           TEXT REFERENCES water(event_id),
    air_edge_id        TEXT REFERENCES air_edges(edge_id),
    is_active          INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    reason             TEXT NOT NULL,
    actor_id           TEXT NOT NULL,
    provenance_id      TEXT NOT NULL REFERENCES provenance(provenance_id),
    approval_id        TEXT REFERENCES approvals(approval_id),
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    lifted_at          TEXT,
    lifted_by          TEXT,
    lifted_approval_id TEXT REFERENCES approvals(approval_id),
    lifted_reason      TEXT,
    CHECK ((earth_id IS NOT NULL) + (water_id IS NOT NULL) + (air_edge_id IS NOT NULL) = 1),
    CHECK (earth_id IS NULL OR length(earth_id) > 0),
    CHECK (water_id IS NULL OR length(water_id) > 0),
    CHECK (air_edge_id IS NULL OR length(air_edge_id) > 0),
    CHECK (earth_id IS NULL OR approval_id IS NOT NULL),
    CHECK (earth_id IS NULL OR is_active = 1 OR lifted_approval_id IS NOT NULL),
    CHECK ((is_active = 1 AND lifted_at IS NULL) OR (is_active = 0 AND lifted_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_suppressions_unique_active
    ON memory_suppressions (
        COALESCE(earth_id, ''),
        COALESCE(water_id, ''),
        COALESCE(air_edge_id, '')
    )
    WHERE is_active = 1;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_earth
    ON memory_suppressions(earth_id)
    WHERE is_active = 1 AND earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_water
    ON memory_suppressions(water_id)
    WHERE is_active = 1 AND water_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_air
    ON memory_suppressions(air_edge_id)
    WHERE is_active = 1 AND air_edge_id IS NOT NULL;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_no_delete
BEFORE DELETE ON memory_suppressions
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions records cannot be hard-deleted; lift suppression instead');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_immutable_fields
BEFORE UPDATE ON memory_suppressions
WHEN
    NEW.suppression_id IS NOT OLD.suppression_id OR
    NEW.earth_id       IS NOT OLD.earth_id OR
    NEW.water_id       IS NOT OLD.water_id OR
    NEW.air_edge_id    IS NOT OLD.air_edge_id OR
    NEW.reason         IS NOT OLD.reason OR
    NEW.actor_id       IS NOT OLD.actor_id OR
    NEW.provenance_id  IS NOT OLD.provenance_id OR
    NEW.approval_id    IS NOT OLD.approval_id OR
    NEW.created_at     IS NOT OLD.created_at OR
    (OLD.is_active = 0 AND NEW.is_active != 0) OR
    (OLD.lifted_at IS NOT NULL AND NEW.lifted_at IS NOT OLD.lifted_at) OR
    (OLD.lifted_by IS NOT NULL AND NEW.lifted_by IS NOT OLD.lifted_by) OR
    (OLD.lifted_approval_id IS NOT NULL AND NEW.lifted_approval_id IS NOT OLD.lifted_approval_id) OR
    (OLD.lifted_reason IS NOT NULL AND NEW.lifted_reason IS NOT OLD.lifted_reason)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions immutable fields and write-once lift/is_active semantics cannot be altered');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_verified_air_insert
BEFORE INSERT ON memory_suppressions
WHEN NEW.air_edge_id IS NOT NULL
  AND NEW.approval_id IS NULL
  AND EXISTS (
      SELECT 1 FROM air_edges
      WHERE edge_id = NEW.air_edge_id
        AND verification_status = 'verified'
  )
BEGIN
    SELECT RAISE(ABORT, 'suppressing a verified air_edge requires a non-NULL approval_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_verified_air_lift
BEFORE UPDATE ON memory_suppressions
WHEN NEW.air_edge_id IS NOT NULL
  AND NEW.is_active = 0
  AND NEW.lifted_approval_id IS NULL
  AND EXISTS (
      SELECT 1 FROM air_edges
      WHERE edge_id = NEW.air_edge_id
        AND verification_status = 'verified'
  )
BEGIN
    SELECT RAISE(ABORT, 'lifting a suppression on a verified air_edge requires a non-NULL lifted_approval_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_approval_binding_insert
BEFORE INSERT ON memory_suppressions
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'memory_suppressions'
      AND target_id = NEW.suppression_id
)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions approval_id must reference an approved approvals row targeting this suppression_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_approval_binding_update
BEFORE UPDATE ON memory_suppressions
WHEN NEW.lifted_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.lifted_approval_id
      AND decision = 'approved'
      AND target_table = 'memory_suppressions'
      AND target_id = NEW.suppression_id
)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions lifted_approval_id must reference an approved approvals row targeting this suppression_id');
END;

CREATE TABLE IF NOT EXISTS governance_proposals (
    proposal_id           TEXT PRIMARY KEY,
    proposal_type         TEXT NOT NULL CHECK (
                              proposal_type IN (
                                  'promote_to_earth',
                                  'supersede_earth',
                                  'suppress_memory',
                                  'unsuppress_memory',
                                  'retire_memory',
                                  'verify_air_edge',
                                  'flag_contradiction'
                              )
                          ),
    dedup_hash            TEXT NOT NULL,
    topic_key             TEXT,
    target_dimension      TEXT NOT NULL CHECK (target_dimension IN ('earth', 'water', 'air')),
    target_id             TEXT NOT NULL CHECK (length(target_id) > 0),
    evidence_ids_json     TEXT NOT NULL,
    proposed_payload_json TEXT NOT NULL,
    confidence            REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    priority              INTEGER NOT NULL DEFAULT 50 CHECK (priority >= 0 AND priority <= 100),
    status                TEXT NOT NULL DEFAULT 'pending' CHECK (
                              status IN ('pending', 'approved', 'rejected', 'expired', 'superseded')
                          ),
    proposer_id           TEXT NOT NULL,
    proposer_role         TEXT NOT NULL,
    provenance_id         TEXT NOT NULL REFERENCES provenance(provenance_id),
    decision_approval_id  TEXT REFERENCES approvals(approval_id),
    decision_reason       TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL,
    decided_at            TEXT,
    CHECK (
        (proposal_type = 'promote_to_earth' AND target_dimension = 'water')
        OR (proposal_type = 'supersede_earth' AND target_dimension = 'earth')
        OR (proposal_type = 'verify_air_edge' AND target_dimension = 'air')
        OR (proposal_type IN ('suppress_memory', 'unsuppress_memory', 'retire_memory', 'flag_contradiction')
            AND target_dimension IN ('earth', 'water', 'air'))
    ),
    CHECK (status NOT IN ('approved', 'rejected') OR decision_approval_id IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_proposals_unique_pending_dedup
    ON governance_proposals(dedup_hash)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_proposals_pending_priority
    ON governance_proposals(status, priority DESC, created_at ASC);

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_no_delete
BEFORE DELETE ON governance_proposals
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals records cannot be hard-deleted');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_immutable_fields
BEFORE UPDATE ON governance_proposals
WHEN
    NEW.proposal_id           IS NOT OLD.proposal_id OR
    NEW.proposal_type         IS NOT OLD.proposal_type OR
    NEW.dedup_hash            IS NOT OLD.dedup_hash OR
    NEW.topic_key             IS NOT OLD.topic_key OR
    NEW.target_dimension      IS NOT OLD.target_dimension OR
    NEW.target_id             IS NOT OLD.target_id OR
    NEW.evidence_ids_json     IS NOT OLD.evidence_ids_json OR
    NEW.proposed_payload_json IS NOT OLD.proposed_payload_json OR
    NEW.confidence            IS NOT OLD.confidence OR
    NEW.priority              IS NOT OLD.priority OR
    NEW.proposer_id           IS NOT OLD.proposer_id OR
    NEW.proposer_role         IS NOT OLD.proposer_role OR
    NEW.provenance_id         IS NOT OLD.provenance_id OR
    NEW.created_at            IS NOT OLD.created_at OR
    (OLD.status != 'pending') OR
    (OLD.decision_approval_id IS NOT NULL AND NEW.decision_approval_id IS NOT OLD.decision_approval_id) OR
    (OLD.decided_at IS NOT NULL AND NEW.decided_at IS NOT OLD.decided_at)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals immutable fields cannot be modified and resolved proposals are terminal');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_approval_binding_insert
BEFORE INSERT ON governance_proposals
WHEN NEW.decision_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.decision_approval_id
      AND target_table = 'governance_proposals'
      AND target_id = NEW.proposal_id
      AND decision = NEW.status
)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals decision_approval_id must reference a matching approvals row targeting this proposal_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_approval_binding_update
BEFORE UPDATE ON governance_proposals
WHEN NEW.decision_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.decision_approval_id
      AND target_table = 'governance_proposals'
      AND target_id = NEW.proposal_id
      AND decision = NEW.status
)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals decision_approval_id must reference a matching approvals row targeting this proposal_id');
END;
""".strip()

_VOID_CURSOR_INDEXES_1_3_1_SQL = """
CREATE INDEX IF NOT EXISTS idx_water_active_timestamp
    ON water(timestamp ASC, event_id ASC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_earth_active_created_at
    ON earth(created_at ASC, memory_id ASC)
    WHERE superseded_by IS NULL AND is_deleted = 0;
""".strip()


_SEMVER_RE = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")

_FTS5_VIRTUAL_TABLE_RE = re.compile(
    r"^CREATE\s+VIRTUAL\s+TABLE\s+(?:\"[^\"]+\"|`[^`]+`|\[[^\]]+\]|\w+)\s+USING\s+fts5\s*\(",
    flags=re.IGNORECASE,
)

EXPECTED_1_1_0_FTS5_TABLES: frozenset[str] = frozenset(
    {
        "earth_fts",
        "water_fts",
    }
)

EXPECTED_1_1_0_TABLES: frozenset[str] = frozenset(
    {
        "provenance",
        "approvals",
        "earth",
        "water",
        "write_requests",
        "fire_retrieval_log",
        "fire_retrieval_items",
        "audit_events",
        "system_meta",
        "schema_migrations",
        "earth_fts",
        "water_fts",
    }
)

EXPECTED_1_1_0_INDEXES: frozenset[str] = frozenset(
    {
        "idx_approvals_target",
        "idx_earth_topic_key",
        "idx_earth_logical_memory_id",
        "idx_earth_active_lookup",
        "idx_water_source_agent",
        "idx_water_session_id",
        "idx_water_status",
        "idx_audit_events_type",
        "idx_audit_events_target",
    }
)

EXPECTED_1_1_0_TRIGGERS: frozenset[str] = frozenset(
    {
        "trg_earth_fts_after_insert",
        "trg_water_fts_after_insert",
        "trg_water_fts_after_update",
        "trg_earth_no_delete",
        "trg_earth_immutable_fields",
        "trg_water_no_delete",
        "trg_provenance_no_update",
        "trg_provenance_no_delete",
        "trg_approvals_no_update",
        "trg_approvals_no_delete",
        "trg_audit_events_no_update",
        "trg_audit_events_no_delete",
        "trg_write_requests_no_update",
        "trg_write_requests_no_delete",
        "trg_fire_retrieval_log_no_update",
        "trg_fire_retrieval_log_no_delete",
        "trg_fire_retrieval_items_no_update",
        "trg_fire_retrieval_items_no_delete",
        "trg_schema_migrations_no_update",
        "trg_schema_migrations_no_delete",
    }
)

EXPECTED_1_2_0_FTS5_TABLES: frozenset[str] = EXPECTED_1_1_0_FTS5_TABLES

EXPECTED_1_2_0_TABLES: frozenset[str] = EXPECTED_1_1_0_TABLES | frozenset({"air_edges"})

EXPECTED_1_2_0_INDEXES: frozenset[str] = EXPECTED_1_1_0_INDEXES | frozenset(
    {
        "idx_air_src_earth",
        "idx_air_src_water",
        "idx_air_dst_earth",
        "idx_air_dst_water",
        "idx_air_edges_unique_active",
    }
)

EXPECTED_1_2_0_EXPRESSION_INDEXES: frozenset[str] = frozenset(
    {
        "idx_air_edges_unique_active",
    }
)

EXPECTED_1_2_0_TRIGGERS: frozenset[str] = EXPECTED_1_1_0_TRIGGERS | frozenset(
    {
        "trg_air_edges_no_delete",
        "trg_air_edges_immutable_fields",
        "trg_air_edges_approval_binding_insert",
        "trg_air_edges_approval_binding_update",
    }
)

EXPECTED_1_3_0_FTS5_TABLES: frozenset[str] = EXPECTED_1_2_0_FTS5_TABLES

EXPECTED_1_3_0_TABLES: frozenset[str] = EXPECTED_1_2_0_TABLES | frozenset(
    {
        "memory_suppressions",
        "governance_proposals",
    }
)

EXPECTED_1_3_0_INDEXES: frozenset[str] = EXPECTED_1_2_0_INDEXES | frozenset(
    {
        "idx_suppressions_unique_active",
        "idx_suppressions_active_earth",
        "idx_suppressions_active_water",
        "idx_suppressions_active_air",
        "idx_proposals_unique_pending_dedup",
        "idx_proposals_pending_priority",
    }
)

EXPECTED_1_3_0_EXPRESSION_INDEXES: frozenset[str] = (
    EXPECTED_1_2_0_EXPRESSION_INDEXES
    | frozenset({"idx_suppressions_unique_active"})
)

EXPECTED_1_3_0_TRIGGERS: frozenset[str] = EXPECTED_1_2_0_TRIGGERS | frozenset(
    {
        "trg_memory_suppressions_no_delete",
        "trg_memory_suppressions_immutable_fields",
        "trg_memory_suppressions_verified_air_insert",
        "trg_memory_suppressions_verified_air_lift",
        "trg_memory_suppressions_approval_binding_insert",
        "trg_memory_suppressions_approval_binding_update",
        "trg_governance_proposals_no_delete",
        "trg_governance_proposals_immutable_fields",
        "trg_governance_proposals_approval_binding_insert",
        "trg_governance_proposals_approval_binding_update",
    }
)

EXPECTED_1_3_1_FTS5_TABLES: frozenset[str] = EXPECTED_1_3_0_FTS5_TABLES
EXPECTED_1_3_1_TABLES: frozenset[str] = EXPECTED_1_3_0_TABLES
EXPECTED_1_3_1_INDEXES: frozenset[str] = EXPECTED_1_3_0_INDEXES | frozenset(
    {
        "idx_water_active_timestamp",
        "idx_earth_active_created_at",
    }
)
EXPECTED_1_3_1_EXPRESSION_INDEXES: frozenset[str] = EXPECTED_1_3_0_EXPRESSION_INDEXES
EXPECTED_1_3_1_TRIGGERS: frozenset[str] = EXPECTED_1_3_0_TRIGGERS


def parse_semver(version: str) -> tuple[int, int, int]:
    """Parse a strict MAJOR.MINOR.PATCH version string into a comparable 3-tuple.

    Rejects leading zeroes (e.g. ``01.0.0``), signs (``+1.0.0``, ``1.0.-1``),
    whitespace padding (`` 1.0.0 ``), and non-3-component strings.
    """
    if not isinstance(version, str):
        raise MigrationError(f"Schema version must be a string, got {type(version).__name__}")
    match = _SEMVER_RE.fullmatch(version)
    if match is None:
        raise MigrationError(
            f"Invalid semantic schema version {version!r}; "
            "expected strict MAJOR.MINOR.PATCH without leading zeroes, signs, or whitespace"
        )
    return int(match.group(1)), int(match.group(2)), int(match.group(3))


def _compute_step_digest(
    step: Callable[[sqlite3.Connection], None] | None,
    step_signature: str | None = None,
) -> str | None:
    """Return a deterministic SHA-256 digest representing a Migration's Python step.

    Contract:
    - When ``step_signature`` is supplied, it serves as an explicit, version-controlled
      identity declaration and is intentionally hashed *instead* of raw callable source.
    - Source-based hashing (``inspect.getsource``) is a convenience fallback only and
      cannot detect changes in external globals, module constants, or closure variables;
      critical future data migrations MUST declare an explicit ``step_signature`` with
      corresponding tests.
    """
    if step is None and step_signature is None:
        return None
    if step_signature is not None:
        normalized_sig = step_signature.replace("\r\n", "\n").strip()
        return hashlib.sha256(normalized_sig.encode("utf-8")).hexdigest()
    assert step is not None
    try:
        src = textwrap.dedent(inspect.getsource(step)).replace("\r\n", "\n").strip()
        return hashlib.sha256(src.encode("utf-8")).hexdigest()
    except (OSError, TypeError):
        # Fallback for dynamically generated callables lacking source files
        code = getattr(step, "__code__", None)
        fallback_payload = {
            "module": getattr(step, "__module__", ""),
            "qualname": getattr(step, "__qualname__", repr(step)),
            "co_code_hex": code.co_code.hex() if code is not None else "",
            "co_consts": repr(code.co_consts) if code is not None else "",
            "co_varnames": list(code.co_varnames) if code is not None else [],
        }
        canonical = json.dumps(fallback_payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_baseline_checksum(
    *,
    version: str = BASELINE_SCHEMA_VERSION,
    description: str = "Penteract Core v1.0.0 frozen baseline schema",
    schema_sha256: str = FROZEN_V1_0_0_SCHEMA_SHA256,
    baseline_tag: str = BASELINE_TAG,
) -> str:
    """Compute canonical SHA-256 bound to the frozen v1.0.0-core-baseline schema.sql.

    Proves canonical identity of the frozen Core v1.0.0 schema definition; does NOT
    retroactively guarantee that an unhashed pre-1.1.0 DB file was never externally
    modified prior to migration.
    """
    canonical = json.dumps(
        {
            "baseline_tag": baseline_tag,
            "description": description,
            "from_version": None,
            "schema_sha256": schema_sha256,
            "version": version,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_migration_checksum(
    *,
    version: str,
    from_version: str | None,
    description: str,
    sql: str,
    step: Callable[[sqlite3.Connection], None] | None = None,
    step_signature: str | None = None,
) -> str:
    """Compute a deterministic SHA-256 checksum over canonical migration definition.

    Covers version, from_version, description, normalized SQL, and (whenever
    present) the Python ``step`` digest. When ``step_signature`` is provided, it
    serves as an explicit version-controlled identity declaration hashed instead
    of raw callable source; ``inspect.getsource`` is a convenience fallback that
    cannot detect changes in external globals, module constants, or closures, so
    critical future data migrations MUST declare an explicit ``step_signature``.
    """
    normalized_sql = sql.replace("\r\n", "\n").strip()
    step_digest = _compute_step_digest(step, step_signature=step_signature)
    canonical = json.dumps(
        {
            "version": version,
            "from_version": from_version,
            "description": description,
            "sql": normalized_sql,
            "step_digest": step_digest,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into individual statements using SQLite's own lexer.

    Preserves BEGIN ... END; trigger blocks and string literals so every statement
    can execute inside a single explicit BEGIN EXCLUSIVE transaction without
    calling executescript() (which implicitly commits).
    """
    statements: list[str] = []
    buffer_lines: list[str] = []

    for raw_line in sql.replace("\r\n", "\n").splitlines():
        stripped = raw_line.strip()
        if not buffer_lines and (not stripped or stripped.startswith("--")):
            continue
        buffer_lines.append(raw_line)
        candidate = "\n".join(buffer_lines).strip()
        if candidate and sqlite3.complete_statement(candidate):
            statements.append(candidate)
            buffer_lines.clear()

    leftover = "\n".join(buffer_lines).strip()
    if leftover and not all(
        (ln.strip() == "" or ln.strip().startswith("--"))
        for ln in leftover.splitlines()
    ):
        raise MigrationError(
            f"Incomplete SQL statement in migration definition: {leftover!r}"
        )

    return statements


@dataclass(frozen=True, slots=True)
class Migration:
    """Deterministic forward-only schema migration definition.

    When ``step`` is supplied, ``step_signature`` is the recommended explicit,
    version-controlled identity declaration hashed instead of raw callable source.
    Source-based hashing (``inspect.getsource``) is a convenience fallback that
    cannot detect drift in external globals, module constants, or closure variables;
    critical future data migrations MUST declare an explicit ``step_signature``
    backed by dedicated tests.
    """

    version: str
    from_version: str | None
    description: str
    sql: str
    step: Callable[[sqlite3.Connection], None] | None = None
    step_signature: str | None = None
    checksum: str = ""

    def __post_init__(self) -> None:
        parse_semver(self.version)
        if self.from_version is not None:
            parse_semver(self.from_version)
            if parse_semver(self.version) <= parse_semver(self.from_version):
                raise MigrationError(
                    f"Migration must be strictly forward-only: {self.from_version!r} -> {self.version!r}"
                )
        if not self.checksum:
            computed = compute_migration_checksum(
                version=self.version,
                from_version=self.from_version,
                description=self.description,
                sql=self.sql,
                step=self.step,
                step_signature=self.step_signature,
            )
            object.__setattr__(self, "checksum", computed)


@dataclass(frozen=True, slots=True)
class MigrationRecord:
    """Immutable row from the append-only schema_migrations ledger."""

    version: str
    description: str
    checksum: str
    applied_at: str
    execution_ms: int
    status: str


@dataclass(frozen=True, slots=True)
class MigrationReport:
    """Structured outcome returned by migrate_database()."""

    from_version: str
    to_version: str
    applied_versions: tuple[str, ...]
    backup_path: Path | None
    already_up_to_date: bool
    execution_ms: int


BASELINE_1_0_0_MIGRATION = Migration(
    version=BASELINE_SCHEMA_VERSION,
    from_version=None,
    description="Penteract Core v1.0.0 frozen baseline schema",
    sql="",
    checksum=compute_baseline_checksum(),
)

MIGRATION_1_0_0_TO_1_1_0 = Migration(
    version="1.1.0",
    from_version=BASELINE_SCHEMA_VERSION,
    description="Add append-only schema_migrations ledger and immutability triggers",
    sql=_SCHEMA_MIGRATIONS_1_1_0_SQL,
)

MIGRATION_1_1_0_TO_1_2_0 = Migration(
    version="1.2.0",
    from_version="1.1.0",
    description="Add Air associative graph table air_edges, indexes, and immutability/approval triggers",
    sql=_AIR_EDGES_1_2_0_SQL,
)

MIGRATION_1_2_0_TO_1_3_0 = Migration(
    version="1.3.0",
    from_version="1.2.0",
    description="Add Fifth Dimension memory_suppressions and governance_proposals tables, indexes, and triggers",
    sql=_FIFTH_DIM_1_3_0_SQL,
)

MIGRATION_1_3_0_TO_1_3_1 = Migration(
    version=CURRENT_SCHEMA_VERSION,
    from_version="1.3.0",
    description="Add partial incremental cursor indexes idx_water_active_timestamp and idx_earth_active_created_at for Void-Pass",
    sql=_VOID_CURSOR_INDEXES_1_3_1_SQL,
)

DEFAULT_MIGRATIONS: tuple[Migration, ...] = (
    MIGRATION_1_0_0_TO_1_1_0,
    MIGRATION_1_1_0_TO_1_2_0,
    MIGRATION_1_2_0_TO_1_3_0,
    MIGRATION_1_3_0_TO_1_3_1,
)


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?;",
        (table_name,),
    ).fetchone()
    return row is not None


def _read_schema_version(conn: sqlite3.Connection) -> str:
    if not _table_exists(conn, "system_meta"):
        raise MigrationError(
            "Database is missing system_meta; not an initialized memory5d store"
        )
    row = conn.execute(
        "SELECT value FROM system_meta WHERE key = 'schema_version';"
    ).fetchone()
    if row is None or not str(row[0]).strip():
        raise MigrationError("system_meta is missing schema_version")
    return str(row[0]).strip()


def _run_fk_check(conn: sqlite3.Connection, *, phase: str) -> None:
    try:
        fk_rows = conn.execute("PRAGMA foreign_key_check;").fetchall()
    except sqlite3.Error as exc:
        raise MigrationIntegrityError(
            f"{phase} PRAGMA foreign_key_check failed: {exc}"
        ) from exc
    if fk_rows:
        raise MigrationIntegrityError(
            f"{phase} PRAGMA foreign_key_check detected {len(fk_rows)} violation(s)"
        )


def _run_health_checks(conn: sqlite3.Connection, *, phase: str) -> None:
    from memory5d.storage.database import check_integrity

    is_ok, messages = check_integrity(conn)
    if not is_ok:
        raise MigrationIntegrityError(
            f"{phase} PRAGMA integrity_check failed: {messages}"
        )
    _run_fk_check(conn, phase=phase)


def _build_migration_chain(
    current_version: str,
    target_version: str,
    migrations: Sequence[Migration],
) -> list[Migration]:
    by_from: dict[str, Migration] = {}
    for m in migrations:
        if m.from_version is None:
            continue
        if m.from_version in by_from:
            raise MigrationError(
                f"Ambiguous migration graph: multiple migrations from {m.from_version!r}"
            )
        by_from[m.from_version] = m

    chain: list[Migration] = []
    cursor = current_version
    visited: set[str] = {cursor}

    while parse_semver(cursor) < parse_semver(target_version):
        nxt = by_from.get(cursor)
        if nxt is None:
            raise MigrationError(
                f"No forward migration path from {cursor!r} to {target_version!r}"
            )
        if nxt.version in visited:
            raise MigrationError(f"Cycle detected in migration graph at {nxt.version!r}")
        if parse_semver(nxt.version) > parse_semver(target_version):
            raise MigrationError(
                f"Migration step {nxt.from_version!r} -> {nxt.version!r} overshoots target {target_version!r}"
            )
        chain.append(nxt)
        visited.add(nxt.version)
        cursor = nxt.version

    if cursor != target_version:
        raise MigrationError(
            f"Migration chain ended at {cursor!r}, expected {target_version!r}"
        )
    return chain


@dataclass(frozen=True, slots=True)
class _CanonicalSchemaSnapshot:
    """SQLite-native structural snapshot extracted from sqlite_master and PRAGMAs."""

    table_sql: dict[str, str]
    table_info: dict[str, tuple[tuple[int, str, str, int, object, int], ...]]
    index_table: dict[str, str]
    index_sql: dict[str, str]
    index_meta: dict[str, tuple[int, str, int]]
    index_xinfo: dict[str, tuple[tuple[int, int, str | None, int, str, int], ...]]
    trigger_table: dict[str, str]
    trigger_sql: dict[str, str]


def _tokenize_ddl_quote_safe(sql: str) -> list[tuple[bool, str]]:
    """Split SQL into (is_quoted, text) segments with comments stripped and
    whitespace collapsed to a single space ONLY outside quoted literals/identifiers.

    Preserves exact characters and internal whitespace inside:
    - Single-quoted string literals ('...', respecting '' escapes)
    - Double-quoted identifiers ("...", respecting "" escapes)
    - Backtick-quoted identifiers (`...`, respecting `` escapes)
    - Bracket-quoted identifiers ([...])
    """
    segments: list[tuple[bool, str]] = []
    unquoted: list[str] = []
    pending_space = False
    i = 0
    n = len(sql)

    def _flush_unquoted() -> None:
        if unquoted:
            segments.append((False, "".join(unquoted)))
            unquoted.clear()

    def _has_output() -> bool:
        return bool(segments or unquoted)

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        # Quoted literals / identifiers — preserve exact characters verbatim
        if ch in ("'", '"', "`"):
            quote = ch
            if pending_space and _has_output():
                unquoted.append(" ")
            pending_space = False
            _flush_unquoted()
            start = i
            i += 1
            while i < n:
                if sql[i] == quote:
                    if i + 1 < n and sql[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            segments.append((True, sql[start:i]))
            continue

        if ch == "[":
            if pending_space and _has_output():
                unquoted.append(" ")
            pending_space = False
            _flush_unquoted()
            start = i
            i += 1
            while i < n:
                if sql[i] == "]":
                    i += 1
                    break
                i += 1
            segments.append((True, sql[start:i]))
            continue

        # Comments outside quotes — strip and treat as whitespace separator
        if ch == "-" and nxt == "-":
            while i < n and sql[i] != "\n":
                i += 1
            pending_space = True
            continue

        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (sql[i] == "*" and sql[i + 1] == "/"):
                i += 1
            i = min(i + 2, n)
            pending_space = True
            continue

        # Whitespace outside quotes — collapse any run to a single space
        if ch.isspace():
            pending_space = True
            i += 1
            continue

        if pending_space and _has_output():
            unquoted.append(" ")
        pending_space = False
        unquoted.append(ch)
        i += 1

    _flush_unquoted()
    return segments


def _normalize_ddl(sql: str) -> str:
    """Normalize a sqlite_master DDL string for deterministic canonical comparison.

    Collapses whitespace, strips comments, removes a trailing statement semicolon,
    and strips ``IF NOT EXISTS`` ONLY outside quoted SQL literals and identifiers.
    """
    segments = _tokenize_ddl_quote_safe(sql)
    if not segments:
        return ""

    # Strip leading IF NOT EXISTS only inside unquoted DDL header segments
    stripped_if_not_exists = False
    normalized_segments: list[tuple[bool, str]] = []
    for is_quoted, text in segments:
        if not is_quoted and not stripped_if_not_exists:
            replaced, count = re.subn(
                r"\bIF\s+NOT\s+EXISTS\b\s*",
                "",
                text,
                count=1,
                flags=re.IGNORECASE,
            )
            if count:
                stripped_if_not_exists = True
                text = replaced
        normalized_segments.append((is_quoted, text))

    # Strip trailing whitespace and statement-terminating ';' only from trailing unquoted segment
    while normalized_segments and not normalized_segments[-1][0]:
        tail = normalized_segments[-1][1].rstrip()
        if tail.endswith(";"):
            tail = tail[:-1].rstrip()
        if tail:
            normalized_segments[-1] = (False, tail)
            break
        normalized_segments.pop()

    # Trim any leading whitespace on the first unquoted segment
    if normalized_segments and not normalized_segments[0][0]:
        normalized_segments[0] = (False, normalized_segments[0][1].lstrip())

    return "".join(text for _, text in normalized_segments)


def _extract_schema_snapshot(conn: sqlite3.Connection) -> _CanonicalSchemaSnapshot:
    """Extract normalized sqlite_master DDL plus PRAGMA table_info/index_list/index_xinfo."""
    rows = conn.execute(
        """
        SELECT type, name, tbl_name, sql
        FROM sqlite_master
        WHERE sql IS NOT NULL
          AND name NOT LIKE 'sqlite_%'
          AND NOT (type = 'table' AND name LIKE '%_fts_%')
        ORDER BY type, name
        """
    ).fetchall()

    table_sql: dict[str, str] = {}
    index_table: dict[str, str] = {}
    index_sql: dict[str, str] = {}
    trigger_table: dict[str, str] = {}
    trigger_sql: dict[str, str] = {}

    for row in rows:
        obj_type = str(row[0])
        obj_name = str(row[1])
        obj_tbl = str(row[2])
        obj_sql = _normalize_ddl(str(row[3]))
        if obj_type == "table":
            table_sql[obj_name] = obj_sql
        elif obj_type == "index":
            index_table[obj_name] = obj_tbl
            index_sql[obj_name] = obj_sql
        elif obj_type == "trigger":
            trigger_table[obj_name] = obj_tbl
            trigger_sql[obj_name] = obj_sql

    table_info: dict[str, tuple[tuple[int, str, str, int, object, int], ...]] = {}
    index_meta: dict[str, tuple[int, str, int]] = {}
    index_xinfo: dict[str, tuple[tuple[int, int, str | None, int, str, int], ...]] = {}

    for tbl_name in sorted(table_sql):
        escaped_tbl = tbl_name.replace('"', '""')
        col_rows = conn.execute(f'PRAGMA table_info("{escaped_tbl}");').fetchall()
        table_info[tbl_name] = tuple(
            (int(r[0]), str(r[1]), str(r[2]), int(r[3]), r[4], int(r[5]))
            for r in col_rows
        )
        idx_rows = conn.execute(f'PRAGMA index_list("{escaped_tbl}");').fetchall()
        for r in idx_rows:
            idx_name = str(r[1])
            if idx_name.startswith("sqlite_autoindex_"):
                continue
            # (unique, origin, partial) — intentionally excludes creation seq
            index_meta[idx_name] = (int(r[2]), str(r[3]), int(r[4]))
            escaped_idx = idx_name.replace('"', '""')
            xrows = conn.execute(f'PRAGMA index_xinfo("{escaped_idx}");').fetchall()
            index_xinfo[idx_name] = tuple(
                (
                    int(xr[0]),
                    int(xr[1]),
                    None if xr[2] is None else str(xr[2]),
                    int(xr[3]),
                    str(xr[4]),
                    int(xr[5]),
                )
                for xr in xrows
            )

    return _CanonicalSchemaSnapshot(
        table_sql=table_sql,
        table_info=table_info,
        index_table=index_table,
        index_sql=index_sql,
        index_meta=index_meta,
        index_xinfo=index_xinfo,
        trigger_table=trigger_table,
        trigger_sql=trigger_sql,
    )


@lru_cache(maxsize=1)
def _canonical_current_schema_snapshot() -> _CanonicalSchemaSnapshot:
    """Build the canonical current schema snapshot once in a clean :memory: SQLite DB."""
    from memory5d.storage.database import load_schema_sql

    mem = sqlite3.connect(":memory:", isolation_level=None)
    try:
        mem.execute("PRAGMA foreign_keys = ON;")
        for stmt in split_sql_statements(load_schema_sql()):
            mem.execute(stmt)
        return _extract_schema_snapshot(mem)
    finally:
        mem.close()


def _is_expression_index(
    xinfo: tuple[tuple[int, int, str | None, int, str, int], ...] | None,
) -> bool:
    """Return True if PRAGMA index_xinfo reports any expression key column (cid == -2, name is None)."""
    if not xinfo:
        return False
    return any(col[1] == -2 and col[2] is None for col in xinfo)


def verify_live_schema(
    conn: sqlite3.Connection,
    *,
    expected_version: str = CURRENT_SCHEMA_VERSION,
) -> None:
    """Verify complete live schema structure against the canonical :memory: snapshot.

    Kept intentionally separate from ``verify_applied_checksums()`` so ledger
    verification and live DDL/structural verification remain modular.
    Verifies:
    - Required core tables: presence, exact ``PRAGMA table_info`` column definitions
      (missing, extra, or altered columns/types/notnull/default/pk), and canonical DDL.
    - Required FTS5 virtual tables (``earth_fts``, ``water_fts``): explicit
      ``CREATE VIRTUAL TABLE ... USING fts5(...)`` identity (rejecting ordinary tables
      substituted under the same name), ``PRAGMA table_info``, and canonical FTS5 DDL.
    - Required indexes: presence, owning table, uniqueness/origin/partial flags
      (``PRAGMA index_list``), exact column ordering/direction/collation
      (``PRAGMA index_xinfo``), and canonical normalized ``sqlite_master.sql`` DDL
      (explicitly covering expression indexes where ``PRAGMA index_xinfo()`` yields
      ``cid = -2, name = NULL``, as well as partial ``WHERE`` predicates).
    - Required triggers: presence, owning table, and canonical normalized trigger DDL.
    """
    ver_tuple = parse_semver(expected_version)
    v1_1_0 = parse_semver("1.1.0")
    v1_2_0 = parse_semver("1.2.0")
    v1_3_0 = parse_semver("1.3.0")
    v1_3_1 = parse_semver("1.3.1")
    if ver_tuple < v1_1_0:
        return

    if ver_tuple >= v1_3_1:
        expected_tables = EXPECTED_1_3_1_TABLES
        expected_indexes = EXPECTED_1_3_1_INDEXES
        expected_triggers = EXPECTED_1_3_1_TRIGGERS
        expected_fts5 = EXPECTED_1_3_1_FTS5_TABLES
        expected_expr_indexes = EXPECTED_1_3_1_EXPRESSION_INDEXES
    elif ver_tuple >= v1_3_0:
        expected_tables = EXPECTED_1_3_0_TABLES
        expected_indexes = EXPECTED_1_3_0_INDEXES
        expected_triggers = EXPECTED_1_3_0_TRIGGERS
        expected_fts5 = EXPECTED_1_3_0_FTS5_TABLES
        expected_expr_indexes = EXPECTED_1_3_0_EXPRESSION_INDEXES
    elif ver_tuple >= v1_2_0:
        expected_tables = EXPECTED_1_2_0_TABLES
        expected_indexes = EXPECTED_1_2_0_INDEXES
        expected_triggers = EXPECTED_1_2_0_TRIGGERS
        expected_fts5 = EXPECTED_1_2_0_FTS5_TABLES
        expected_expr_indexes = EXPECTED_1_2_0_EXPRESSION_INDEXES
    else:
        expected_tables = EXPECTED_1_1_0_TABLES
        expected_indexes = EXPECTED_1_1_0_INDEXES
        expected_triggers = EXPECTED_1_1_0_TRIGGERS
        expected_fts5 = EXPECTED_1_1_0_FTS5_TABLES
        expected_expr_indexes = frozenset()

    canonical = _canonical_current_schema_snapshot()
    live = _extract_schema_snapshot(conn)

    # 1. Presence checks
    missing_tables = sorted(expected_tables - set(live.table_sql.keys()))
    if missing_tables:
        raise MigrationIntegrityError(
            f"Live schema verification failed for {expected_version!r}: "
            f"missing required table(s): {missing_tables}"
        )

    missing_indexes = sorted(expected_indexes - set(live.index_sql.keys()))
    if missing_indexes:
        raise MigrationIntegrityError(
            f"Live schema verification failed for {expected_version!r}: "
            f"missing required index(es): {missing_indexes}"
        )

    missing_triggers = sorted(expected_triggers - set(live.trigger_sql.keys()))
    if missing_triggers:
        raise MigrationIntegrityError(
            f"Live schema verification failed for {expected_version!r}: "
            f"missing required trigger(s): {missing_triggers}"
        )

    # 2. FTS5 virtual table identity & canonical definition checks
    for fts_name in sorted(expected_fts5):
        live_sql = live.table_sql.get(fts_name, "")
        if not _FTS5_VIRTUAL_TABLE_RE.match(live_sql):
            raise MigrationIntegrityError(
                f"Live schema verification failed: {fts_name!r} is not a genuine "
                f"FTS5 virtual table (expected CREATE VIRTUAL TABLE ... USING fts5(...))"
            )
        expected_info = canonical.table_info.get(fts_name)
        if live.table_info.get(fts_name) != expected_info:
            raise MigrationIntegrityError(
                f"Live schema verification failed: FTS5 virtual table {fts_name!r} "
                f"columns do not match canonical {expected_version!r} definition"
            )
        expected_sql = canonical.table_sql.get(fts_name)
        if live_sql != expected_sql:
            raise MigrationIntegrityError(
                f"Live schema verification failed: FTS5 virtual table {fts_name!r} "
                f"definition does not match canonical {expected_version!r} SQL"
            )

    # 3. Core table column (PRAGMA table_info) & canonical DDL checks
    core_tables = expected_tables - expected_fts5
    for tbl_name in sorted(core_tables):
        expected_info = canonical.table_info.get(tbl_name)
        if expected_info is None:
            raise MigrationIntegrityError(
                f"Canonical schema.sql is missing expected table definition {tbl_name!r}"
            )
        if live.table_info.get(tbl_name) != expected_info:
            raise MigrationIntegrityError(
                f"Live schema verification failed: table {tbl_name!r} column definition "
                f"(PRAGMA table_info) does not match canonical {expected_version!r} schema"
            )
        expected_sql = canonical.table_sql.get(tbl_name)
        if live.table_sql.get(tbl_name) != expected_sql:
            raise MigrationIntegrityError(
                f"Live schema verification failed: table {tbl_name!r} DDL "
                f"does not match canonical {expected_version!r} SQL"
            )

    # 4. Required index target table, index_list, index_xinfo & canonical DDL checks
    for idx_name in sorted(expected_indexes):
        expected_tbl = canonical.index_table.get(idx_name)
        if expected_tbl is None:
            raise MigrationIntegrityError(
                f"Canonical schema.sql is missing expected index definition {idx_name!r}"
            )
        if live.index_table.get(idx_name) != expected_tbl:
            raise MigrationIntegrityError(
                f"Live schema verification failed: index {idx_name!r} targets table "
                f"{live.index_table.get(idx_name)!r}, expected {expected_tbl!r}"
            )
        if live.index_meta.get(idx_name) != canonical.index_meta.get(idx_name):
            raise MigrationIntegrityError(
                f"Live schema verification failed: index {idx_name!r} uniqueness/partial "
                f"metadata (PRAGMA index_list) does not match canonical {expected_version!r} schema"
            )
        canonical_xinfo = canonical.index_xinfo.get(idx_name)
        live_xinfo = live.index_xinfo.get(idx_name)
        if live_xinfo != canonical_xinfo:
            raise MigrationIntegrityError(
                f"Live schema verification failed: index {idx_name!r} column/ordering "
                f"definition (PRAGMA index_xinfo) does not match canonical {expected_version!r} schema"
            )
        if live.index_sql.get(idx_name) != canonical.index_sql.get(idx_name):
            kind = (
                "expression index"
                if (idx_name in expected_expr_indexes or _is_expression_index(canonical_xinfo))
                else "index"
            )
            raise MigrationIntegrityError(
                f"Live schema verification failed: {kind} {idx_name!r} normalized sqlite_master.sql "
                f"DDL does not match canonical {expected_version!r} SQL"
            )

    # 5. Required trigger target table & canonical DDL checks
    for trg_name in sorted(expected_triggers):
        expected_sql = canonical.trigger_sql.get(trg_name)
        if expected_sql is None:
            raise MigrationIntegrityError(
                f"Canonical schema.sql is missing expected trigger definition {trg_name!r}"
            )
        if live.trigger_table.get(trg_name) != canonical.trigger_table.get(trg_name):
            raise MigrationIntegrityError(
                f"Live schema verification failed: trigger {trg_name!r} targets table "
                f"{live.trigger_table.get(trg_name)!r}, expected {canonical.trigger_table.get(trg_name)!r}"
            )
        if live.trigger_sql.get(trg_name) != expected_sql:
            raise MigrationIntegrityError(
                f"Live schema verification failed: trigger {trg_name!r} definition "
                f"does not match canonical {expected_version!r} SQL"
            )


def verify_applied_checksums(
    conn: sqlite3.Connection,
    *,
    migrations: Sequence[Migration] = DEFAULT_MIGRATIONS,
    current_version: str | None = None,
) -> list[MigrationRecord]:
    """Verify ledger completeness, checksums, descriptions, and statuses.

    - For ``schema_version == '1.0.0'``: an absent ``schema_migrations`` table is permitted.
    - For ``schema_version >= '1.1.0'``: ``schema_migrations`` MUST exist and contain
      every expected version from ``1.0.0`` through ``current_version`` with exact
      matching ``checksum``, ``description``, and ``status == 'applied'``, and zero
      unknown extra versions.
    """
    effective_version = (
        current_version if current_version is not None else _read_schema_version(conn)
    )
    cur_tuple = parse_semver(effective_version)
    baseline_tuple = parse_semver(BASELINE_SCHEMA_VERSION)
    ledger_exists = _table_exists(conn, "schema_migrations")

    if cur_tuple == baseline_tuple:
        if not ledger_exists:
            return []
        expected_by_version: dict[str, Migration] = {
            BASELINE_1_0_0_MIGRATION.version: BASELINE_1_0_0_MIGRATION
        }
        required_versions: set[str] = set()
    elif cur_tuple > baseline_tuple:
        if not ledger_exists:
            raise MigrationIntegrityError(
                f"schema_migrations ledger is missing for schema_version {effective_version!r} (>= 1.1.0)"
            )
        expected_chain = _build_migration_chain(
            BASELINE_SCHEMA_VERSION, effective_version, migrations
        )
        expected_by_version = {
            BASELINE_1_0_0_MIGRATION.version: BASELINE_1_0_0_MIGRATION
        }
        for m in expected_chain:
            expected_by_version[m.version] = m
        required_versions = set(expected_by_version.keys())
    else:
        raise MigrationIntegrityError(
            f"Unsupported legacy schema_version {effective_version!r} (< {BASELINE_SCHEMA_VERSION!r})"
        )

    rows = conn.execute(
        """
        SELECT version, description, checksum, applied_at, execution_ms, status
        FROM schema_migrations
        ORDER BY rowid ASC
        """
    ).fetchall()

    records: list[MigrationRecord] = []
    seen_versions: set[str] = set()
    for row in rows:
        ver = str(row["version"])
        stored_description = str(row["description"])
        stored_checksum = str(row["checksum"])
        stored_status = str(row["status"])

        expected = expected_by_version.get(ver)
        if expected is None:
            raise MigrationIntegrityError(
                f"Unknown applied migration version {ver!r} in schema_migrations"
            )
        if stored_checksum != expected.checksum:
            raise MigrationIntegrityError(
                f"Migration checksum mismatch for version {ver!r}: "
                f"stored={stored_checksum!r}, expected={expected.checksum!r}"
            )
        if stored_description != expected.description:
            raise MigrationIntegrityError(
                f"Migration description mismatch for version {ver!r}: "
                f"stored={stored_description!r}, expected={expected.description!r}"
            )
        if stored_status != "applied":
            raise MigrationIntegrityError(
                f"Invalid migration status for version {ver!r}: "
                f"stored={stored_status!r}, expected='applied'"
            )

        seen_versions.add(ver)
        records.append(
            MigrationRecord(
                version=ver,
                description=stored_description,
                checksum=stored_checksum,
                applied_at=str(row["applied_at"]),
                execution_ms=int(row["execution_ms"]),
                status=stored_status,
            )
        )

    missing = sorted(required_versions - seen_versions, key=parse_semver)
    if missing:
        raise MigrationIntegrityError(
            f"Incomplete schema_migrations ledger for schema_version {effective_version!r}; "
            f"missing required version(s): {missing}"
        )

    return records


def record_fresh_schema_migrations(
    conn: sqlite3.Connection,
    *,
    now: str,
    migrations: Sequence[Migration] = DEFAULT_MIGRATIONS,
) -> None:
    """Seed schema_migrations on a brand-new 1.1.0 DB for exact parity with migrated DBs."""
    conn.execute(
        """
        INSERT OR IGNORE INTO schema_migrations (
            version, description, checksum, applied_at, execution_ms, status
        ) VALUES (?, ?, ?, ?, 0, 'applied')
        """,
        (
            BASELINE_1_0_0_MIGRATION.version,
            BASELINE_1_0_0_MIGRATION.description,
            BASELINE_1_0_0_MIGRATION.checksum,
            now,
        ),
    )
    for m in migrations:
        conn.execute(
            """
            INSERT OR IGNORE INTO schema_migrations (
                version, description, checksum, applied_at, execution_ms, status
            ) VALUES (?, ?, ?, ?, 0, 'applied')
            """,
            (
                m.version,
                m.description,
                m.checksum,
                now,
            ),
        )


def _make_pre_migration_backup_path(
    db_path: Path,
    *,
    target_version: str,
    backup_dir: Path | str | None,
) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
    filename = f"{db_path.name}.pre_v{target_version}_{ts}.bak"
    parent = Path(backup_dir) if backup_dir is not None else db_path.parent
    return parent / filename


def _safe_unlink(path: Path | None) -> None:
    if path is None:
        return
    try:
        if path.exists():
            path.unlink()
    except OSError:
        pass


def migrate_database(
    db_path: Path | str,
    *,
    migrations: Sequence[Migration] = DEFAULT_MIGRATIONS,
    target_version: str = CURRENT_SCHEMA_VERSION,
    backup_dir: Path | str | None = None,
    busy_timeout_ms: int = 5000,
    max_backup_attempts: int = 3,
    _after_backup_hook: Callable[[Path], None] | None = None,
    _post_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
) -> MigrationReport:
    """Execute the 6-step fail-safe forward-only migration protocol on db_path."""
    from memory5d.storage.database import backup_database, open_connection, utc_now_iso

    resolved_path = Path(db_path)
    if str(resolved_path) == ":memory:":
        raise MigrationError("migrate_database requires a file-backed SQLite database path")
    if not resolved_path.exists():
        raise MigrationError(f"Database file does not exist: {resolved_path}")
    if max_backup_attempts <= 0:
        raise MigrationError("max_backup_attempts must be > 0")

    parse_semver(target_version)
    target_tuple = parse_semver(target_version)
    overall_start = time.perf_counter()

    conn = open_connection(
        resolved_path,
        busy_timeout_ms=busy_timeout_ms,
        read_only=False,
    )
    try:
        # Step 1: Pre-flight health check (PRAGMA integrity_check + foreign_key_check)
        _run_health_checks(conn, phase="Pre-flight")

        # Step 2: Version & ledger completeness/checksum guard
        initial_version = _read_schema_version(conn)
        initial_tuple = parse_semver(initial_version)

        if initial_tuple > target_tuple:
            raise UnsupportedSchemaVersionError(
                f"Database schema_version {initial_version!r} is newer than supported "
                f"version {target_version!r}; downgrades are forbidden"
            )

        verify_applied_checksums(
            conn, migrations=migrations, current_version=initial_version
        )

        # Idempotent no-op when already at target_version (0 mutations, no redundant backup)
        if initial_tuple == target_tuple:
            verify_live_schema(conn, expected_version=initial_version)
            return MigrationReport(
                from_version=initial_version,
                to_version=initial_version,
                applied_versions=(),
                backup_path=None,
                already_up_to_date=True,
                execution_ms=0,
            )

        # Validate that a forward path exists before creating any backup
        _build_migration_chain(initial_version, target_version, migrations)

        # Step 3 & Step 4: Watermark-checked online WAL backup + BEGIN EXCLUSIVE
        backup_path: Path | None = None
        applied_versions: list[str] = []
        committed_from_version = initial_version

        for attempt in range(1, max_backup_attempts + 1):
            # Capture pre-backup watermark BEFORE online backup starts
            pre_backup_data_version = int(
                conn.execute("PRAGMA data_version;").fetchone()[0]
            )
            pre_backup_schema_version = _read_schema_version(conn)
            pre_tuple = parse_semver(pre_backup_schema_version)

            if pre_tuple > target_tuple:
                raise UnsupportedSchemaVersionError(
                    f"Database schema_version {pre_backup_schema_version!r} is newer than "
                    f"supported version {target_version!r}; downgrades are forbidden"
                )
            if pre_tuple == target_tuple:
                verify_applied_checksums(
                    conn, migrations=migrations, current_version=pre_backup_schema_version
                )
                verify_live_schema(conn, expected_version=pre_backup_schema_version)
                return MigrationReport(
                    from_version=pre_backup_schema_version,
                    to_version=pre_backup_schema_version,
                    applied_versions=(),
                    backup_path=None,
                    already_up_to_date=True,
                    execution_ms=0,
                )

            # Online WAL backup (no SQLite write lock held during backup I/O)
            backup_path = _make_pre_migration_backup_path(
                resolved_path,
                target_version=target_version,
                backup_dir=backup_dir,
            )
            try:
                backup_database(
                    resolved_path,
                    backup_path,
                    busy_timeout_ms=busy_timeout_ms,
                )
            except StorageError as exc:
                _safe_unlink(backup_path)
                raise MigrationError(
                    f"Pre-migration backup failed; aborting migration before any schema change: {exc}"
                ) from exc

            if _after_backup_hook is not None:
                _after_backup_hook(backup_path)

            # Acquire exclusive lock and verify no concurrent write occurred since watermark
            try:
                conn.execute("BEGIN EXCLUSIVE;")
            except sqlite3.Error as exc:
                _safe_unlink(backup_path)
                raise MigrationError(
                    f"Failed to acquire EXCLUSIVE lock for migration "
                    f"{pre_backup_schema_version} -> {target_version}: {exc}"
                ) from exc
            try:
                post_lock_data_version = int(
                    conn.execute("PRAGMA data_version;").fetchone()[0]
                )
                live_version = _read_schema_version(conn)
                live_tuple = parse_semver(live_version)

                if live_tuple > target_tuple:
                    conn.execute("ROLLBACK;")
                    _safe_unlink(backup_path)
                    raise UnsupportedSchemaVersionError(
                        f"Database schema_version {live_version!r} is newer than supported {target_version!r}"
                    )

                if live_tuple == target_tuple:
                    conn.execute("ROLLBACK;")
                    _safe_unlink(backup_path)
                    verify_applied_checksums(
                        conn, migrations=migrations, current_version=live_version
                    )
                    verify_live_schema(conn, expected_version=live_version)
                    return MigrationReport(
                        from_version=live_version,
                        to_version=live_version,
                        applied_versions=(),
                        backup_path=None,
                        already_up_to_date=True,
                        execution_ms=0,
                    )

                if (
                    post_lock_data_version != pre_backup_data_version
                    or live_version != pre_backup_schema_version
                ):
                    conn.execute("ROLLBACK;")
                    _safe_unlink(backup_path)
                    if attempt == max_backup_attempts:
                        raise MigrationError(
                            f"Concurrent writes invalidated the pre-migration backup across "
                            f"{max_backup_attempts} attempt(s); aborting to prevent a stale backup"
                        )
                    continue

                # Rebuild pending_chain inside BEGIN EXCLUSIVE against live_version
                pending_chain = _build_migration_chain(
                    live_version, target_version, migrations
                )
                committed_from_version = live_version
                applied_versions = []

                for m in pending_chain:
                    step_start = time.perf_counter()
                    statements = split_sql_statements(m.sql)
                    for stmt in statements:
                        conn.execute(stmt)
                    if m.step is not None:
                        m.step(conn)
                    step_ms = max(0, int((time.perf_counter() - step_start) * 1000))
                    now = utc_now_iso()

                    # Record 1.0.0 baseline anchor if transitioning from 1.0.0
                    if m.from_version == BASELINE_SCHEMA_VERSION:
                        conn.execute(
                            """
                            INSERT OR IGNORE INTO schema_migrations (
                                version, description, checksum, applied_at, execution_ms, status
                            ) VALUES (?, ?, ?, ?, 0, 'applied')
                            """,
                            (
                                BASELINE_1_0_0_MIGRATION.version,
                                BASELINE_1_0_0_MIGRATION.description,
                                BASELINE_1_0_0_MIGRATION.checksum,
                                now,
                            ),
                        )

                    conn.execute(
                        """
                        INSERT INTO schema_migrations (
                            version, description, checksum, applied_at, execution_ms, status
                        ) VALUES (?, ?, ?, ?, ?, 'applied')
                        """,
                        (
                            m.version,
                            m.description,
                            m.checksum,
                            now,
                            step_ms,
                        ),
                    )

                    conn.execute(
                        """
                        UPDATE system_meta
                        SET value = ?, updated_at = ?
                        WHERE key = 'schema_version'
                        """,
                        (m.version, now),
                    )
                    applied_versions.append(m.version)

                # Pre-COMMIT verification inside BEGIN EXCLUSIVE: any FK, ledger, or
                # live schema error rolls back cleanly before COMMIT!
                _run_fk_check(conn, phase="Pre-commit")
                verify_applied_checksums(
                    conn, migrations=migrations, current_version=target_version
                )
                verify_live_schema(conn, expected_version=target_version)

                conn.execute("COMMIT;")
                break
            except MigrationError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except Exception as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise MigrationError(
                    f"Migration {pre_backup_schema_version} -> {target_version} rolled back due to error: {exc}"
                ) from exc

        # Step 6: Post-COMMIT verification. COMMIT has ALREADY completed; any failure
        # preserves backup_path and raises PostCommitMigrationIntegrityError explicitly
        # indicating that automatic rollback is impossible and manual recovery is needed.
        try:
            if _post_commit_hook is not None:
                _post_commit_hook(conn)
            _run_health_checks(conn, phase="Post-commit")
            verify_applied_checksums(
                conn, migrations=migrations, current_version=target_version
            )
            verify_live_schema(conn, expected_version=target_version)
        except Exception as exc:
            raise PostCommitMigrationIntegrityError(
                f"Post-COMMIT verification failed after migration "
                f"{committed_from_version} -> {target_version} ALREADY COMMITTED; "
                f"automatic rollback is no longer possible and manual recovery from "
                f"backup {backup_path} is required: {exc}",
                backup_path=backup_path,
                committed=True,
            ) from exc

        total_ms = max(0, int((time.perf_counter() - overall_start) * 1000))
        return MigrationReport(
            from_version=committed_from_version,
            to_version=target_version,
            applied_versions=tuple(applied_versions),
            backup_path=backup_path,
            already_up_to_date=False,
            execution_ms=total_ms,
        )
    finally:
        conn.close()


def get_schema_version(
    db_path: Path | str,
    *,
    busy_timeout_ms: int = 5000,
) -> str:
    """Read schema_version from system_meta on a true read-only (mode=ro) connection."""
    from memory5d.storage.database import open_connection

    conn = open_connection(db_path, busy_timeout_ms=busy_timeout_ms, read_only=True)
    try:
        return _read_schema_version(conn)
    finally:
        conn.close()


def get_migration_history(
    db_path: Path | str,
    *,
    busy_timeout_ms: int = 5000,
) -> list[MigrationRecord]:
    """Return ordered schema_migrations history on a true read-only (mode=ro) connection."""
    from memory5d.storage.database import open_connection

    conn = open_connection(db_path, busy_timeout_ms=busy_timeout_ms, read_only=True)
    try:
        if not _table_exists(conn, "schema_migrations"):
            return []
        rows = conn.execute(
            """
            SELECT version, description, checksum, applied_at, execution_ms, status
            FROM schema_migrations
            ORDER BY rowid ASC
            """
        ).fetchall()
        return [
            MigrationRecord(
                version=str(r["version"]),
                description=str(r["description"]),
                checksum=str(r["checksum"]),
                applied_at=str(r["applied_at"]),
                execution_ms=int(r["execution_ms"]),
                status=str(r["status"]),
            )
            for r in rows
        ]
    finally:
        conn.close()
