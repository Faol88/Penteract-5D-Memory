"""Milestone 1 tests: request_id idempotency, payload conflicts, and atomic rollbacks."""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    IdempotencyConflictError,
    MemoryRouter,
    OperationalTag,
    StorageError,
)
from memory5d.storage.database import open_connection


def _table_counts(db_path: Path) -> dict[str, int]:
    conn = open_connection(db_path, read_only=True)
    try:
        tables = [
            "water",
            "earth",
            "provenance",
            "approvals",
            "audit_events",
            "write_requests",
        ]
        return {
            t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
            for t in tables
        }
    finally:
        conn.close()


def test_idempotent_replay_water_and_earth_zero_duplicates(
    router: MemoryRouter, db_path: Path
) -> None:
    # Water idempotency replay
    w1 = router.ingest_water(
        request_id="req-idem-water-1",
        content="Retryable observation from agent.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=[OperationalTag.WORKAROUND],
        session_id="sess-42",
    )
    assert w1.idempotent_replay is False
    counts_after_w1 = _table_counts(db_path)

    w1_replay = router.ingest_water(
        request_id="req-idem-water-1",
        content="Retryable observation from agent.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=[OperationalTag.WORKAROUND],
        session_id="sess-42",
    )
    assert w1_replay.idempotent_replay is True
    assert w1_replay.result_id == w1.result_id
    assert w1_replay.committed_at == w1.committed_at
    assert w1_replay.details == w1.details
    assert _table_counts(db_path) == counts_after_w1

    # Earth promotion idempotency replay
    e1 = router.promote_to_earth(
        request_id="req-idem-earth-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="idempotency.rule",
        content="Duplicate request_id returns committed result without duplication.",
        category="invariant",
        reason="Verified idempotency",
    )
    assert e1.idempotent_replay is False
    counts_after_e1 = _table_counts(db_path)

    e1_replay = router.promote_to_earth(
        request_id="req-idem-earth-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="idempotency.rule",
        content="Duplicate request_id returns committed result without duplication.",
        category="invariant",
        reason="Verified idempotency",
    )
    assert e1_replay.idempotent_replay is True
    assert e1_replay.result_id == e1.result_id
    assert e1_replay.committed_at == e1.committed_at
    assert e1_replay.details == e1.details
    assert _table_counts(db_path) == counts_after_e1

    # Earth supersession idempotency replay
    e2 = router.supersede_earth(
        request_id="req-idem-sup-1",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        supersedes_memory_id=e1.result_id,
        content="Duplicate request_id returns committed supersession without duplication.",
        category="invariant",
        reason="Verified supersession idempotency",
    )
    assert e2.idempotent_replay is False
    counts_after_e2 = _table_counts(db_path)

    e2_replay = router.supersede_earth(
        request_id="req-idem-sup-1",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        supersedes_memory_id=e1.result_id,
        content="Duplicate request_id returns committed supersession without duplication.",
        category="invariant",
        reason="Verified supersession idempotency",
    )
    assert e2_replay.idempotent_replay is True
    assert e2_replay.result_id == e2.result_id
    assert _table_counts(db_path) == counts_after_e2

    # Earth soft-delete idempotency replay
    sd1 = router.soft_delete_earth(
        request_id="req-idem-sd-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        memory_id=e2.result_id,
        reason="Verified soft-delete idempotency",
    )
    assert sd1.idempotent_replay is False
    counts_after_sd1 = _table_counts(db_path)

    sd1_replay = router.soft_delete_earth(
        request_id="req-idem-sd-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        memory_id=e2.result_id,
        reason="Verified soft-delete idempotency",
    )
    assert sd1_replay.idempotent_replay is True
    assert sd1_replay.result_id == sd1.result_id
    assert _table_counts(db_path) == counts_after_sd1


def test_idempotency_conflict_on_different_payload_or_operation(
    router: MemoryRouter, db_path: Path
) -> None:
    router.ingest_water(
        request_id="req-conflict-id-1",
        content="Original payload A",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )
    counts_before = _table_counts(db_path)

    # Same request_id, different content
    with pytest.raises(IdempotencyConflictError):
        router.ingest_water(
            request_id="req-conflict-id-1",
            content="Mutated payload B",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

    # Same request_id, different operation type
    with pytest.raises(IdempotencyConflictError):
        router.promote_to_earth(
            request_id="req-conflict-id-1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Original payload A",
            category="test",
            reason="Reused request_id across operations",
        )

    assert _table_counts(db_path) == counts_before


def test_mid_transaction_failure_rolls_back_atomically(
    router: MemoryRouter, db_path: Path
) -> None:
    """Inject a SQLite abort right at the final write_requests INSERT inside BEGIN IMMEDIATE.

    Proves that provenance, approvals, earth, water, and audit_events inserted earlier
    in the same transaction are completely rolled back with zero orphaned rows.
    """
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute(
            """
            CREATE TRIGGER trg_test_inject_failure
            BEFORE INSERT ON write_requests
            WHEN NEW.request_id LIKE 'req-fail-%'
            BEGIN
                SELECT RAISE(ABORT, 'simulated mid-transaction disk/write_requests failure');
            END;
            """
        )
    finally:
        conn.close()

    counts_initial = _table_counts(db_path)

    # 1. Fail mid-transaction on ingest_water
    with pytest.raises(StorageError, match="simulated mid-transaction"):
        router.ingest_water(
            request_id="req-fail-water-1",
            content="Should roll back completely.",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
    assert _table_counts(db_path) == counts_initial

    # 2. Fail mid-transaction on promote_to_earth
    with pytest.raises(StorageError, match="simulated mid-transaction"):
        router.promote_to_earth(
            request_id="req-fail-earth-1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            topic_key="atomic.rollback",
            content="Should roll back provenance, approvals, earth, and audit_events.",
            category="test",
            reason="Testing full rollback atomicity",
        )
    assert _table_counts(db_path) == counts_initial

    # Remove injected trigger and verify subsequent writes commit cleanly
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("DROP TRIGGER trg_test_inject_failure;")
    finally:
        conn.close()

    ok = router.promote_to_earth(
        request_id="req-fail-earth-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="atomic.rollback",
        content="Now commits cleanly after recovery.",
        category="test",
        reason="Post-recovery commit",
    )
    assert ok.idempotent_replay is False
    assert _table_counts(db_path)["earth"] == 1
    assert _table_counts(db_path)["provenance"] == 1
    assert _table_counts(db_path)["approvals"] == 1
