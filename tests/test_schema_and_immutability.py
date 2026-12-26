"""Milestone 1 tests: SQLite PRAGMAs, canonical schema, FTS5 sync, and immutability triggers."""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from memory5d import ActorRole, CURRENT_SCHEMA_VERSION, MemoryRouter, OperationalTag
from memory5d.storage.database import open_connection


def test_pragmas_and_schema_initialized(router: MemoryRouter, db_path: Path) -> None:
    conn = open_connection(db_path, busy_timeout_ms=5000, read_only=False)
    try:
        journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        synchronous = conn.execute("PRAGMA synchronous;").fetchone()[0]
        foreign_keys = conn.execute("PRAGMA foreign_keys;").fetchone()[0]
        busy_timeout = conn.execute("PRAGMA busy_timeout;").fetchone()[0]

        assert str(journal_mode).lower() == "wal"
        assert int(synchronous) == 2  # FULL
        assert int(foreign_keys) == 1  # ON
        assert int(busy_timeout) == 5000

        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table';"
            ).fetchall()
        }
        expected_tables = {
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
        assert expected_tables.issubset(tables)

        meta = {
            row["key"]: row["value"]
            for row in conn.execute("SELECT key, value FROM system_meta;").fetchall()
        }
        assert meta["schema_version"] == CURRENT_SCHEMA_VERSION
        assert meta["embedding_model"] == "none"
        assert meta["index_version"] == "fts5-v1"
        assert meta["last_integrity_check"] != "pending"
        assert meta["last_integrity_check"].endswith("Z")
    finally:
        conn.close()


def test_read_only_connection_enforces_read_path_purity(
    router: MemoryRouter, db_path: Path
) -> None:
    ro_conn = open_connection(db_path, read_only=True)
    try:
        assert int(ro_conn.execute("PRAGMA query_only;").fetchone()[0]) == 1
        with pytest.raises(sqlite3.OperationalError):
            ro_conn.execute(
                """
                INSERT INTO provenance (
                    provenance_id, source_type, origin, agent_id, created_at
                ) VALUES ('prov_ro', 'test', 'test', 'reader', '2026-01-01T00:00:00Z')
                """
            )
    finally:
        ro_conn.close()


def test_earth_delete_and_factual_updates_blocked_by_triggers(
    router: MemoryRouter, db_path: Path
) -> None:
    res_v1 = router.promote_to_earth(
        request_id="req-earth-imm-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="deploy.python_version",
        content="Core v1 requires Python 3.11+ with stdlib only.",
        category="architecture",
        reason="Verified against Core v1 spec",
    )
    res_v2 = router.supersede_earth(
        request_id="req-earth-imm-2",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        supersedes_memory_id=res_v1.result_id,
        content="Core v1 requires Python 3.11+ with zero third-party runtime deps.",
        category="architecture",
        reason="Clarified zero runtime dependency wording",
    )

    conn = open_connection(db_path, read_only=False)
    try:
        # Hard DELETE on earth must fail unconditionally
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("DELETE FROM earth WHERE memory_id = ?", (res_v2.result_id,))

        # Every factual/lineage column mutation must fail
        forbidden_updates = [
            ("UPDATE earth SET memory_id = 'mem_hacked' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET logical_memory_id = 'lmem_hacked' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET topic_key = 'hacked.topic' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET topic_key = NULL WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET content = 'tampered' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET content_hash = 'deadbeef' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET category = 'tampered' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET trust_level = 'tampered' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET confidence = 0.5 WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET verification_status = 'unverified' WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET version = 99 WHERE memory_id = ?", (res_v2.result_id,)),
            ("UPDATE earth SET provenance_id = ? WHERE memory_id = ?", (res_v1.details["provenance_id"], res_v2.result_id)),
            ("UPDATE earth SET approval_id = ? WHERE memory_id = ?", (res_v1.details["approval_id"], res_v2.result_id)),
            ("UPDATE earth SET created_at = '2000-01-01T00:00:00Z' WHERE memory_id = ?", (res_v2.result_id,)),
            # Re-pointing superseded_by on an already-superseded row must fail
            ("UPDATE earth SET superseded_by = NULL WHERE memory_id = ?", (res_v1.result_id,)),
            # Self-supersession must fail
            ("UPDATE earth SET superseded_by = memory_id WHERE memory_id = ?", (res_v2.result_id,)),
        ]
        for sql, params in forbidden_updates:
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(sql, params)
    finally:
        conn.close()


def test_water_hard_delete_blocked_by_trigger(
    router: MemoryRouter, db_path: Path
) -> None:
    res = router.ingest_water(
        request_id="req-water-nodel-1",
        content="Observed transient timeout during cold start.",
        source_agent="dev-agent-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=[OperationalTag.BLOCKER],
    )
    conn = open_connection(db_path, read_only=False)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="hard-deleted"):
            conn.execute("DELETE FROM water WHERE event_id = ?", (res.result_id,))
    finally:
        conn.close()


def test_append_only_ledgers_block_update_and_delete(
    router: MemoryRouter, db_path: Path
) -> None:
    earth_res = router.promote_to_earth(
        request_id="req-ledger-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="ledger.test",
        content="Append-only verification record.",
        category="governance",
        reason="Seed ledgers for trigger verification",
    )

    conn = open_connection(db_path, read_only=False)
    try:
        # Seed fire_retrieval_log and fire_retrieval_items rows directly to verify triggers
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            """
            INSERT INTO fire_retrieval_log (
                query_id, agent_role, token_budget, tokens_used, tokenizer_id, timestamp
            ) VALUES ('q_1', 'developer', 2048, 512, 'simple-v1', '2026-01-01T00:00:00Z')
            """
        )
        conn.execute(
            """
            INSERT INTO fire_retrieval_items (
                query_id, memory_id, retrieval_rank, relevance_score, source_dimension
            ) VALUES ('q_1', ?, 1, 0.95, 'earth')
            """,
            (earth_res.result_id,),
        )
        conn.execute("COMMIT;")

        append_only_checks = [
            (
                "provenance",
                "UPDATE provenance SET origin = 'tampered' WHERE provenance_id = ?",
                "DELETE FROM provenance WHERE provenance_id = ?",
                (earth_res.details["provenance_id"],),
            ),
            (
                "approvals",
                "UPDATE approvals SET reason = 'tampered' WHERE approval_id = ?",
                "DELETE FROM approvals WHERE approval_id = ?",
                (earth_res.details["approval_id"],),
            ),
            (
                "audit_events",
                "UPDATE audit_events SET event_type = 'tampered' WHERE audit_id = ?",
                "DELETE FROM audit_events WHERE audit_id = ?",
                (earth_res.details["audit_id"],),
            ),
            (
                "write_requests",
                "UPDATE write_requests SET payload_hash = 'tampered' WHERE request_id = ?",
                "DELETE FROM write_requests WHERE request_id = ?",
                ("req-ledger-1",),
            ),
            (
                "fire_retrieval_log",
                "UPDATE fire_retrieval_log SET tokens_used = 0 WHERE query_id = ?",
                "DELETE FROM fire_retrieval_log WHERE query_id = ?",
                ("q_1",),
            ),
            (
                "fire_retrieval_items",
                "UPDATE fire_retrieval_items SET relevance_score = 0.0 WHERE query_id = ?",
                "DELETE FROM fire_retrieval_items WHERE query_id = ?",
                ("q_1",),
            ),
        ]

        for table, update_sql, delete_sql, params in append_only_checks:
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(update_sql, params)
            with pytest.raises(sqlite3.IntegrityError, match="append-only"):
                conn.execute(delete_sql, params)
    finally:
        conn.close()


def test_fts5_tables_stay_in_sync_on_insert_and_water_update(
    router: MemoryRouter, db_path: Path
) -> None:
    earth_res = router.promote_to_earth(
        request_id="req-fts-earth-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="sqlite.wal.protocol",
        content="Always run SQLite in WAL mode with FULL synchronous durability.",
        category="storage_playbook",
        reason="Verified storage invariant",
    )
    water_res = router.ingest_water(
        request_id="req-fts-water-1",
        content="Encountered flaky network retry during sandbox bootstrap.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=[OperationalTag.WORKAROUND, OperationalTag.BLOCKER],
        task_category="bootstrap",
    )

    earth_hits = router.search_earth_fts("durability")
    assert [r.memory_id for r in earth_hits] == [earth_res.result_id]

    water_hits = router.search_water_fts("bootstrap")
    assert [r.event_id for r in water_hits] == [water_res.result_id]

    # Verify water_fts AFTER UPDATE trigger stays synchronized when a mutable Water row updates
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "UPDATE water SET content = 'Resolved bootstrap with deterministic offline cache.' WHERE event_id = ?",
            (water_res.result_id,),
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()

    assert router.search_water_fts("flaky") == []
    updated_hits = router.search_water_fts("deterministic")
    assert [r.event_id for r in updated_hits] == [water_res.result_id]
