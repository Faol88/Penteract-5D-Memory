"""Penteract v1.2.0 Step 5A tests: Air models, air_edges schema/triggers & 1.1.0 -> 1.2.0 migration."""

from __future__ import annotations

import hashlib
from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    AirEdgeRecord,
    AirEdgeType,
    CURRENT_SCHEMA_VERSION,
    MemoryConfig,
    MemoryRouter,
    MigrationError,
    MigrationIntegrityError,
    OperationalTag,
    VerificationStatus,
    get_migration_history,
    get_schema_version,
    migrate_database,
    verify_live_schema,
)
from memory5d.storage.database import open_connection
from memory5d.storage.migrations import (
    BASELINE_1_0_0_MIGRATION,
    DEFAULT_MIGRATIONS,
    EXPECTED_1_2_0_EXPRESSION_INDEXES,
    FROZEN_V1_0_0_SCHEMA_SHA256,
    MIGRATION_1_0_0_TO_1_1_0,
    MIGRATION_1_1_0_TO_1_2_0,
    Migration,
    split_sql_statements,
    verify_applied_checksums,
)

V1_0_0_SCHEMA_FIXTURE = Path(__file__).parent / "fixtures" / "schema_v1_0_0.sql"


def _seed_v1_0_0_db(db_path: Path) -> tuple[str, str]:
    """Create a genuine v1.0.0 database populated with 1 Earth and 1 Water record."""
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("BEGIN EXCLUSIVE;")
        for stmt in split_sql_statements(V1_0_0_SCHEMA_FIXTURE.read_text(encoding="utf-8")):
            conn.execute(stmt)
        now = "2026-12-16T00:00:00.000Z"
        conn.execute(
            "INSERT INTO provenance VALUES ('prov_e1', 'test', 'seed', 'qc-1', 'manual', ?, ?)",
            (now, now),
        )
        conn.execute(
            "INSERT INTO approvals VALUES ('appr_e1', 'qc-1', 'approved', 'earth', 'mem_e1', 'verified', ?)",
            (now,),
        )
        conn.execute(
            """
            INSERT INTO earth (
                memory_id, logical_memory_id, topic_key, content, content_hash,
                category, trust_level, confidence, verification_status, version,
                is_deleted, provenance_id, approval_id, created_at, updated_at, superseded_by
            ) VALUES (
                'mem_e1', 'lmem_e1', 'core.rule', 'Canonical rule alpha', ?,
                'architecture', 'verified_anchor', 1.0, 'verified', 1,
                0, 'prov_e1', 'appr_e1', ?, ?, NULL
            )
            """,
            (hashlib.sha256(b"Canonical rule alpha").hexdigest(), now, now),
        )
        conn.execute(
            "INSERT INTO provenance VALUES ('prov_w1', 'test', 'seed', 'dev-1', NULL, NULL, ?)",
            (now,),
        )
        conn.execute(
            """
            INSERT INTO water (
                event_id, content, content_hash, verification_status,
                operational_tags, source_agent, task_category, session_id,
                status, provenance_id, is_deleted, timestamp
            ) VALUES (
                'wat_w1', 'Operational observation alpha', ?, 'unverified',
                '["untested"]', 'dev-1', 'runtime', 'sess-1',
                'active', 'prov_w1', 0, ?
            )
            """,
            (hashlib.sha256(b"Operational observation alpha").hexdigest(), now),
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()
    return "mem_e1", "wat_w1"


def _seed_fresh_1_2_0_with_nodes(db_path: Path) -> tuple[str, str, str, str]:
    """Initialize a fresh 1.2.0 DB via MemoryRouter and return (earth1, earth2, water1, water2)."""
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1 = router.promote_to_earth(
            request_id="req-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Earth anchor one",
            category="architecture",
            reason="Initial verified anchor 1",
            topic_key="air.test.e1",
        ).result_id
        e2 = router.promote_to_earth(
            request_id="req-e2",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Earth anchor two",
            category="architecture",
            reason="Initial verified anchor 2",
            topic_key="air.test.e2",
        ).result_id
        w1 = router.ingest_water(
            request_id="req-w1",
            content="Water observation one",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            operational_tags=(OperationalTag.UNTESTED,),
        ).result_id
        w2 = router.ingest_water(
            request_id="req-w2",
            content="Water observation two",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            operational_tags=(OperationalTag.BLOCKER,),
        ).result_id
    return e1, e2, w1, w2


def _insert_prov(conn: sqlite3.Connection, prov_id: str) -> None:
    now = "2026-12-25T00:00:00.000Z"
    conn.execute(
        "INSERT INTO provenance VALUES (?, 'test', 'air_test', 'dev-1', NULL, NULL, ?)",
        (prov_id, now),
    )


def _insert_approval(
    conn: sqlite3.Connection,
    approval_id: str,
    *,
    decision: str = "approved",
    target_table: str = "air_edges",
    target_id: str,
) -> None:
    now = "2026-12-25T00:00:00.000Z"
    conn.execute(
        "INSERT INTO approvals VALUES (?, 'qc-1', ?, ?, ?, 'QC review', ?)",
        (approval_id, decision, target_table, target_id, now),
    )


def test_air_models_enum_and_frozen_record() -> None:
    assert [t.value for t in AirEdgeType] == [
        "causes",
        "fixes",
        "corrects",
        "contradicts",
        "supports",
        "relates_to",
    ]
    rec = AirEdgeRecord(
        edge_id="air_001",
        src_earth_id="mem_1",
        src_water_id=None,
        dst_earth_id=None,
        dst_water_id="wat_1",
        edge_type=AirEdgeType.FIXES,
        rationale="Fix documented in Earth resolves Water blocker",
        confidence=0.85,
        verification_status=VerificationStatus.UNVERIFIED,
        provenance_id="prov_1",
        approval_id=None,
        is_deleted=False,
        created_at="2026-12-25T00:00:00.000Z",
        updated_at="2026-12-25T00:00:00.000Z",
    )
    assert rec.edge_type is AirEdgeType.FIXES
    with pytest.raises(AttributeError):
        rec.confidence = 0.99  # type: ignore[misc]


def test_air_edges_schema_constraints_at_raw_sqlite_level(tmp_path: Path) -> None:
    db_path = tmp_path / "air_constraints.db"
    e1, e2, w1, w2 = _seed_fresh_1_2_0_with_nodes(db_path)
    now = "2026-12-25T00:00:00.000Z"

    conn = open_connection(db_path, read_only=False)
    try:
        _insert_prov(conn, "prov_air_1")

        # 1. Dangling FK rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_bad_fk', 'mem_does_not_exist', NULL, ?, NULL,
                    'causes', 'dangling src', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e2, now, now),
            )

        # 2. Empty-string ID rejected (CHECK length > 0)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_empty_id', '', NULL, ?, NULL,
                    'causes', 'empty src', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e2, now, now),
            )

        # 3. Both-NULL or both-non-NULL endpoints rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_both_null', NULL, NULL, ?, NULL,
                    'causes', 'missing src', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e2, now, now),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_both_set', ?, ?, ?, NULL,
                    'causes', 'ambiguous src', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e1, w1, e2, now, now),
            )

        # 4. Self-loops rejected (Earth->Earth and Water->Water)
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_self_e', ?, NULL, ?, NULL,
                    'relates_to', 'self loop earth', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e1, e1, now, now),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_self_w', NULL, ?, NULL, ?,
                    'relates_to', 'self loop water', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (w1, w1, now, now),
            )

        # 5. Invalid edge_type or confidence out of range rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_bad_type', ?, NULL, ?, NULL,
                    'invented_type', 'bad type', 0.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_bad_conf', ?, NULL, ?, NULL,
                    'causes', 'bad conf', 1.5, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )

        # 6. Duplicate active edge blocked by COALESCE unique index; soft-deleted allows re-creation
        conn.execute(
            """
            INSERT INTO air_edges VALUES (
                'air_dup_1', ?, NULL, NULL, ?,
                'fixes', 'first edge', 0.7, 'unverified', 'prov_air_1', NULL, 0, ?, ?
            )
            """,
            (e1, w1, now, now),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_dup_2', ?, NULL, NULL, ?,
                    'fixes', 'duplicate active edge', 0.8, 'unverified', 'prov_air_1', NULL, 0, ?, ?
                )
                """,
                (e1, w1, now, now),
            )
        # Soft-delete air_dup_1 -> re-creating same logical edge with new edge_id succeeds
        conn.execute("UPDATE air_edges SET is_deleted = 1, updated_at = ? WHERE edge_id = 'air_dup_1'", (now,))
        conn.execute(
            """
            INSERT INTO air_edges VALUES (
                'air_dup_3', ?, NULL, NULL, ?,
                'fixes', 'recreated after soft-delete', 0.9, 'unverified', 'prov_air_1', NULL, 0, ?, ?
            )
            """,
            (e1, w1, now, now),
        )

        # 7. Un-deleting (is_deleted 1 -> 0) blocked by trg_air_edges_immutable_fields
        with pytest.raises(sqlite3.IntegrityError, match="write-once is_deleted"):
            conn.execute("UPDATE air_edges SET is_deleted = 0 WHERE edge_id = 'air_dup_1'")

        # 8. Hard delete blocked by trg_air_edges_no_delete
        with pytest.raises(sqlite3.IntegrityError, match="cannot be hard-deleted"):
            conn.execute("DELETE FROM air_edges WHERE edge_id = 'air_dup_3'")

        # 9. Immutable field mutation blocked
        with pytest.raises(sqlite3.IntegrityError, match="immutable columns"):
            conn.execute("UPDATE air_edges SET rationale = 'rewritten' WHERE edge_id = 'air_dup_3'")
        with pytest.raises(sqlite3.IntegrityError, match="immutable columns"):
            conn.execute("UPDATE air_edges SET edge_type = 'causes' WHERE edge_id = 'air_dup_3'")
    finally:
        conn.close()


def test_air_edges_approval_binding_and_write_once_approval_id(tmp_path: Path) -> None:
    db_path = tmp_path / "air_approvals.db"
    e1, e2, w1, _ = _seed_fresh_1_2_0_with_nodes(db_path)
    now = "2026-12-25T00:00:00.000Z"

    conn = open_connection(db_path, read_only=False)
    try:
        _insert_prov(conn, "prov_air_2")

        # 1. verified without approval_id rejected by CHECK constraint
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_ver_no_appr', ?, NULL, ?, NULL,
                    'supports', 'missing approval', 0.9, 'verified', 'prov_air_2', NULL, 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )

        # 2. Wrong decision ('rejected'), wrong target_table ('earth'), wrong target_id rejected on INSERT
        _insert_approval(conn, "appr_rej", decision="rejected", target_table="air_edges", target_id="air_v_bad1")
        with pytest.raises(sqlite3.IntegrityError, match="approved approvals row"):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_v_bad1', ?, NULL, ?, NULL,
                    'supports', 'rejected approval', 0.9, 'verified', 'prov_air_2', 'appr_rej', 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )

        _insert_approval(conn, "appr_tbl", decision="approved", target_table="earth", target_id="air_v_bad2")
        with pytest.raises(sqlite3.IntegrityError, match="approved approvals row"):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_v_bad2', ?, NULL, ?, NULL,
                    'supports', 'wrong table', 0.9, 'verified', 'prov_air_2', 'appr_tbl', 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )

        _insert_approval(conn, "appr_other_id", decision="approved", target_table="air_edges", target_id="air_someone_else")
        with pytest.raises(sqlite3.IntegrityError, match="approved approvals row"):
            conn.execute(
                """
                INSERT INTO air_edges VALUES (
                    'air_v_bad3', ?, NULL, ?, NULL,
                    'supports', 'wrong target_id', 0.9, 'verified', 'prov_air_2', 'appr_other_id', 0, ?, ?
                )
                """,
                (e1, e2, now, now),
            )

        # 3. Valid bound approval accepted on INSERT
        _insert_approval(conn, "appr_ok_1", decision="approved", target_table="air_edges", target_id="air_v_ok")
        conn.execute(
            """
            INSERT INTO air_edges VALUES (
                'air_v_ok', ?, NULL, ?, NULL,
                'supports', 'valid verified edge', 0.95, 'verified', 'prov_air_2', 'appr_ok_1', 0, ?, ?
            )
            """,
            (e1, e2, now, now),
        )

        # 4. Write-once approval_id cannot be overwritten once set
        _insert_approval(conn, "appr_ok_2", decision="approved", target_table="air_edges", target_id="air_v_ok")
        with pytest.raises(sqlite3.IntegrityError, match="write-once approval_id"):
            conn.execute(
                "UPDATE air_edges SET approval_id = 'appr_ok_2' WHERE edge_id = 'air_v_ok'"
            )

        # 5. Unverified -> verified via UPDATE requires bound approval (rejects mismatched, accepts bound)
        conn.execute(
            """
            INSERT INTO air_edges VALUES (
                'air_u_to_v', ?, NULL, NULL, ?,
                'corrects', 'promoted via update', 0.8, 'unverified', 'prov_air_2', NULL, 0, ?, ?
            )
            """,
            (e1, w1, now, now),
        )
        with pytest.raises(sqlite3.IntegrityError, match="approved approvals row"):
            conn.execute(
                "UPDATE air_edges SET verification_status = 'verified', approval_id = 'appr_other_id' WHERE edge_id = 'air_u_to_v'"
            )
        _insert_approval(conn, "appr_u_to_v", decision="approved", target_table="air_edges", target_id="air_u_to_v")
        conn.execute(
            "UPDATE air_edges SET verification_status = 'verified', approval_id = 'appr_u_to_v', updated_at = ? WHERE edge_id = 'air_u_to_v'",
            (now,),
        )
        row = conn.execute(
            "SELECT verification_status, approval_id FROM air_edges WHERE edge_id = 'air_u_to_v'"
        ).fetchone()
        assert row["verification_status"] == "verified"
        assert row["approval_id"] == "appr_u_to_v"
    finally:
        conn.close()


def test_migration_1_1_0_to_1_2_0_and_full_1_0_0_to_1_2_0_chain(tmp_path: Path) -> None:
    # 1. Seed a genuine 1.0.0 DB and first migrate ONLY to 1.1.0
    db_stepwise = tmp_path / "stepwise.db"
    e1, w1 = _seed_v1_0_0_db(db_stepwise)
    r11 = migrate_database(
        db_stepwise,
        migrations=(MIGRATION_1_0_0_TO_1_1_0,),
        target_version="1.1.0",
    )
    assert r11.from_version == "1.0.0"
    assert r11.to_version == "1.1.0"
    assert r11.applied_versions == ("1.1.0",)
    assert get_schema_version(db_stepwise) == "1.1.0"

    # Now migrate 1.1.0 -> 1.2.0 using DEFAULT_MIGRATIONS
    r12 = migrate_database(db_stepwise, target_version="1.2.0")
    assert r12.from_version == "1.1.0"
    assert r12.to_version == "1.2.0"
    assert r12.applied_versions == ("1.2.0",)
    assert r12.backup_path is not None and r12.backup_path.exists()
    assert get_schema_version(db_stepwise) == "1.2.0"
    assert [h.version for h in get_migration_history(db_stepwise)] == ["1.0.0", "1.1.0", "1.2.0"]

    # 2. Seed a fresh 1.0.0 DB and migrate directly 1.0.0 -> 1.1.0 -> 1.2.0 in one call
    db_direct = tmp_path / "direct_chain.db"
    _seed_v1_0_0_db(db_direct)
    r_chain = migrate_database(db_direct, target_version="1.2.0")
    assert r_chain.from_version == "1.0.0"
    assert r_chain.to_version == "1.2.0"
    assert r_chain.applied_versions == ("1.1.0", "1.2.0")
    assert [h.version for h in get_migration_history(db_direct)] == ["1.0.0", "1.1.0", "1.2.0"]

    # 3. Verify existing data preserved + verify_live_schema & checksums pass on both
    for p in (db_stepwise, db_direct):
        ro = open_connection(p, read_only=True)
        try:
            assert ro.execute("SELECT COUNT(*) FROM earth WHERE memory_id = ?", (e1,)).fetchone()[0] == 1
            assert ro.execute("SELECT COUNT(*) FROM water WHERE event_id = ?", (w1,)).fetchone()[0] == 1
            assert len(verify_applied_checksums(ro, current_version="1.2.0")) == 3
            verify_live_schema(ro, expected_version="1.2.0")
        finally:
            ro.close()

    # 4. Idempotent no-op re-run on 1.2.0
    r_noop = migrate_database(db_direct, target_version="1.2.0")
    assert r_noop.already_up_to_date is True
    assert r_noop.applied_versions == ()
    assert r_noop.backup_path is None


def test_migration_1_1_0_to_1_2_0_pre_commit_failure_rolls_back(tmp_path: Path) -> None:
    db_path = tmp_path / "rollback_120.db"
    _seed_v1_0_0_db(db_path)
    migrate_database(db_path, migrations=(MIGRATION_1_0_0_TO_1_1_0,), target_version="1.1.0")
    assert get_schema_version(db_path) == "1.1.0"

    def _boom(conn: sqlite3.Connection) -> None:
        raise RuntimeError("simulated mid-1.2.0 failure")

    broken_120 = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Broken 1.2.0 step",
        sql=MIGRATION_1_1_0_TO_1_2_0.sql,
        step=_boom,
        step_signature="boom-v1",
    )
    with pytest.raises(MigrationError, match="rolled back"):
        migrate_database(db_path, migrations=(MIGRATION_1_0_0_TO_1_1_0, broken_120), target_version="1.2.0")

    # DB must remain cleanly at 1.1.0 with no air_edges table left behind
    assert get_schema_version(db_path) == "1.1.0"
    ro = open_connection(db_path, read_only=True)
    try:
        tbl = ro.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='air_edges'").fetchone()
        assert tbl is None
        assert [h.version for h in get_migration_history(db_path)] == ["1.0.0", "1.1.0"]
    finally:
        ro.close()


def test_verify_live_schema_detects_tampered_expression_index_and_xinfo_cid_minus_2(tmp_path: Path) -> None:
    db_path = tmp_path / "expr_idx.db"
    _seed_fresh_1_2_0_with_nodes(db_path)

    # Confirm SQLite reports cid == -2 and name IS NULL for idx_air_edges_unique_active
    conn = open_connection(db_path, read_only=False)
    try:
        assert "idx_air_edges_unique_active" in EXPECTED_1_2_0_EXPRESSION_INDEXES
        xrows = conn.execute("PRAGMA index_xinfo('idx_air_edges_unique_active');").fetchall()
        assert any(int(r[1]) == -2 and r[2] is None for r in xrows)

        # Clean DB passes
        verify_live_schema(conn, expected_version=CURRENT_SCHEMA_VERSION)

        # Tamper with expression index DDL (change sentinel '' to 'X' — still cid=-2, name=NULL in index_xinfo!)
        conn.execute("DROP INDEX idx_air_edges_unique_active;")
        conn.execute(
            """
            CREATE UNIQUE INDEX idx_air_edges_unique_active
                ON air_edges (
                    COALESCE(src_earth_id, 'X'),
                    COALESCE(src_water_id, ''),
                    COALESCE(dst_earth_id, ''),
                    COALESCE(dst_water_id, ''),
                    edge_type
                )
                WHERE is_deleted = 0;
            """
        )
        with pytest.raises(MigrationIntegrityError, match="expression index 'idx_air_edges_unique_active'"):
            verify_live_schema(conn, expected_version=CURRENT_SCHEMA_VERSION)
    finally:
        conn.close()


def test_v1_0_0_and_v1_1_0_frozen_anchors_unchanged() -> None:
    assert FROZEN_V1_0_0_SCHEMA_SHA256 == "e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d"
    assert BASELINE_1_0_0_MIGRATION.version == "1.0.0"
    assert MIGRATION_1_0_0_TO_1_1_0.version == "1.1.0"
    assert MIGRATION_1_0_0_TO_1_1_0.from_version == "1.0.0"
    assert DEFAULT_MIGRATIONS[:2] == (MIGRATION_1_0_0_TO_1_1_0, MIGRATION_1_1_0_TO_1_2_0)
