"""Step 6A tests: Fifth Dimension models, SQLite schema/triggers, and 1.2.0 -> 1.3.0 migration."""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    AirEdgeType,
    CURRENT_SCHEMA_VERSION,
    GovernanceProposalRecord,
    MemoryConfig,
    MemoryLifecycleState,
    MemoryRouter,
    MemorySuppressionRecord,
    MigrationError,
    MigrationIntegrityError,
    ProposalStatus,
    ProposalType,
    VerificationStatus,
    get_migration_history,
    get_schema_version,
    migrate_database,
    verify_live_schema,
)
from memory5d.storage.database import open_connection
from memory5d.storage.migrations import (
    BASELINE_1_0_0_MIGRATION,
    FROZEN_V1_0_0_SCHEMA_SHA256,
    MIGRATION_1_0_0_TO_1_1_0,
    MIGRATION_1_1_0_TO_1_2_0,
    MIGRATION_1_2_0_TO_1_3_0,
    MIGRATION_1_3_0_TO_1_3_1,
    Migration,
    verify_applied_checksums,
)

FIXTURE_V1_0_0_SQL = Path(__file__).parent / "fixtures" / "schema_v1_0_0.sql"


def _seed_v1_0_0_db(db_path: Path) -> None:
    conn = open_connection(db_path, read_only=False)
    try:
        conn.executescript(FIXTURE_V1_0_0_SQL.read_text(encoding="utf-8"))
        conn.execute(
            """
            INSERT INTO provenance (
                provenance_id, source_type, origin, agent_id,
                verification_method, verified_at, created_at
            ) VALUES ('prov_v1', 'qc_promotion', 'seed', 'qc-1', 'review', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z')
            """
        )
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_v1', 'qc-1', 'approved', 'earth', 'mem_v1', 'seed', '2026-01-01T00:00:00.000Z')
            """
        )
        conn.execute(
            """
            INSERT INTO earth (
                memory_id, logical_memory_id, topic_key, content, content_hash,
                category, trust_level, confidence, verification_status, version,
                is_deleted, provenance_id, approval_id, created_at, updated_at, superseded_by
            ) VALUES (
                'mem_v1', 'lmem_v1', 'seed.v1', 'Frozen v1.0.0 Earth anchor', 'hash_e1',
                'core', 'verified', 1.0, 'verified', 1,
                0, 'prov_v1', 'appr_v1', '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO water (
                event_id, content, content_hash, verification_status, operational_tags,
                source_agent, task_category, qc_outcome, retry_count, session_id,
                status, provenance_id, is_deleted, timestamp
            ) VALUES (
                'wat_v1', 'Frozen v1.0.0 Water log', 'hash_w1', 'unverified', '["blocker"]',
                'dev-1', 'core', NULL, 0, 'sess-1',
                'active', 'prov_v1', 0, '2026-01-01T00:00:00.000Z'
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 1. Domain Models & Enums
# ---------------------------------------------------------------------------
def test_fifth_dim_models_and_enums() -> None:
    assert CURRENT_SCHEMA_VERSION == "1.3.1"
    assert [s.value for s in MemoryLifecycleState] == ["retain", "suppress", "retire"]
    assert [t.value for t in ProposalType] == [
        "promote_to_earth",
        "supersede_earth",
        "suppress_memory",
        "unsuppress_memory",
        "retire_memory",
        "verify_air_edge",
        "flag_contradiction",
    ]
    assert [s.value for s in ProposalStatus] == [
        "pending",
        "approved",
        "rejected",
        "expired",
        "superseded",
    ]

    sup = MemorySuppressionRecord(
        suppression_id="sup_1",
        earth_id="mem_1",
        water_id=None,
        air_edge_id=None,
        is_active=True,
        reason="stale noise",
        actor_id="qc-1",
        provenance_id="prov_1",
        approval_id="appr_1",
        created_at="2026-12-25T00:00:00.000Z",
        updated_at="2026-12-25T00:00:00.000Z",
        lifted_at=None,
        lifted_by=None,
        lifted_approval_id=None,
        lifted_reason=None,
    )
    prop = GovernanceProposalRecord(
        proposal_id="prop_1",
        proposal_type=ProposalType.PROMOTE_TO_EARTH,
        dedup_hash="abc123",
        topic_key="storage.wal",
        target_dimension="water",
        target_id="wat_1",
        evidence_ids=("wat_1",),
        proposed_payload={"content": "verified fact"},
        confidence=0.9,
        priority=80,
        status=ProposalStatus.PENDING,
        proposer_id="dev-1",
        proposer_role=ActorRole.DEVELOPER,
        provenance_id="prov_1",
        decision_approval_id=None,
        decision_reason=None,
        created_at="2026-12-25T00:00:00.000Z",
        updated_at="2026-12-25T00:00:00.000Z",
        decided_at=None,
    )
    assert sup.is_active is True
    assert prop.status is ProposalStatus.PENDING


# ---------------------------------------------------------------------------
# 2. memory_suppressions Constraints & Triggers (Raw SQLite Level)
# ---------------------------------------------------------------------------
def test_memory_suppressions_constraints_and_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "suppressions.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1 = router.promote_to_earth(
            request_id="s-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Earth anchor for suppression tests",
            category="core",
            reason="seed",
            topic_key="sup.e1",
        ).result_id
        w1 = router.ingest_water(
            request_id="s-w1",
            content="Water observation for suppression tests",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id
        air_ver = router.create_air_edge(
            request_id="s-air-ver",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="verified air edge",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="approved",
        )
        air_unv = router.create_air_edge(
            request_id="s-air-unv",
            src_dimension="water",
            src_id=w1,
            dst_dimension="earth",
            dst_id=e1,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="unverified air edge",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

    conn = open_connection(db_path, read_only=False)
    try:
        prov_id = conn.execute("SELECT provenance_id FROM provenance LIMIT 1").fetchone()[0]
        ts = "2026-12-25T00:00:00.000Z"

        # Exclusive target FK check: 0 targets or 2 targets rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_zero', NULL, NULL, NULL, 1, 'bad', 'qc-1', ?, NULL, ?, ?)
                """,
                (prov_id, ts, ts),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_two', ?, ?, NULL, 1, 'bad', 'qc-1', ?, NULL, ?, ?)
                """,
                (e1, w1, prov_id, ts, ts),
            )

        # Empty-string target ID rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_empty', NULL, '', NULL, 1, 'bad', 'qc-1', ?, NULL, ?, ?)
                """,
                (prov_id, ts, ts),
            )

        # Earth suppression without approval_id rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_e_noappr', ?, NULL, NULL, 1, 'no appr', 'qc-1', ?, NULL, ?, ?)
                """,
                (e1, prov_id, ts, ts),
            )

        # Approval binding: wrong target_table / wrong decision / wrong target_id rejected
        earth_appr = conn.execute(
            "SELECT approval_id FROM approvals WHERE target_table = 'earth' LIMIT 1"
        ).fetchone()[0]
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_e_wrongtbl', ?, NULL, NULL, 1, 'wrong tbl', 'qc-1', ?, ?, ?, ?)
                """,
                (e1, prov_id, earth_appr, ts, ts),
            )

        # Valid Earth suppression with bound approval succeeds
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_sup_e1', 'qc-1', 'approved', 'memory_suppressions', 'sup_e1', 'ok', ?)
            """,
            (ts,),
        )
        conn.execute(
            """
            INSERT INTO memory_suppressions (
                suppression_id, earth_id, water_id, air_edge_id, is_active,
                reason, actor_id, provenance_id, approval_id, created_at, updated_at
            ) VALUES ('sup_e1', ?, NULL, NULL, 1, 'hide noisy earth', 'qc-1', ?, 'appr_sup_e1', ?, ?)
            """,
            (e1, prov_id, ts, ts),
        )

        # Duplicate simultaneous active suppression blocked by COALESCE unique index
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_sup_e1_dup', 'qc-1', 'approved', 'memory_suppressions', 'sup_e1_dup', 'dup', ?)
            """,
            (ts,),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_e1_dup', ?, NULL, NULL, 1, 'dup', 'qc-1', ?, 'appr_sup_e1_dup', ?, ?)
                """,
                (e1, prov_id, ts, ts),
            )

        # Lifting Earth suppression without lifted_approval_id rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                UPDATE memory_suppressions
                SET is_active = 0, lifted_at = ?, lifted_by = 'qc-1', updated_at = ?
                WHERE suppression_id = 'sup_e1'
                """,
                (ts, ts),
            )

        # Valid Earth lift with bound lifted_approval_id succeeds
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_lift_e1', 'qc-1', 'approved', 'memory_suppressions', 'sup_e1', 'lift', ?)
            """,
            (ts,),
        )
        conn.execute(
            """
            UPDATE memory_suppressions
            SET is_active = 0, lifted_at = ?, lifted_by = 'qc-1',
                lifted_approval_id = 'appr_lift_e1', lifted_reason = 'restored', updated_at = ?
            WHERE suppression_id = 'sup_e1'
            """,
            (ts, ts),
        )

        # Re-activating lifted suppression (0 -> 1) blocked; re-suppressing via NEW row succeeds
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE memory_suppressions SET is_active = 1, lifted_at = NULL WHERE suppression_id = 'sup_e1'"
            )
        conn.execute(
            """
            INSERT INTO memory_suppressions (
                suppression_id, earth_id, water_id, air_edge_id, is_active,
                reason, actor_id, provenance_id, approval_id, created_at, updated_at
            ) VALUES ('sup_e1_dup', ?, NULL, NULL, 1, 're-suppressed via new row', 'qc-1', ?, 'appr_sup_e1_dup', ?, ?)
            """,
            (e1, prov_id, ts, ts),
        )

        # Verified Air edge requires approval_id on suppress AND lifted_approval_id on lift
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id, created_at, updated_at
                ) VALUES ('sup_airv_noappr', NULL, NULL, ?, 1, 'no appr', 'qc-1', ?, NULL, ?, ?)
                """,
                (air_ver.edge_id, prov_id, ts, ts),
            )
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_sup_airv', 'qc-1', 'approved', 'memory_suppressions', 'sup_airv', 'ok', ?)
            """,
            (ts,),
        )
        conn.execute(
            """
            INSERT INTO memory_suppressions (
                suppression_id, earth_id, water_id, air_edge_id, is_active,
                reason, actor_id, provenance_id, approval_id, created_at, updated_at
            ) VALUES ('sup_airv', NULL, NULL, ?, 1, 'suppress verified air', 'qc-1', ?, 'appr_sup_airv', ?, ?)
            """,
            (air_ver.edge_id, prov_id, ts, ts),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                UPDATE memory_suppressions
                SET is_active = 0, lifted_at = ?, lifted_by = 'qc-1', updated_at = ?
                WHERE suppression_id = 'sup_airv'
                """,
                (ts, ts),
            )

        # Unverified Air edge can be suppressed without approval_id
        conn.execute(
            """
            INSERT INTO memory_suppressions (
                suppression_id, earth_id, water_id, air_edge_id, is_active,
                reason, actor_id, provenance_id, approval_id, created_at, updated_at
            ) VALUES ('sup_airu', NULL, NULL, ?, 1, 'suppress unverified air', 'mgr-1', ?, NULL, ?, ?)
            """,
            (air_unv.edge_id, prov_id, ts, ts),
        )

        # Hard DELETE and immutable field mutation blocked
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM memory_suppressions WHERE suppression_id = 'sup_airu'")
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE memory_suppressions SET reason = 'tampered' WHERE suppression_id = 'sup_airu'"
            )

        # trg_earth_immutable_fields remains completely intact
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("UPDATE earth SET content = 'mutated' WHERE memory_id = ?", (e1,))
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 3. governance_proposals Constraints & Triggers (Raw SQLite Level)
# ---------------------------------------------------------------------------
def test_governance_proposals_constraints_and_triggers(tmp_path: Path) -> None:
    db_path = tmp_path / "proposals.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        router.ingest_water(
            request_id="p-w1",
            content="Candidate observation",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

    conn = open_connection(db_path, read_only=False)
    try:
        prov_id = conn.execute("SELECT provenance_id FROM provenance LIMIT 1").fetchone()[0]
        ts = "2026-12-25T00:00:00.000Z"

        # Invalid (proposal_type, target_dimension) combos rejected
        invalid_combos = [
            ("promote_to_earth", "earth"),
            ("promote_to_earth", "air"),
            ("supersede_earth", "water"),
            ("supersede_earth", "air"),
            ("verify_air_edge", "earth"),
            ("verify_air_edge", "water"),
        ]
        for idx, (ptype, tdim) in enumerate(invalid_combos):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO governance_proposals (
                        proposal_id, proposal_type, dedup_hash, topic_key, target_dimension,
                        target_id, evidence_ids_json, proposed_payload_json, confidence,
                        priority, status, proposer_id, proposer_role, provenance_id,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, NULL, ?, 'id_1', '["id_1"]', '{}', 0.8, 50, 'pending', 'dev-1', 'developer', ?, ?, ?)
                    """,
                    (f"prop_bad_{idx}", ptype, f"dh_bad_{idx}", tdim, prov_id, ts, ts),
                )

        # Valid pending proposal succeeds
        conn.execute(
            """
            INSERT INTO governance_proposals (
                proposal_id, proposal_type, dedup_hash, topic_key, target_dimension,
                target_id, evidence_ids_json, proposed_payload_json, confidence,
                priority, status, proposer_id, proposer_role, provenance_id,
                created_at, updated_at
            ) VALUES (
                'prop_1', 'promote_to_earth', 'dh_unique_1', 'topic.a', 'water',
                'wat_1', '["wat_1"]', '{"content":"x"}', 0.9,
                75, 'pending', 'dev-1', 'developer', ?, ?, ?
            )
            """,
            (prov_id, ts, ts),
        )

        # Duplicate pending dedup_hash rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO governance_proposals (
                    proposal_id, proposal_type, dedup_hash, topic_key, target_dimension,
                    target_id, evidence_ids_json, proposed_payload_json, confidence,
                    priority, status, proposer_id, proposer_role, provenance_id,
                    created_at, updated_at
                ) VALUES (
                    'prop_dup', 'promote_to_earth', 'dh_unique_1', 'topic.a', 'water',
                    'wat_1', '["wat_1"]', '{"content":"x"}', 0.9,
                    75, 'pending', 'dev-1', 'developer', ?, ?, ?
                )
                """,
                (prov_id, ts, ts),
            )

        # Approving without decision_approval_id rejected
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE governance_proposals SET status = 'approved', decided_at = ?, updated_at = ? WHERE proposal_id = 'prop_1'",
                (ts, ts),
            )

        # Approval binding: decision mismatch ('rejected' approval for 'approved' status) rejected
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_prop_rej', 'qc-1', 'rejected', 'governance_proposals', 'prop_1', 'no', ?)
            """,
            (ts,),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                UPDATE governance_proposals
                SET status = 'approved', decision_approval_id = 'appr_prop_rej', decided_at = ?, updated_at = ?
                WHERE proposal_id = 'prop_1'
                """,
                (ts, ts),
            )

        # Valid rejection with matching approval succeeds
        conn.execute(
            """
            UPDATE governance_proposals
            SET status = 'rejected', decision_approval_id = 'appr_prop_rej',
                decision_reason = 'insufficient evidence', decided_at = ?, updated_at = ?
            WHERE proposal_id = 'prop_1'
            """,
            (ts, ts),
        )

        # Terminal status immutability: cannot reopen rejected proposal back to pending
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE governance_proposals SET status = 'pending', updated_at = ? WHERE proposal_id = 'prop_1'",
                (ts,),
            )

        # Once resolved, same dedup_hash CAN be submitted as a new pending proposal
        conn.execute(
            """
            INSERT INTO governance_proposals (
                proposal_id, proposal_type, dedup_hash, topic_key, target_dimension,
                target_id, evidence_ids_json, proposed_payload_json, confidence,
                priority, status, proposer_id, proposer_role, provenance_id,
                created_at, updated_at
            ) VALUES (
                'prop_2', 'promote_to_earth', 'dh_unique_1', 'topic.a', 'water',
                'wat_1', '["wat_1"]', '{"content":"x"}', 0.9,
                75, 'pending', 'dev-1', 'developer', ?, ?, ?
            )
            """,
            (prov_id, ts, ts),
        )

        # Hard DELETE blocked
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM governance_proposals WHERE proposal_id = 'prop_1'")
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 4. Migrations (1.2.0 -> 1.3.0 & 1.0.0 -> 1.1.0 -> 1.2.0 -> 1.3.0), Rollback & Tamper Detection
# ---------------------------------------------------------------------------
def test_migrations_full_chain_preservation_idempotency_and_rollback(tmp_path: Path) -> None:
    # 4a. Full chain 1.0.0 -> 1.1.0 -> 1.2.0 -> 1.3.0 -> 1.3.1
    db_full = tmp_path / "full_chain.db"
    _seed_v1_0_0_db(db_full)
    report = migrate_database(db_full)
    assert report.from_version == "1.0.0"
    assert report.to_version == "1.3.1"
    assert report.applied_versions == ("1.1.0", "1.2.0", "1.3.0", "1.3.1")
    assert report.already_up_to_date is False

    # Idempotent no-op re-run
    rerun = migrate_database(db_full)
    assert rerun.already_up_to_date is True
    assert rerun.applied_versions == ()

    assert get_schema_version(db_full) == "1.3.1"
    history = get_migration_history(db_full)
    assert [h.version for h in history] == ["1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.3.1"]
    assert history[0].checksum == BASELINE_1_0_0_MIGRATION.checksum
    assert history[1].checksum == MIGRATION_1_0_0_TO_1_1_0.checksum
    assert history[2].checksum == MIGRATION_1_1_0_TO_1_2_0.checksum
    assert history[3].checksum == MIGRATION_1_2_0_TO_1_3_0.checksum
    assert history[4].checksum == MIGRATION_1_3_0_TO_1_3_1.checksum

    conn = open_connection(db_full, read_only=True)
    try:
        verify_applied_checksums(conn)
        verify_live_schema(conn, expected_version="1.3.1")
        assert conn.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM water").fetchone()[0] == 1
    finally:
        conn.close()

    # 4b. Direct 1.2.0 -> 1.3.0 preserving Earth, Water, Provenance, and Air data
    db_120 = tmp_path / "from_120.db"
    _seed_v1_0_0_db(db_120)
    r120 = migrate_database(db_120, target_version="1.2.0")
    assert r120.to_version == "1.2.0"

    # Insert an Air edge while at 1.2.0
    c120 = open_connection(db_120, read_only=False)
    try:
        c120.execute(
            """
            INSERT INTO air_edges (
                edge_id, src_earth_id, src_water_id, dst_earth_id, dst_water_id,
                edge_type, rationale, confidence, verification_status,
                provenance_id, approval_id, is_deleted, created_at, updated_at
            ) VALUES (
                'air_pre130', 'mem_v1', NULL, NULL, 'wat_v1',
                'supports', 'pre-1.3.0 air edge', 0.8, 'unverified',
                'prov_v1', NULL, 0, '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z'
            )
            """
        )
        c120.commit()
    finally:
        c120.close()

    # Pre-commit rollback test on broken 1.2.0 -> 1.3.0 migration
    broken_130 = Migration(
        version="1.3.0",
        from_version="1.2.0",
        description="Broken 1.3.0",
        sql="CREATE TABLE should_rollback (id TEXT); THIS IS INVALID SQL;",
    )
    with pytest.raises(MigrationError):
        migrate_database(
            db_120,
            migrations=(MIGRATION_1_0_0_TO_1_1_0, MIGRATION_1_1_0_TO_1_2_0, broken_130),
        )
    assert get_schema_version(db_120) == "1.2.0"
    ro_check = open_connection(db_120, read_only=True)
    try:
        assert ro_check.execute("SELECT COUNT(*) FROM air_edges").fetchone()[0] == 1
    finally:
        ro_check.close()

    # Now run real 1.2.0 -> 1.3.0 -> 1.3.1 upgrade
    r130 = migrate_database(db_120, target_version="1.3.0")
    assert r130.from_version == "1.2.0"
    assert r130.to_version == "1.3.0"
    assert r130.applied_versions == ("1.3.0",)

    r131 = migrate_database(db_120)
    assert r131.from_version == "1.3.0"
    assert r131.to_version == "1.3.1"
    assert r131.applied_versions == ("1.3.1",)

    ro131 = open_connection(db_120, read_only=True)
    try:
        verify_applied_checksums(ro131)
        verify_live_schema(ro131, expected_version="1.3.1")
        assert ro131.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == 1
        assert ro131.execute("SELECT COUNT(*) FROM water").fetchone()[0] == 1
        assert ro131.execute("SELECT COUNT(*) FROM air_edges WHERE edge_id = 'air_pre130'").fetchone()[0] == 1
    finally:
        ro131.close()


def test_verify_live_schema_detects_tampered_suppression_expression_index(tmp_path: Path) -> None:
    db_path = tmp_path / "tamper_sup_idx.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    conn = open_connection(db_path, read_only=False)
    try:
        # Verify PRAGMA index_xinfo returns cid=-2, name=None for expression columns
        xinfo = conn.execute("PRAGMA index_xinfo('idx_suppressions_unique_active');").fetchall()
        assert any(int(r[1]) == -2 and r[2] is None for r in xinfo)

        # Tamper with expression index sentinel '' -> 'X' (same index_xinfo, different SQL!)
        conn.execute("DROP INDEX idx_suppressions_unique_active;")
        conn.execute(
            """
            CREATE UNIQUE INDEX idx_suppressions_unique_active
                ON memory_suppressions (
                    COALESCE(earth_id, 'X'),
                    COALESCE(water_id, ''),
                    COALESCE(air_edge_id, '')
                )
                WHERE is_active = 1;
            """
        )
        conn.commit()
        with pytest.raises(MigrationIntegrityError, match="expression index"):
            verify_live_schema(conn, expected_version="1.3.0")
    finally:
        conn.close()


def test_frozen_historical_anchors_unchanged() -> None:
    assert FROZEN_V1_0_0_SCHEMA_SHA256 == (
        "e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d"
    )
    assert BASELINE_1_0_0_MIGRATION.checksum == (
        "e34ef10b7960e8a25e4c5b996450deda60baf2a6da976815b87cc15aab0678d1"
    )
    assert MIGRATION_1_0_0_TO_1_1_0.checksum == (
        "a1ba10857b6e7bf65607cfb5b9c664b75c809820f834e8d643b587412bebdf97"
    )
    assert MIGRATION_1_1_0_TO_1_2_0.checksum == (
        "100a5852972f55bd298cab8a53808cfca5af2f915535234b4f997b87292c0700"
    )
    assert MIGRATION_1_2_0_TO_1_3_0.checksum == (
        "d9f074185946c5b26a8f7d9cb13c1029ce9a154524e4c1bf19ff3cff5402bf2c"
    )


def test_verify_live_schema_detects_tampered_v1_3_1_cursor_indexes(tmp_path: Path) -> None:
    for idx_name in ("idx_water_active_timestamp", "idx_earth_active_created_at"):
        db_path = tmp_path / f"tamper_{idx_name}.db"
        with MemoryRouter(MemoryConfig(db_path=db_path)):
            pass
        conn = open_connection(db_path, read_only=False)
        try:
            verify_live_schema(conn, expected_version="1.3.1")
            conn.execute(f"DROP INDEX {idx_name};")
            conn.commit()
            with pytest.raises(MigrationIntegrityError, match=idx_name):
                verify_live_schema(conn, expected_version="1.3.1")
        finally:
            conn.close()
