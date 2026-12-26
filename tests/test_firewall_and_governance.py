"""Milestone 1 tests: Memory Integrity Firewall, access control, tags, conflicts, and governance."""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    FirewallViolationError,
    MemoryRouter,
    OperationalTag,
    ValidationError,
    VerificationStatus,
)
from memory5d.storage.database import open_connection


@pytest.mark.parametrize(
    "actor_id,actor_role",
    [
        ("dev-01", ActorRole.DEVELOPER),
        ("res-01", ActorRole.RESEARCH),
        ("mgr-01", ActorRole.MANAGER),
        ("cre-01", ActorRole.CREATIVE),
        ("agt-01", ActorRole.AGENT),
        ("anon", "anonymous"),
        ("hacker", "admin"),
        ("", "qc_agent"),
        ("ghost", None),
    ],
)
def test_unauthorized_actors_blocked_from_earth_and_audited(
    router: MemoryRouter,
    db_path: Path,
    actor_id: str,
    actor_role: ActorRole | str | None,
) -> None:
    with pytest.raises(FirewallViolationError):
        router.promote_to_earth(
            request_id=f"req-unauth-{actor_id}-{actor_role}",
            actor_id=actor_id,
            actor_role=actor_role,  # type: ignore[arg-type]
            topic_key="security.bypass",
            content="Unauthorized attempt to write directly to Earth.",
            category="security",
            reason="Should be blocked by firewall",
        )

    assert router.list_active_earth() == []

    # Verify 0 rows in earth and approvals, and 1 permanent firewall_block audit event
    conn = open_connection(db_path, read_only=True)
    try:
        assert conn.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM write_requests").fetchone()[0] == 0
    finally:
        conn.close()

    blocks = router.list_audit_events(event_type="firewall_block")
    assert len(blocks) == 1
    assert blocks[0].details["operation_type"] == "promote_to_earth"


def test_unauthorized_supersede_and_soft_delete_blocked_and_audited(
    router: MemoryRouter,
) -> None:
    v1 = router.promote_to_earth(
        request_id="req-seed-earth-1",
        actor_id="qc-lead",
        actor_role=ActorRole.QC_AGENT,
        topic_key="policy.data_retention",
        content="Never hard-delete Earth records.",
        category="policy",
        reason="Initial verified policy",
    )

    with pytest.raises(FirewallViolationError):
        router.supersede_earth(
            request_id="req-unauth-sup-1",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            supersedes_memory_id=v1.result_id,
            content="Hard deletes are fine now.",
            category="policy",
            reason="Unauthorized supersession",
        )

    with pytest.raises(FirewallViolationError):
        router.soft_delete_earth(
            request_id="req-unauth-del-1",
            actor_id="mgr-1",
            actor_role=ActorRole.MANAGER,
            memory_id=v1.result_id,
            reason="Unauthorized soft delete",
        )

    # Original Earth record remains active and untouched
    active = router.get_active_earth_by_topic("policy.data_retention")
    assert active is not None
    assert active.memory_id == v1.result_id
    assert active.superseded_by is None
    assert active.is_deleted is False

    blocks = router.list_audit_events(event_type="firewall_block")
    assert len(blocks) == 2
    assert {b.details["operation_type"] for b in blocks} == {
        "supersede_earth",
        "soft_delete_earth",
    }


def test_reject_verified_and_invalid_operational_tags(router: MemoryRouter) -> None:
    for bad_tags in (
        ["verified"],
        ["optimal", "VERIFIED"],
        ["Verified"],
        ["custom_unknown_tag"],
    ):
        with pytest.raises(ValidationError):
            router.ingest_water(
                request_id=f"req-bad-tag-{bad_tags}",
                content="Operational note.",
                source_agent="dev-1",
                actor_role=ActorRole.DEVELOPER,
                operational_tags=bad_tags,
            )

    # All 7 canonical operational tags are accepted and stored deterministically
    all_valid = [
        OperationalTag.OPTIMAL,
        OperationalTag.FAILED,
        OperationalTag.BLOCKER,
        OperationalTag.UNTESTED,
        OperationalTag.WORKAROUND,
        OperationalTag.CRITICAL,
        OperationalTag.CONSTRAINT,
    ]
    res = router.ingest_water(
        request_id="req-valid-tags-1",
        content="All valid operational tags accepted.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=all_valid,
    )
    record = router.get_water(res.result_id)
    assert record is not None
    assert record.verification_status is VerificationStatus.UNVERIFIED
    assert set(record.operational_tags) == {t.value for t in all_valid}


def test_water_smuggled_verified_and_earth_unverified_blocked(
    router: MemoryRouter,
) -> None:
    # Cannot smuggle verification_status='verified' into Water ingest
    with pytest.raises(FirewallViolationError):
        router.ingest_water(
            request_id="req-smuggle-water-1",
            content="Claiming to be pre-verified.",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            verification_status=VerificationStatus.VERIFIED,
        )

    # Cannot push unverified/disputed/rejected status into Earth even as qc_agent
    for bad_status in (
        VerificationStatus.UNVERIFIED,
        VerificationStatus.DISPUTED,
        VerificationStatus.REJECTED,
    ):
        with pytest.raises(FirewallViolationError):
            router.promote_to_earth(
                request_id=f"req-bad-earth-status-{bad_status.value}",
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                content="Doubtful claim.",
                category="test",
                reason="Should be blocked by firewall",
                verification_status=bad_status,
            )

    blocks = router.list_audit_events(event_type="firewall_block")
    assert len(blocks) == 4


def test_conflicting_water_claim_logs_conflict_and_preserves_earth(
    router: MemoryRouter,
) -> None:
    earth_res = router.promote_to_earth(
        request_id="req-earth-conflict-base",
        actor_id="human-kevin",
        actor_role=ActorRole.HUMAN,
        topic_key="runtime.dependencies",
        content="memory5d core runtime has zero third-party dependencies.",
        category="invariant",
        reason="Frozen Core v1 rule",
    )
    original_earth = router.get_earth(earth_res.result_id)
    assert original_earth is not None

    water_res = router.ingest_water(
        request_id="req-water-conflict-1",
        content="Agent claims we should add ChromaDB to memory5d runtime.",
        source_agent="research-1",
        actor_role=ActorRole.RESEARCH,
        topic_key="runtime.dependencies",
        operational_tags=[OperationalTag.UNTESTED],
    )

    assert water_res.details["conflict_detected"] is True
    assert water_res.details["conflicting_earth_memory_id"] == earth_res.result_id

    water_rec = router.get_water(water_res.result_id)
    assert water_rec is not None
    assert water_rec.verification_status is VerificationStatus.UNVERIFIED

    # Earth record is completely untouched
    after_earth = router.get_earth(earth_res.result_id)
    assert after_earth == original_earth

    # conflict_detected permanently logged in audit_events
    conflicts = router.list_audit_events(event_type="conflict_detected")
    assert len(conflicts) == 1
    assert conflicts[0].target_id == earth_res.result_id
    assert conflicts[0].details["water_event_id"] == water_res.result_id
    assert conflicts[0].details["topic_key"] == "runtime.dependencies"


def test_authorized_qc_and_human_promotion_supersession_and_soft_delete(
    router: MemoryRouter, db_path: Path
) -> None:
    # 1. qc_agent promotes v1
    v1 = router.promote_to_earth(
        request_id="req-gov-1",
        actor_id="qc-verifier",
        actor_role=ActorRole.QC_AGENT,
        topic_key="router.concurrency",
        content="Single writer thread with bounded queue.",
        category="architecture",
        reason="Passed Stage 6 review",
    )
    rec_v1 = router.get_earth(v1.result_id)
    assert rec_v1 is not None
    assert rec_v1.version == 1
    assert rec_v1.superseded_by is None
    assert rec_v1.verification_status is VerificationStatus.VERIFIED

    # 2. human supersedes via active topic_key -> inherits logical_memory_id, version=2
    v2 = router.promote_to_earth(
        request_id="req-gov-2",
        actor_id="kevin-faol88",
        actor_role=ActorRole.HUMAN,
        topic_key="router.concurrency",
        content="Single writer thread with bounded queue and concurrent query_only WAL readers.",
        category="architecture",
        reason="Added explicit read-path purity specification",
    )
    assert v2.details["logical_memory_id"] == rec_v1.logical_memory_id
    assert v2.details["version"] == 2
    assert v2.details["superseded_memory_id"] == rec_v1.memory_id

    # 3. qc_agent explicitly supersedes v2 via supersedes_memory_id -> version=3
    v3 = router.supersede_earth(
        request_id="req-gov-3",
        actor_id="qc-verifier",
        actor_role=ActorRole.QC_AGENT,
        supersedes_memory_id=v2.result_id,
        content="Single writer thread with bounded queue, BEGIN IMMEDIATE, and query_only WAL readers.",
        category="architecture",
        reason="Documented BEGIN IMMEDIATE lock acquisition",
    )
    assert v3.details["logical_memory_id"] == rec_v1.logical_memory_id
    assert v3.details["version"] == 3
    assert v3.details["superseded_memory_id"] == v2.result_id

    # Verify full lineage chain
    lineage = router.get_earth_lineage(rec_v1.logical_memory_id)
    assert [r.version for r in lineage] == [1, 2, 3]
    assert lineage[0].superseded_by == v2.result_id
    assert lineage[1].superseded_by == v3.result_id
    assert lineage[2].superseded_by is None

    # Only v3 is active for the topic_key
    active = router.get_active_earth_by_topic("router.concurrency")
    assert active is not None
    assert active.memory_id == v3.result_id

    # 4. human soft-deletes v3 (row stays in earth, is_deleted=True, excluded from active)
    sd = router.soft_delete_earth(
        request_id="req-gov-4",
        actor_id="kevin-faol88",
        actor_role=ActorRole.HUMAN,
        memory_id=v3.result_id,
        reason="Retired obsolete draft topic",
    )
    assert sd.result_id == v3.result_id
    assert router.get_active_earth_by_topic("router.concurrency") is None
    deleted_rec = router.get_earth(v3.result_id)
    assert deleted_rec is not None
    assert deleted_rec.is_deleted is True

    # Verify immutable approvals and audit events recorded for every governance action
    conn = open_connection(db_path, read_only=True)
    try:
        approval_count = conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0]
        assert approval_count == 4
    finally:
        conn.close()

    events = router.list_audit_events()
    event_types = [e.event_type for e in events]
    assert event_types.count("earth_promoted") == 1
    assert event_types.count("earth_superseded") == 2
    assert event_types.count("earth_soft_deleted") == 1
