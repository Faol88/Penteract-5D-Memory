"""Step 5B tests: Air Firewall, RBAC, and MemoryRouter Write/Read API (v1.2.0)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sqlite3
import threading

import pytest

from memory5d import (
    ActorRole,
    AirEdgeRecord,
    AirEdgeType,
    AuthorizationError,
    FirewallViolationError,
    IdempotencyConflictError,
    ImmutabilityError,
    MemoryConfig,
    MemoryRouter,
    ValidationError,
    VerificationStatus,
)
from memory5d.security.access_control import EARTH_WRITE_ROLES
from memory5d.storage.database import open_connection


def _make_router(tmp_path: Path, name: str = "air_router.db") -> MemoryRouter:
    return MemoryRouter(MemoryConfig(db_path=tmp_path / name))


def _seed_endpoints(router: MemoryRouter) -> tuple[str, str, str, str]:
    """Seed two Earth anchors and two Water observations; return (e1, e2, w1, w2)."""
    e1 = router.promote_to_earth(
        request_id="seed-e1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        content="Canonical WAL durability rule.",
        category="storage",
        reason="verified seed 1",
        topic_key="seed.wal",
    ).result_id
    e2 = router.promote_to_earth(
        request_id="seed-e2",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        content="Canonical FTS5 sanitization rule.",
        category="retrieval",
        reason="verified seed 2",
        topic_key="seed.fts5",
    ).result_id
    w1 = router.ingest_water(
        request_id="seed-w1",
        content="Observed WAL contention under 16 writers.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    ).result_id
    w2 = router.ingest_water(
        request_id="seed-w2",
        content="Workaround: serialize writes through MemoryRouter.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    ).result_id
    return e1, e2, w1, w2


# ---------------------------------------------------------------------------
# 1. Every ActorRole & every allowed/denied Air action
# ---------------------------------------------------------------------------
def test_rbac_matrix_all_roles_and_air_actions(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, e2, w1, w2 = _seed_endpoints(router)

        all_roles = list(ActorRole)
        non_earth_roles = [r for r in all_roles if r not in EARTH_WRITE_ROLES]

        # 1a. Every recognized ActorRole can create an unverified Air edge and soft-delete it
        for idx, role in enumerate(all_roles):
            edge = router.create_air_edge(
                request_id=f"rbac-unv-create-{idx}",
                src_dimension="water",
                src_id=w1,
                dst_dimension="water",
                dst_id=w2,
                edge_type=AirEdgeType.RELATES_TO,
                rationale=f"role {role.value} unverified test",
                actor_id=f"actor-{role.value}",
                actor_role=role,
                confidence=0.6,
            )
            assert isinstance(edge, AirEdgeRecord)
            assert edge.verification_status is VerificationStatus.UNVERIFIED
            assert edge.approval_id is None

            deleted = router.soft_delete_air_edge(
                request_id=f"rbac-unv-del-{idx}",
                edge_id=edge.edge_id,
                actor_id=f"actor-{role.value}",
                actor_role=role,
                reason="cleanup unverified edge",
            )
            assert deleted.is_deleted is True

        # 1b. Non-EARTH_WRITE_ROLES are denied creating verified edges, verifying,
        # disputing/rejecting, soft-deleting verified edges, and reading disputed edges
        base_edge = router.create_air_edge(
            request_id="rbac-base-unv",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="base edge for role tests",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        verified_edge = router.create_air_edge(
            request_id="rbac-base-ver",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="verified seed edge",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="QC approved link",
        )
        assert verified_edge.verification_status is VerificationStatus.VERIFIED
        assert verified_edge.approval_id is not None

        for idx, role in enumerate(non_earth_roles):
            with pytest.raises(FirewallViolationError):
                router.create_air_edge(
                    request_id=f"deny-create-ver-{idx}",
                    src_dimension="water",
                    src_id=w1,
                    dst_dimension="earth",
                    dst_id=e2,
                    edge_type=AirEdgeType.FIXES,
                    rationale="unauthorized verified create",
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                    verification_status=VerificationStatus.VERIFIED,
                )

            with pytest.raises(FirewallViolationError):
                router.verify_air_edge(
                    request_id=f"deny-verify-{idx}",
                    edge_id=base_edge.edge_id,
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                    reason="unauthorized verify",
                )

            with pytest.raises(FirewallViolationError):
                router.update_air_edge_status(
                    request_id=f"deny-dispute-{idx}",
                    edge_id=base_edge.edge_id,
                    verification_status=VerificationStatus.DISPUTED,
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                    reason="unauthorized dispute",
                )

            with pytest.raises(FirewallViolationError):
                router.update_air_edge_status(
                    request_id=f"deny-reject-{idx}",
                    edge_id=base_edge.edge_id,
                    verification_status=VerificationStatus.REJECTED,
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                    reason="unauthorized reject",
                )

            with pytest.raises(FirewallViolationError):
                router.soft_delete_air_edge(
                    request_id=f"deny-del-ver-{idx}",
                    edge_id=verified_edge.edge_id,
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                    reason="unauthorized delete of verified edge",
                )

            with pytest.raises(AuthorizationError):
                router.list_air_edges_for_endpoint(
                    "earth",
                    e1,
                    include_disputed=True,
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                )

            with pytest.raises(AuthorizationError):
                router.list_air_edges_for_endpoint(
                    "earth",
                    e1,
                    verification_statuses=[VerificationStatus.DISPUTED],
                    actor_id=f"actor-{role.value}",
                    actor_role=role,
                )

        # 1c. Unknown / missing roles fail closed on both writes and reads
        with pytest.raises(FirewallViolationError):
            router.create_air_edge(
                request_id="unknown-role-create",
                src_dimension="water",
                src_id=w1,
                dst_dimension="water",
                dst_id=w2,
                edge_type=AirEdgeType.CAUSES,
                rationale="unknown role",
                actor_id="rogue",
                actor_role="superadmin",
            )
        with pytest.raises(AuthorizationError):
            router.get_air_edge_by_id(
                base_edge.edge_id, actor_id="rogue", actor_role="superadmin"
            )
        with pytest.raises(AuthorizationError):
            router.list_air_edges_for_endpoint(
                "earth", e1, actor_id="rogue", actor_role="superadmin"
            )

        # 1d. Both qc_agent and human are permitted all privileged Air operations
        for idx, priv_role in enumerate([ActorRole.QC_AGENT, ActorRole.HUMAN]):
            e = router.create_air_edge(
                request_id=f"priv-create-{idx}",
                src_dimension="water",
                src_id=w2,
                dst_dimension="earth",
                dst_id=e1 if idx == 0 else e2,
                edge_type=AirEdgeType.CORRECTS,
                rationale=f"created by {priv_role.value}",
                actor_id=f"priv-{idx}",
                actor_role=priv_role,
            )
            e_ver = router.verify_air_edge(
                request_id=f"priv-verify-{idx}",
                edge_id=e.edge_id,
                actor_id=f"priv-{idx}",
                actor_role=priv_role,
                reason="verified by privileged role",
                confidence=0.95,
            )
            assert e_ver.verification_status is VerificationStatus.VERIFIED
            assert e_ver.approval_id is not None
            assert e_ver.confidence == pytest.approx(0.95)

            e_disp = router.update_air_edge_status(
                request_id=f"priv-dispute-{idx}",
                edge_id=e.edge_id,
                verification_status=VerificationStatus.DISPUTED,
                actor_id=f"priv-{idx}",
                actor_role=priv_role,
                reason="disputed after review",
            )
            assert e_disp.verification_status is VerificationStatus.DISPUTED
            # Write-once approval_id preserved
            assert e_disp.approval_id == e_ver.approval_id

            # Privileged role can read disputed edges
            listed = router.list_air_edges_for_endpoint(
                "water",
                w2,
                include_disputed=True,
                actor_id=f"priv-{idx}",
                actor_role=priv_role,
            )
            assert any(item.edge_id == e.edge_id for item in listed)

            e_del = router.soft_delete_air_edge(
                request_id=f"priv-del-{idx}",
                edge_id=e.edge_id,
                actor_id=f"priv-{idx}",
                actor_role=priv_role,
                reason="retired by privileged role",
            )
            assert e_del.is_deleted is True


# ---------------------------------------------------------------------------
# 2. No Trust Inheritance & firewall_block Audit Persistence
# ---------------------------------------------------------------------------
def test_no_trust_inheritance_and_firewall_block_audit(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, e2, _, _ = _seed_endpoints(router)

        # Even between two verified Earth anchors, default Air edge is strictly 'unverified'
        earth_to_earth = router.create_air_edge(
            request_id="nti-e2e-default",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="both endpoints are Earth, must still default to unverified",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        assert earth_to_earth.verification_status is VerificationStatus.UNVERIFIED
        assert earth_to_earth.approval_id is None

        before_blocks = len(
            router.list_audit_events(event_type="firewall_block", limit=500)
        )

        # Unauthorized direct verified creation
        with pytest.raises(FirewallViolationError):
            router.create_air_edge(
                request_id="nti-block-create",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="earth",
                dst_id=e2,
                edge_type=AirEdgeType.SUPPORTS,
                rationale="attempt to smuggle verified edge",
                actor_id="dev-rogue",
                actor_role=ActorRole.DEVELOPER,
                verification_status=VerificationStatus.VERIFIED,
            )

        # Unauthorized verify promotion
        with pytest.raises(FirewallViolationError):
            router.verify_air_edge(
                request_id="nti-block-verify",
                edge_id=earth_to_earth.edge_id,
                actor_id="dev-rogue",
                actor_role=ActorRole.DEVELOPER,
                reason="attempt self-approval",
            )

        # Trying to promote via update_air_edge_status also triggers firewall_block
        with pytest.raises(FirewallViolationError):
            router.update_air_edge_status(
                request_id="nti-block-status-ver",
                edge_id=earth_to_earth.edge_id,
                verification_status=VerificationStatus.VERIFIED,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="bypass verify_air_edge",
            )

        blocks = router.list_audit_events(event_type="firewall_block", limit=500)
        assert len(blocks) == before_blocks + 3
        block_ops = {b.details["operation_type"] for b in blocks[:3]}
        assert block_ops == {
            "create_air_edge",
            "verify_air_edge",
            "update_air_edge_status",
        }


# ---------------------------------------------------------------------------
# 3. Approval Binding & Anti-Reuse
# ---------------------------------------------------------------------------
def test_approval_binding_and_anti_reuse(tmp_path: Path) -> None:
    db_path = tmp_path / "approval_binding.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1, e2, w1, _ = _seed_endpoints(router)

        edge1 = router.create_air_edge(
            request_id="ab-create-1",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="edge 1",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        edge2 = router.create_air_edge(
            request_id="ab-create-2",
            src_dimension="water",
            src_id=w1,
            dst_dimension="earth",
            dst_id=e1,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="edge 2",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

        ver1 = router.verify_air_edge(
            request_id="ab-verify-1",
            edge_id=edge1.edge_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="approved edge 1",
        )
        assert ver1.approval_id is not None

        # Cannot verify an already verified edge again
        with pytest.raises(ValidationError):
            router.verify_air_edge(
                request_id="ab-verify-1-again",
                edge_id=edge1.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="duplicate verify",
            )

        # Marking verified edge as disputed preserves write-once approval_id,
        # and attempting to re-verify via verify_air_edge fails with ImmutabilityError
        router.update_air_edge_status(
            request_id="ab-dispute-1",
            edge_id=edge1.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="temporary dispute",
        )
        with pytest.raises(ImmutabilityError):
            router.verify_air_edge(
                request_id="ab-reverify-1",
                edge_id=edge1.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="cannot overwrite write-once approval_id",
            )

    # Verify DB-level approval binding & anti-reuse directly
    conn = open_connection(db_path, read_only=False)
    try:
        appr = conn.execute(
            "SELECT * FROM approvals WHERE approval_id = ?", (ver1.approval_id,)
        ).fetchone()
        assert appr is not None
        assert appr["decision"] == "approved"
        assert appr["target_table"] == "air_edges"
        assert appr["target_id"] == edge1.edge_id

        # Cannot reuse edge1's approval_id on edge2
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE air_edges SET verification_status = 'verified', approval_id = ? WHERE edge_id = ?",
                (ver1.approval_id, edge2.edge_id),
            )

        # Cannot bind an earth-table approval_id to an Air edge
        earth_appr = conn.execute(
            "SELECT approval_id FROM approvals WHERE target_table = 'earth' LIMIT 1"
        ).fetchone()
        assert earth_appr is not None
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE air_edges SET verification_status = 'verified', approval_id = ? WHERE edge_id = ?",
                (earth_appr["approval_id"], edge2.edge_id),
            )

        # Cannot bind a 'rejected' decision approval to an Air edge
        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES ('appr_rej_test', 'qc-1', 'rejected', 'air_edges', ?, 'nope', '2026-12-25T00:00:00.000Z')
            """,
            (edge2.edge_id,),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE air_edges SET verification_status = 'verified', approval_id = 'appr_rej_test' WHERE edge_id = ?",
                (edge2.edge_id,),
            )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 4. Fail-Closed Input, Provenance, Endpoint & Self-Loop Validation
# ---------------------------------------------------------------------------
def test_fail_closed_validation_errors(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, e2, w1, _ = _seed_endpoints(router)

        # Self-loop Earth->Earth and Water->Water
        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="val-self-earth",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="earth",
                dst_id=e1,
                edge_type=AirEdgeType.RELATES_TO,
                rationale="self loop",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )
        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="val-self-water",
                src_dimension="water",
                src_id=w1,
                dst_dimension="water",
                dst_id=w1,
                edge_type=AirEdgeType.CAUSES,
                rationale="self loop",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )

        # Dangling endpoints
        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="val-dangling-src",
                src_dimension="earth",
                src_id="mem_does_not_exist",
                dst_dimension="water",
                dst_id=w1,
                edge_type=AirEdgeType.SUPPORTS,
                rationale="missing src",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )
        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="val-dangling-dst",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="water",
                dst_id="wat_does_not_exist",
                edge_type=AirEdgeType.SUPPORTS,
                rationale="missing dst",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )

        # Empty rationale, invalid edge_type, bad dimension, bad confidence, missing provenance
        for idx, kwargs in enumerate(
            [
                {"rationale": "   "},
                {"edge_type": "invented_relation"},
                {"src_dimension": "air"},
                {"confidence": -0.01},
                {"confidence": 1.01},
                {"confidence": float("nan")},
                {"confidence": True},
                {"source_type": "  "},
                {"origin": ""},
            ]
        ):
            base = dict(
                request_id=f"val-bad-{idx}",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="earth",
                dst_id=e2,
                edge_type=AirEdgeType.SUPPORTS,
                rationale="valid rationale",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
                confidence=0.5,
                source_type="agent_association",
                origin="runtime",
            )
            base.update(kwargs)
            with pytest.raises(ValidationError):
                router.create_air_edge(**base)  # type: ignore[arg-type]

        # Duplicate active edge rejected cleanly with ValidationError
        router.create_air_edge(
            request_id="val-dup-1",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.FIXES,
            rationale="first active edge",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="val-dup-2",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="earth",
                dst_id=e2,
                edge_type=AirEdgeType.FIXES,
                rationale="duplicate active edge",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )


# ---------------------------------------------------------------------------
# 5. Idempotency Across All 4 Air Write Methods
# ---------------------------------------------------------------------------
def test_idempotency_all_four_air_write_methods(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, e2, _, _ = _seed_endpoints(router)

        # 5a. create_air_edge replay + conflict
        c1 = router.create_air_edge(
            request_id="idem-create",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="idempotent create",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        c2 = router.create_air_edge(
            request_id="idem-create",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="idempotent create",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert c1 == c2
        with pytest.raises(IdempotencyConflictError):
            router.create_air_edge(
                request_id="idem-create",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="earth",
                dst_id=e2,
                edge_type=AirEdgeType.SUPPORTS,
                rationale="DIFFERENT rationale",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )

        # 5b. verify_air_edge replay + conflict
        v1 = router.verify_air_edge(
            request_id="idem-verify",
            edge_id=c1.edge_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="approved once",
        )
        v2 = router.verify_air_edge(
            request_id="idem-verify",
            edge_id=c1.edge_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="approved once",
        )
        assert v1 == v2
        with pytest.raises(IdempotencyConflictError):
            router.verify_air_edge(
                request_id="idem-verify",
                edge_id=c1.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="different reason",
            )

        # 5c. update_air_edge_status replay + conflict
        u1 = router.update_air_edge_status(
            request_id="idem-status",
            edge_id=c1.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="disputed once",
        )
        u2 = router.update_air_edge_status(
            request_id="idem-status",
            edge_id=c1.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="disputed once",
        )
        assert u1 == u2
        with pytest.raises(IdempotencyConflictError):
            router.update_air_edge_status(
                request_id="idem-status",
                edge_id=c1.edge_id,
                verification_status=VerificationStatus.REJECTED,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="disputed once",
            )

        # 5d. soft_delete_air_edge replay + conflict
        d1 = router.soft_delete_air_edge(
            request_id="idem-delete",
            edge_id=c1.edge_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="soft delete once",
        )
        d2 = router.soft_delete_air_edge(
            request_id="idem-delete",
            edge_id=c1.edge_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="soft delete once",
        )
        assert d1 == d2
        with pytest.raises(IdempotencyConflictError):
            router.soft_delete_air_edge(
                request_id="idem-delete",
                edge_id=c1.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="different delete reason",
            )


# ---------------------------------------------------------------------------
# 6. Soft-Delete (0 -> 1), Resurrection Blocked & Immutable Lineage Preserved
# ---------------------------------------------------------------------------
def test_soft_delete_no_resurrection_and_immutability(tmp_path: Path) -> None:
    db_path = tmp_path / "soft_del.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1, _, w1, _ = _seed_endpoints(router)

        edge = router.create_air_edge(
            request_id="sd-create",
            src_dimension="water",
            src_id=w1,
            dst_dimension="earth",
            dst_id=e1,
            edge_type=AirEdgeType.FIXES,
            rationale="original rationale",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        deleted = router.soft_delete_air_edge(
            request_id="sd-del",
            edge_id=edge.edge_id,
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            reason="superseded by better link",
        )
        assert deleted.is_deleted is True
        assert deleted.rationale == edge.rationale
        assert deleted.provenance_id == edge.provenance_id
        assert deleted.created_at == edge.created_at

        # Cannot soft-delete again, verify, or update status of a soft-deleted edge
        with pytest.raises(ValidationError):
            router.soft_delete_air_edge(
                request_id="sd-del-2",
                edge_id=edge.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="double delete",
            )
        with pytest.raises(ValidationError):
            router.verify_air_edge(
                request_id="sd-ver-deleted",
                edge_id=edge.edge_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="cannot verify deleted",
            )
        with pytest.raises(ValidationError):
            router.update_air_edge_status(
                request_id="sd-status-deleted",
                edge_id=edge.edge_id,
                verification_status=VerificationStatus.REJECTED,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="cannot update deleted",
            )

        # Direct lookup still returns the soft-deleted record for auditability
        fetched = router.get_air_edge_by_id(edge.edge_id)
        assert fetched is not None
        assert fetched.is_deleted is True

    # Raw SQLite triggers block resurrection (is_deleted 1 -> 0) and physical DELETE
    conn = open_connection(db_path, read_only=False)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE air_edges SET is_deleted = 0 WHERE edge_id = ?",
                (edge.edge_id,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("DELETE FROM air_edges WHERE edge_id = ?", (edge.edge_id,))
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 7. Read API Isolation, Filtering, Bounded Limit & Deterministic Ordering
# ---------------------------------------------------------------------------
def test_air_read_api_filtering_bounds_and_determinism(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, e2, w1, w2 = _seed_endpoints(router)

        # Create edges with varied types, directions, and statuses around e1
        edge_unv = router.create_air_edge(
            request_id="rd-1",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.CAUSES,
            rationale="outgoing unverified",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        edge_ver = router.create_air_edge(
            request_id="rd-2",
            src_dimension="water",
            src_id=w2,
            dst_dimension="earth",
            dst_id=e1,
            edge_type=AirEdgeType.FIXES,
            rationale="incoming verified",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified fix",
        )
        edge_disp = router.create_air_edge(
            request_id="rd-3",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="disputed link",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        router.update_air_edge_status(
            request_id="rd-3-disp",
            edge_id=edge_disp.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="under investigation",
        )
        edge_rej = router.create_air_edge(
            request_id="rd-4",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="rejected link",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        router.update_air_edge_status(
            request_id="rd-4-rej",
            edge_id=edge_rej.edge_id,
            verification_status=VerificationStatus.REJECTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="false association",
        )
        edge_del = router.create_air_edge(
            request_id="rd-5",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w2,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="deleted link",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        router.soft_delete_air_edge(
            request_id="rd-5-del",
            edge_id=edge_del.edge_id,
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            reason="removed",
        )

        # Default listing excludes disputed, rejected, and soft-deleted; returns both outgoing & incoming
        default_edges = router.list_air_edges_for_endpoint("earth", e1)
        assert isinstance(default_edges, tuple)
        assert {e.edge_id for e in default_edges} == {edge_unv.edge_id, edge_ver.edge_id}

        # Strict check of deterministic SQL ordering (created_at DESC, edge_id ASC)
        for a, b in zip(default_edges, default_edges[1:]):
            assert (a.created_at > b.created_at) or (
                a.created_at == b.created_at and a.edge_id < b.edge_id
            )

        # Filter by edge_types
        fixes_only = router.list_air_edges_for_endpoint(
            "earth", e1, edge_types=[AirEdgeType.FIXES]
        )
        assert [e.edge_id for e in fixes_only] == [edge_ver.edge_id]

        # Filter by verification_statuses
        verified_only = router.list_air_edges_for_endpoint(
            "earth", e1, verification_statuses=[VerificationStatus.VERIFIED]
        )
        assert [e.edge_id for e in verified_only] == [edge_ver.edge_id]

        # include_disputed=True for qc_agent includes disputed (still excludes rejected & deleted)
        with_disputed = router.list_air_edges_for_endpoint(
            "earth",
            e1,
            include_disputed=True,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        assert {e.edge_id for e in with_disputed} == {
            edge_unv.edge_id,
            edge_ver.edge_id,
            edge_disp.edge_id,
        }

        # include_deleted=True reveals soft-deleted edge
        with_deleted = router.list_air_edges_for_endpoint(
            "earth", e1, include_deleted=True
        )
        assert edge_del.edge_id in {e.edge_id for e in with_deleted}

        # Bounded limit enforced
        limited = router.list_air_edges_for_endpoint("earth", e1, limit=1)
        assert len(limited) == 1
        with pytest.raises(ValidationError):
            router.list_air_edges_for_endpoint("earth", e1, limit=0)
        with pytest.raises(ValidationError):
            router.list_air_edges_for_endpoint("earth", e1, limit=501)
        with pytest.raises(ValidationError):
            router.list_air_edges_for_endpoint("earth", e1, limit=True)

        # Read connection is genuinely PRAGMA query_only = ON
        with router._read_connection() as ro_conn:
            assert ro_conn.execute("PRAGMA query_only;").fetchone()[0] == 1
            with pytest.raises(sqlite3.OperationalError):
                ro_conn.execute("UPDATE air_edges SET is_deleted = 1")

        # Missing edge returns None
        assert router.get_air_edge_by_id("air_nonexistent") is None


# ---------------------------------------------------------------------------
# 8. Concurrency & Rollback Integrity
# ---------------------------------------------------------------------------
def test_concurrent_air_writes_and_reads_plus_rollback(tmp_path: Path) -> None:
    db_path = tmp_path / "air_concurrency.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1, e2, w1, w2 = _seed_endpoints(router)

        # Rollback verification: failed create_air_edge leaves 0 orphan provenance/audit/write_requests
        with router._read_connection() as ro:
            prov_before = ro.execute("SELECT COUNT(*) FROM provenance").fetchone()[0]
            wr_before = ro.execute("SELECT COUNT(*) FROM write_requests").fetchone()[0]
            air_before = ro.execute("SELECT COUNT(*) FROM air_edges").fetchone()[0]

        with pytest.raises(ValidationError):
            router.create_air_edge(
                request_id="rb-dangling",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="water",
                dst_id="wat_missing_rollback",
                edge_type=AirEdgeType.SUPPORTS,
                rationale="must roll back completely",
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                verification_status=VerificationStatus.VERIFIED,
            )

        with router._read_connection() as ro:
            assert ro.execute("SELECT COUNT(*) FROM provenance").fetchone()[0] == prov_before
            assert ro.execute("SELECT COUNT(*) FROM write_requests").fetchone()[0] == wr_before
            assert ro.execute("SELECT COUNT(*) FROM air_edges").fetchone()[0] == air_before

        # Create 24 distinct Water records so 4 writer threads can create/verify/read concurrently
        water_ids = [
            router.ingest_water(
                request_id=f"conc-w-{i}",
                content=f"Concurrent observation {i}",
                source_agent="dev-1",
                actor_role=ActorRole.DEVELOPER,
            ).result_id
            for i in range(24)
        ]

        errors: list[BaseException] = []
        stop_readers = threading.Event()

        def _writer_task(worker_idx: int) -> list[str]:
            created: list[str] = []
            try:
                for offset in range(6):
                    wid = water_ids[worker_idx * 6 + offset]
                    edge = router.create_air_edge(
                        request_id=f"conc-create-{worker_idx}-{offset}",
                        src_dimension="water",
                        src_id=wid,
                        dst_dimension="earth",
                        dst_id=e1 if offset % 2 == 0 else e2,
                        edge_type=AirEdgeType.SUPPORTS,
                        rationale=f"concurrent edge {worker_idx}:{offset}",
                        actor_id=f"dev-{worker_idx}",
                        actor_role=ActorRole.DEVELOPER,
                    )
                    created.append(edge.edge_id)
                    if offset % 2 == 0:
                        router.verify_air_edge(
                            request_id=f"conc-ver-{worker_idx}-{offset}",
                            edge_id=edge.edge_id,
                            actor_id="qc-1",
                            actor_role=ActorRole.QC_AGENT,
                            reason="concurrent QC verify",
                        )
            except BaseException as exc:
                errors.append(exc)
            return created

        def _reader_task(reader_idx: int) -> int:
            reads = 0
            try:
                while not stop_readers.is_set():
                    router.list_air_edges_for_endpoint(
                        "earth",
                        e1 if reader_idx % 2 == 0 else e2,
                        actor_id=f"reader-{reader_idx}",
                        actor_role=ActorRole.AGENT,
                    )
                    reads += 1
            except BaseException as exc:
                errors.append(exc)
            return reads

        with ThreadPoolExecutor(max_workers=8) as pool:
            reader_futs = [pool.submit(_reader_task, r) for r in range(4)]
            writer_futs = [pool.submit(_writer_task, w) for w in range(4)]
            created_all = [eid for f in writer_futs for eid in f.result()]
            stop_readers.set()
            total_reads = sum(f.result() for f in reader_futs)

        assert errors == []
        assert len(created_all) == 24
        assert total_reads > 0

        ok, msgs = router.check_integrity()
        assert ok is True
        assert msgs == ["ok"]

        with router._read_connection() as ro:
            fk_violations = ro.execute("PRAGMA foreign_key_check;").fetchall()
            assert fk_violations == []
