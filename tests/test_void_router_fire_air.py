"""Step 6B tests: Void (Fifth Dimension) Firewall, RBAC, Router API, Fire & Air Suppression."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import threading

import pytest

from memory5d import (
    ActorRole,
    AirEdgeType,
    AuthorizationError,
    FireBudgetConfig,
    FirewallViolationError,
    GovernanceProposalRecord,
    IdempotencyConflictError,
    ImmutabilityError,
    MemoryConfig,
    MemoryRouter,
    MemorySuppressionRecord,
    ProposalStatus,
    ProposalType,
    ValidationError,
    VerificationStatus,
)
from memory5d.security.access_control import EARTH_WRITE_ROLES


def _make_router(tmp_path: Path, name: str = "void_router.db") -> MemoryRouter:
    return MemoryRouter(MemoryConfig(db_path=tmp_path / name))


def _seed_records(router: MemoryRouter) -> tuple[str, str, str, str, str]:
    """Return (e1, e2, w1, air_ver_id, air_unv_id)."""
    e1 = router.promote_to_earth(
        request_id="seed-e1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        content="Celestial Earth anchor alpha",
        category="core",
        reason="seed 1",
        topic_key="void.e1",
    ).result_id
    e2 = router.promote_to_earth(
        request_id="seed-e2",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        content="Celestial Earth anchor beta",
        category="core",
        reason="seed 2",
        topic_key="void.e2",
    ).result_id
    w1 = router.ingest_water(
        request_id="seed-w1",
        content="Celestial Water observation gamma",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    ).result_id
    air_ver = router.create_air_edge(
        request_id="seed-air-ver",
        src_dimension="earth",
        src_id=e1,
        dst_dimension="earth",
        dst_id=e2,
        edge_type=AirEdgeType.SUPPORTS,
        rationale="verified link alpha to beta",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        confidence=0.95,
        verification_status=VerificationStatus.VERIFIED,
        reason="approved",
    ).edge_id
    air_unv = router.create_air_edge(
        request_id="seed-air-unv",
        src_dimension="earth",
        src_id=e1,
        dst_dimension="water",
        dst_id=w1,
        edge_type=AirEdgeType.RELATES_TO,
        rationale="unverified link alpha to gamma",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
        confidence=0.70,
    ).edge_id
    return e1, e2, w1, air_ver, air_unv


# ---------------------------------------------------------------------------
# 1. Suppress & Restore Lifecycle (Earth, Water, Verified Air, Unverified Air)
# ---------------------------------------------------------------------------
def test_suppress_restore_and_resuppress_preserves_originals_and_history(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, _, w1, air_ver, air_unv = _seed_records(router)

        orig_e1 = router.get_earth(e1)
        orig_w1 = router.get_water(w1)
        orig_av = router.get_air_edge_by_id(air_ver)
        orig_au = router.get_air_edge_by_id(air_unv)

        # Suppress Earth (qc_agent -> bound approval_id)
        sup_e = router.suppress_memory(
            request_id="sup-e-1",
            target_dimension="earth",
            target_id=e1,
            reason="temporarily noisy anchor",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        assert isinstance(sup_e, MemorySuppressionRecord)
        assert sup_e.is_active is True
        assert sup_e.earth_id == e1
        assert sup_e.approval_id is not None

        # Suppress Water (developer -> no approval_id required)
        sup_w = router.suppress_memory(
            request_id="sup-w-1",
            target_dimension="water",
            target_id=w1,
            reason="transient log noise",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert sup_w.is_active is True
        assert sup_w.water_id == w1
        assert sup_w.approval_id is None

        # Suppress verified Air (human -> bound approval_id) & unverified Air (developer)
        sup_av = router.suppress_memory(
            request_id="sup-av-1",
            target_dimension="air",
            target_id=air_ver,
            reason="suppress verified air",
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
        )
        assert sup_av.approval_id is not None

        sup_au = router.suppress_memory(
            request_id="sup-au-1",
            target_dimension="air",
            target_id=air_unv,
            reason="suppress unverified air",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert sup_au.approval_id is None

        # Original records remain 100% untouched
        assert router.get_earth(e1) == orig_e1
        assert router.get_water(w1) == orig_w1
        assert router.get_air_edge_by_id(air_ver) == orig_av
        assert router.get_air_edge_by_id(air_unv) == orig_au

        # Restore Earth suppression (1 -> 0 with bound lifted_approval_id)
        lifted_e = router.unsuppress_memory(
            request_id="unsup-e-1",
            suppression_id=sup_e.suppression_id,
            reason="restored after review",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        assert lifted_e.is_active is False
        assert lifted_e.lifted_at is not None
        assert lifted_e.lifted_approval_id is not None

        # Cannot lift an already lifted suppression
        with pytest.raises(ValidationError):
            router.unsuppress_memory(
                request_id="unsup-e-2",
                suppression_id=sup_e.suppression_id,
                reason="double lift",
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
            )

        # Re-suppressing Earth creates a NEW auditable row preserving history of both rows
        sup_e2 = router.suppress_memory(
            request_id="sup-e-2",
            target_dimension="earth",
            target_id=e1,
            reason="re-suppressed second time",
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
        )
        assert sup_e2.suppression_id != sup_e.suppression_id
        assert sup_e2.is_active is True

        history = router.list_suppressions(
            active_only=False, target_dimension="earth", target_id=e1
        )
        assert len(history) == 2
        assert {h.suppression_id for h in history} == {sup_e.suppression_id, sup_e2.suppression_id}


# ---------------------------------------------------------------------------
# 2. RBAC & Firewall Fail-Closed Matrix + firewall_block Audit Persistence
# ---------------------------------------------------------------------------
def test_void_rbac_all_roles_and_firewall_block_audit(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, _, w1, air_ver, _ = _seed_records(router)

        sup_e = router.suppress_memory(
            request_id="rbac-sup-e",
            target_dimension="earth",
            target_id=e1,
            reason="seed earth sup",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        sup_av = router.suppress_memory(
            request_id="rbac-sup-av",
            target_dimension="air",
            target_id=air_ver,
            reason="seed verified air sup",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        prop = router.submit_proposal(
            request_id="rbac-prop-1",
            proposal_type=ProposalType.PROMOTE_TO_EARTH,
            target_dimension="water",
            target_id=w1,
            evidence_ids=[w1],
            proposed_payload={"content": "Proposed Earth fact", "category": "core"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

        before_blocks = len(router.list_audit_events(event_type="firewall_block", limit=500))
        non_earth_roles = [r for r in ActorRole if r not in EARTH_WRITE_ROLES]
        expected_new_blocks = 0

        for idx, role in enumerate(non_earth_roles):
            # Denied: suppress Earth
            with pytest.raises(FirewallViolationError):
                router.suppress_memory(
                    request_id=f"deny-se-{idx}",
                    target_dimension="earth",
                    target_id=e1,
                    reason="unauth",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                )
            expected_new_blocks += 1

            # Denied: suppress verified Air
            with pytest.raises(FirewallViolationError):
                router.suppress_memory(
                    request_id=f"deny-sav-{idx}",
                    target_dimension="air",
                    target_id=air_ver,
                    reason="unauth",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                )
            expected_new_blocks += 1

            # Denied: unsuppress Earth
            with pytest.raises(FirewallViolationError):
                router.unsuppress_memory(
                    request_id=f"deny-ue-{idx}",
                    suppression_id=sup_e.suppression_id,
                    reason="unauth",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                )
            expected_new_blocks += 1

            # Denied: unsuppress verified Air
            with pytest.raises(FirewallViolationError):
                router.unsuppress_memory(
                    request_id=f"deny-uav-{idx}",
                    suppression_id=sup_av.suppression_id,
                    reason="unauth",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                )
            expected_new_blocks += 1

            # Denied: approve or reject proposal
            with pytest.raises(FirewallViolationError):
                router.approve_proposal(
                    request_id=f"deny-ap-{idx}",
                    proposal_id=prop.proposal_id,
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                    reason="unauth",
                )
            expected_new_blocks += 1

            with pytest.raises(FirewallViolationError):
                router.reject_proposal(
                    request_id=f"deny-rp-{idx}",
                    proposal_id=prop.proposal_id,
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                    reason="unauth",
                )
            expected_new_blocks += 1

            # Denied: include_suppressed=True and combined flags on Fire
            with pytest.raises(AuthorizationError):
                router.assemble_fire_context(
                    query="Celestial",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                    include_suppressed=True,
                )
            with pytest.raises(AuthorizationError):
                router.assemble_fire_context(
                    query="Celestial",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                    include_suppressed=True,
                    include_disputed_air=True,
                )

        # Unknown role fails closed
        with pytest.raises(FirewallViolationError):
            router.submit_proposal(
                request_id="deny-unknown",
                proposal_type=ProposalType.FLAG_CONTRADICTION,
                target_dimension="water",
                target_id=w1,
                evidence_ids=[w1],
                proposed_payload={},
                actor_id="rogue",
                actor_role="superadmin",
            )
        expected_new_blocks += 1

        after_blocks = len(router.list_audit_events(event_type="firewall_block", limit=500))
        assert after_blocks == before_blocks + expected_new_blocks


# ---------------------------------------------------------------------------
# 3. Proposal Safety: Never Mutates on Submit, Dedup, Atomic Approve/Reject & Terminal Lock
# ---------------------------------------------------------------------------
def test_proposal_safety_dedup_atomic_execution_and_dual_phase_validation(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, _, w1, _, air_unv = _seed_records(router)

        earth_before = len(router.list_active_earth(limit=100))
        sup_before = len(router.list_suppressions(active_only=False))

        # Submit proposal to verify an unverified Air edge -> MUST NOT mutate air_edges yet
        prop_air = router.submit_proposal(
            request_id="prop-air-1",
            proposal_type=ProposalType.VERIFY_AIR_EDGE,
            target_dimension="air",
            target_id=air_unv,
            evidence_ids=[air_unv, e1],
            proposed_payload={"note": "corroborated"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.88,
            priority=90,
        )
        assert isinstance(prop_air, GovernanceProposalRecord)
        assert prop_air.status is ProposalStatus.PENDING
        assert router.get_air_edge_by_id(air_unv).verification_status is VerificationStatus.UNVERIFIED  # type: ignore[union-attr]
        assert len(router.list_active_earth(limit=100)) == earth_before
        assert len(router.list_suppressions(active_only=False)) == sup_before

        # Duplicate pending dedup_hash rejected cleanly
        with pytest.raises(ValidationError):
            router.submit_proposal(
                request_id="prop-air-dup",
                proposal_type=ProposalType.VERIFY_AIR_EDGE,
                target_dimension="air",
                target_id=air_unv,
                evidence_ids=[air_unv],
                proposed_payload={"note": "corroborated"},
                actor_id="dev-2",
                actor_role=ActorRole.RESEARCH,
            )

        # Approve proposal -> atomically verifies Air edge AND marks proposal approved
        approved = router.approve_proposal(
            request_id="prop-air-approve",
            proposal_id=prop_air.proposal_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="verified via proposal",
        )
        assert approved.status is ProposalStatus.APPROVED
        assert approved.decision_approval_id is not None
        air_after = router.get_air_edge_by_id(air_unv)
        assert air_after is not None
        assert air_after.verification_status is VerificationStatus.VERIFIED
        assert air_after.approval_id is not None

        # Terminal proposal cannot be re-decided
        with pytest.raises(ImmutabilityError):
            router.reject_proposal(
                request_id="prop-air-redecide",
                proposal_id=prop_air.proposal_id,
                actor_id="human-1",
                actor_role=ActorRole.HUMAN,
                reason="cannot reverse",
            )

        # Dual-phase validation: submit proposal for e1, then soft-delete e1 BEFORE approval -> approve fails & rolls back
        prop_sup = router.submit_proposal(
            request_id="prop-stale-1",
            proposal_type=ProposalType.SUPPRESS_MEMORY,
            target_dimension="earth",
            target_id=e1,
            evidence_ids=[e1],
            proposed_payload={"reason": "suppress e1"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        router.soft_delete_earth(
            request_id="retire-e1-before-approve",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            memory_id=e1,
            reason="retired first",
        )
        with pytest.raises(ValidationError):
            router.approve_proposal(
                request_id="prop-stale-approve",
                proposal_id=prop_sup.proposal_id,
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                reason="should fail phase-2 validation",
            )
        # Proposal remains cleanly pending after rollback
        assert router.get_proposal_by_id(prop_sup.proposal_id).status is ProposalStatus.PENDING  # type: ignore[union-attr]

        # Rejecting the stale proposal succeeds cleanly
        rejected = router.reject_proposal(
            request_id="prop-stale-reject",
            proposal_id=prop_sup.proposal_id,
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
            reason="target already retired",
        )
        assert rejected.status is ProposalStatus.REJECTED
        assert rejected.decision_approval_id is not None


# ---------------------------------------------------------------------------
# 4. Idempotency Across All 5 Void Write Methods
# ---------------------------------------------------------------------------
def test_idempotency_all_void_write_methods(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1, _, w1, _, _ = _seed_records(router)

        # suppress_memory
        s1 = router.suppress_memory(
            request_id="idem-sup",
            target_dimension="water",
            target_id=w1,
            reason="noise",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        s2 = router.suppress_memory(
            request_id="idem-sup",
            target_dimension="water",
            target_id=w1,
            reason="noise",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert s1 == s2
        with pytest.raises(IdempotencyConflictError):
            router.suppress_memory(
                request_id="idem-sup",
                target_dimension="water",
                target_id=w1,
                reason="DIFFERENT",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
            )

        # unsuppress_memory
        u1 = router.unsuppress_memory(
            request_id="idem-unsup",
            suppression_id=s1.suppression_id,
            reason="lift",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        u2 = router.unsuppress_memory(
            request_id="idem-unsup",
            suppression_id=s1.suppression_id,
            reason="lift",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert u1 == u2

        # submit_proposal
        p1 = router.submit_proposal(
            request_id="idem-prop",
            proposal_type=ProposalType.FLAG_CONTRADICTION,
            target_dimension="earth",
            target_id=e1,
            evidence_ids=[e1],
            proposed_payload={"detail": "check"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        p2 = router.submit_proposal(
            request_id="idem-prop",
            proposal_type=ProposalType.FLAG_CONTRADICTION,
            target_dimension="earth",
            target_id=e1,
            evidence_ids=[e1],
            proposed_payload={"detail": "check"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert p1 == p2

        # approve_proposal
        a1 = router.approve_proposal(
            request_id="idem-approve",
            proposal_id=p1.proposal_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="ok",
        )
        a2 = router.approve_proposal(
            request_id="idem-approve",
            proposal_id=p1.proposal_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="ok",
        )
        assert a1 == a2

        # reject_proposal
        p3 = router.submit_proposal(
            request_id="idem-prop-2",
            proposal_type=ProposalType.FLAG_CONTRADICTION,
            target_dimension="water",
            target_id=w1,
            evidence_ids=[w1],
            proposed_payload={"detail": "check2"},
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        r1 = router.reject_proposal(
            request_id="idem-reject",
            proposal_id=p3.proposal_id,
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
            reason="no",
        )
        r2 = router.reject_proposal(
            request_id="idem-reject",
            proposal_id=p3.proposal_id,
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
            reason="no",
        )
        assert r1 == r2


# ---------------------------------------------------------------------------
# 5, 6 & 7. Fire Suppression Filtering, Hard BFS Wall & Audit Visibility Only
# ---------------------------------------------------------------------------
def test_fire_suppression_hard_bfs_wall_and_audit_visibility_only(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        # Build verified 2-hop chain: A --[verified]--> B --[verified]--> C
        node_a = router.promote_to_earth(
            request_id="bfs-a",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Polaris origin node A",
            category="graph",
            reason="seed A",
            topic_key="bfs.a",
        ).result_id
        node_b = router.promote_to_earth(
            request_id="bfs-b",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Polaris bridge node B",
            category="graph",
            reason="seed B",
            topic_key="bfs.b",
        ).result_id
        node_c = router.promote_to_earth(
            request_id="bfs-c",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Distant target node C",
            category="graph",
            reason="seed C",
            topic_key="bfs.c",
        ).result_id
        w_sup = router.ingest_water(
            request_id="bfs-w",
            content="Polaris suppressed water note",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id

        edge_ab = router.create_air_edge(
            request_id="bfs-ab",
            src_dimension="earth",
            src_id=node_a,
            dst_dimension="earth",
            dst_id=node_b,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="verified hop1 A to B",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.95,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        ).edge_id
        edge_bc = router.create_air_edge(
            request_id="bfs-bc",
            src_dimension="earth",
            src_id=node_b,
            dst_dimension="earth",
            dst_id=node_c,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="verified hop2 B to C",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.94,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        ).edge_id

        budget = FireBudgetConfig(max_tokens=1200, earth_ratio=0.40, water_ratio=0.20, air_ratio=0.40)

        # Before suppression: querying "Polaris origin" reaches BOTH edge_ab and edge_bc!
        ctx_before = router.assemble_fire_context(
            query="Polaris origin", budget=budget, max_air_hops=2
        )
        assert {i.memory_id for i in ctx_before.air_items} == {edge_ab, edge_bc}

        # Suppress bridge node B and Water note w_sup
        router.suppress_memory(
            request_id="bfs-sup-b",
            target_dimension="earth",
            target_id=node_b,
            reason="quarantine bridge B",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        router.suppress_memory(
            request_id="bfs-sup-w",
            target_dimension="water",
            target_id=w_sup,
            reason="hide water note",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

        # Default Fire (include_suppressed=False):
        # - 0% bleed-through of suppressed Earth B, suppressed Water w_sup
        # - HARD BFS WALL: neither edge_ab nor edge_bc is returned; C is UNREACHABLE!
        ctx_def = router.assemble_fire_context(
            query="Polaris origin", budget=budget, max_air_hops=2
        )
        assert node_b not in {i.memory_id for i in ctx_def.earth_items}
        assert w_sup not in {i.memory_id for i in ctx_def.water_items}
        assert edge_ab not in {i.memory_id for i in ctx_def.air_items}
        assert edge_bc not in {i.memory_id for i in ctx_def.air_items}

        # AUDIT VISIBILITY ONLY (include_suppressed=True by qc_agent):
        # - Auditor sees suppressed Earth B, suppressed Water w_sup, and direct hop-1 edge_ab
        #   clearly tagged [SUPPRESSED]
        # - HARD BFS WALL STILL HOLDS: suppressed bridge B does NOT expand to C (edge_bc NOT reached!)
        ctx_audit = router.assemble_fire_context(
            query="Polaris origin",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            budget=budget,
            max_air_hops=2,
            include_suppressed=True,
        )
        assert node_b in {i.memory_id for i in ctx_audit.earth_items}
        assert w_sup in {i.memory_id for i in ctx_audit.water_items}
        assert "[SUPPRESSED]" in ctx_audit.rendered_text
        audit_air_ids = {i.memory_id for i in ctx_audit.air_items}
        assert edge_ab in audit_air_ids
        assert edge_bc not in audit_air_ids  # Hard BFS wall enforced even under audit visibility!


# ---------------------------------------------------------------------------
# 8. Independent Authorization for include_suppressed + include_disputed_air
# ---------------------------------------------------------------------------
def test_independent_suppressed_and_disputed_overrides_preserve_weakest_link(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1 = router.promote_to_earth(
            request_id="ind-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Solstice anchor alpha",
            category="core",
            reason="seed",
            topic_key="ind.e1",
        ).result_id
        w1 = router.ingest_water(
            request_id="ind-w1",
            content="Solstice water beta",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id
        w2 = router.ingest_water(
            request_id="ind-w2",
            content="Solstice water gamma",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id

        e_disp = router.create_air_edge(
            request_id="ind-edisp",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="disputed link",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).edge_id
        router.update_air_edge_status(
            request_id="ind-edisp-mark",
            edge_id=e_disp,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="disputed",
        )
        e_sup = router.create_air_edge(
            request_id="ind-esup",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="suppressed verified link",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        ).edge_id
        router.suppress_memory(
            request_id="ind-esup-do",
            target_dimension="air",
            target_id=e_sup,
            reason="suppressed",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )

        budget = FireBudgetConfig(max_tokens=1000, earth_ratio=0.40, water_ratio=0.20, air_ratio=0.40)

        # include_suppressed=True alone does NOT unlock disputed edges
        ctx_sup_only = router.assemble_fire_context(
            query="Solstice anchor",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            budget=budget,
            include_suppressed=True,
            include_disputed_air=False,
        )
        sup_only_air = {i.memory_id for i in ctx_sup_only.air_items}
        assert e_sup in sup_only_air
        assert e_disp not in sup_only_air

        # include_disputed_air=True alone does NOT unlock suppressed edges
        ctx_disp_only = router.assemble_fire_context(
            query="Solstice anchor",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            budget=budget,
            include_suppressed=False,
            include_disputed_air=True,
        )
        disp_only_air = {i.memory_id for i in ctx_disp_only.air_items}
        assert e_disp in disp_only_air
        assert e_sup not in disp_only_air

        # Both flags together by human unlock both cleanly with explicit tags
        ctx_both = router.assemble_fire_context(
            query="Solstice anchor",
            actor_id="human-1",
            actor_role=ActorRole.HUMAN,
            budget=budget,
            include_suppressed=True,
            include_disputed_air=True,
        )
        both_air = {i.memory_id: i.verification_status for i in ctx_both.air_items}
        assert both_air[e_disp] is VerificationStatus.DISPUTED
        assert both_air[e_sup] is VerificationStatus.VERIFIED
        assert "[SUPPRESSED]" in ctx_both.rendered_text
        assert "[disputed |" in ctx_both.rendered_text


# ---------------------------------------------------------------------------
# 9. Multi-Threaded Concurrency & Integrity
# ---------------------------------------------------------------------------
def test_concurrent_void_writes_and_fire_air_reads(tmp_path: Path) -> None:
    with _make_router(tmp_path, "void_conc.db") as router:
        e1 = router.promote_to_earth(
            request_id="vc-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Equinox concurrency anchor",
            category="core",
            reason="seed",
            topic_key="vc.e1",
        ).result_id
        w_ids = [
            router.ingest_water(
                request_id=f"vc-w-{i}",
                content=f"Equinox observation {i}",
                source_agent="dev-1",
                actor_role=ActorRole.DEVELOPER,
            ).result_id
            for i in range(12)
        ]

        errors: list[BaseException] = []
        stop_readers = threading.Event()
        budget = FireBudgetConfig(max_tokens=800, earth_ratio=0.4, water_ratio=0.3, air_ratio=0.3)

        def _writer() -> None:
            try:
                for i, wid in enumerate(w_ids):
                    sup = router.suppress_memory(
                        request_id=f"vc-sup-{i}",
                        target_dimension="water",
                        target_id=wid,
                        reason=f"suppress {i}",
                        actor_id="dev-1",
                        actor_role=ActorRole.DEVELOPER,
                    )
                    if i % 2 == 0:
                        router.unsuppress_memory(
                            request_id=f"vc-unsup-{i}",
                            suppression_id=sup.suppression_id,
                            reason=f"restore {i}",
                            actor_id="dev-1",
                            actor_role=ActorRole.DEVELOPER,
                        )
                    prop = router.submit_proposal(
                        request_id=f"vc-prop-{i}",
                        proposal_type=ProposalType.FLAG_CONTRADICTION,
                        target_dimension="water",
                        target_id=wid,
                        evidence_ids=[wid, e1],
                        proposed_payload={"i": i},
                        actor_id="dev-1",
                        actor_role=ActorRole.DEVELOPER,
                    )
                    if i % 2 == 0:
                        router.approve_proposal(
                            request_id=f"vc-ap-{i}",
                            proposal_id=prop.proposal_id,
                            actor_id="qc-1",
                            actor_role=ActorRole.QC_AGENT,
                            reason="approved",
                        )
                    else:
                        router.reject_proposal(
                            request_id=f"vc-rj-{i}",
                            proposal_id=prop.proposal_id,
                            actor_id="human-1",
                            actor_role=ActorRole.HUMAN,
                            reason="rejected",
                        )
            except BaseException as exc:
                errors.append(exc)

        def _reader(idx: int) -> int:
            reads = 0
            try:
                for _ in range(25):
                    ctx = router.assemble_fire_context(
                        query="Equinox observation",
                        actor_id=f"reader-{idx}",
                        actor_role=ActorRole.AGENT,
                        budget=budget,
                        telemetry_mode="batched",
                    )
                    assert ctx.tokens_used <= budget.max_tokens
                    reads += 1
                    if stop_readers.is_set() and reads >= 5:
                        break
            except BaseException as exc:
                errors.append(exc)
            return reads

        with ThreadPoolExecutor(max_workers=5) as pool:
            r_futs = [pool.submit(_reader, r) for r in range(4)]
            w_fut = pool.submit(_writer)
            w_fut.result()
            stop_readers.set()
            total_reads = sum(rf.result() for rf in r_futs)

        router.flush_telemetry()
        assert errors == []
        assert total_reads > 0

        ok, msgs = router.check_integrity()
        assert ok is True
        assert msgs == ["ok"]
        with router._read_connection() as ro:
            assert ro.execute("PRAGMA foreign_key_check;").fetchall() == []


# ---------------------------------------------------------------------------
# 10. Air-Edge Restore-Direction Safety (unsuppress NEVER reactivates deleted/rejected edges)
# ---------------------------------------------------------------------------
def test_air_edge_restore_direction_never_reactivates_deleted_or_rejected_edges(
    tmp_path: Path,
) -> None:
    with _make_router(tmp_path, "restore_dir.db") as router:
        e1 = router.promote_to_earth(
            request_id="rd-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Andromeda origin anchor",
            category="core",
            reason="seed",
            topic_key="rd.e1",
        ).result_id
        w_valid = router.ingest_water(
            request_id="rd-w-val",
            content="Andromeda valid neighbor",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id
        w_del = router.ingest_water(
            request_id="rd-w-del",
            content="Andromeda deleted-edge neighbor",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id
        w_rej = router.ingest_water(
            request_id="rd-w-rej",
            content="Andromeda rejected-edge neighbor",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).result_id

        edge_valid = router.create_air_edge(
            request_id="rd-edge-valid",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w_valid,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="valid active edge",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        ).edge_id
        edge_deleted = router.create_air_edge(
            request_id="rd-edge-del",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w_del,
            edge_type=AirEdgeType.FIXES,
            rationale="will be soft-deleted",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).edge_id
        edge_rejected = router.create_air_edge(
            request_id="rd-edge-rej",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w_rej,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="will be rejected",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        ).edge_id

        # Soft-delete edge_deleted and reject edge_rejected
        router.soft_delete_air_edge(
            request_id="rd-do-del",
            edge_id=edge_deleted,
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            reason="retired edge",
        )
        router.update_air_edge_status(
            request_id="rd-do-rej",
            edge_id=edge_rejected,
            verification_status=VerificationStatus.REJECTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="rejected edge",
        )

        # Suppress endpoint e1, then restore (unsuppress) e1
        sup_e1 = router.suppress_memory(
            request_id="rd-sup-e1",
            target_dimension="earth",
            target_id=e1,
            reason="temporary quarantine",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )
        router.unsuppress_memory(
            request_id="rd-unsup-e1",
            suppression_id=sup_e1.suppression_id,
            reason="restored",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
        )

        # After restoring e1: ONLY edge_valid is visible; edge_deleted and edge_rejected stay hidden!
        budget = FireBudgetConfig(max_tokens=1000, earth_ratio=0.40, water_ratio=0.20, air_ratio=0.40)
        ctx = router.assemble_fire_context(query="Andromeda origin", budget=budget, max_air_hops=2)
        air_ids = {i.memory_id for i in ctx.air_items}
        assert edge_valid in air_ids
        assert edge_deleted not in air_ids
        assert edge_rejected not in air_ids
        assert router.get_air_edge_by_id(edge_deleted).is_deleted is True  # type: ignore[union-attr]
        assert router.get_air_edge_by_id(edge_rejected).verification_status is VerificationStatus.REJECTED  # type: ignore[union-attr]
