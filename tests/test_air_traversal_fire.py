"""Step 5C tests: Deterministic AirTraverser & Fire Context Integration (v1.2.0)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import itertools
from pathlib import Path
import threading

import pytest

from memory5d import (
    AIR_SECTION_HEADER,
    ActorRole,
    AirEdgeType,
    AirSeed,
    AirTraverser,
    AuthorizationError,
    CharApproxTokenizer,
    EARTH_SECTION_HEADER,
    FireBudgetConfig,
    MemoryConfig,
    MemoryRouter,
    ValidationError,
    VerificationStatus,
    WATER_SECTION_HEADER,
    WhitespaceTokenizer,
)
from memory5d.security.access_control import EARTH_WRITE_ROLES
from memory5d.storage.database import open_connection


def _make_router(tmp_path: Path, name: str = "air_fire.db") -> MemoryRouter:
    return MemoryRouter(MemoryConfig(db_path=tmp_path / name))


def _add_earth(router: MemoryRouter, req: str, content: str, topic: str) -> str:
    return router.promote_to_earth(
        request_id=req,
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        content=content,
        category="architecture",
        reason=f"seed {req}",
        topic_key=topic,
    ).result_id


def _add_water(router: MemoryRouter, req: str, content: str) -> str:
    return router.ingest_water(
        request_id=req,
        content=content,
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    ).result_id


# ---------------------------------------------------------------------------
# 1 & 2. Deterministic Seed/Frontier Ordering & Seed-Order-Independent Global Cap
# ---------------------------------------------------------------------------
def test_seed_order_independent_global_cap_and_frontier_ordering(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1 = _add_earth(router, "so-e1", "Quantum alpha anchor", "so.e1")
        e2 = _add_earth(router, "so-e2", "Quantum beta anchor", "so.e2")
        w1 = _add_water(router, "so-w1", "Quantum gamma observation")
        w2 = _add_water(router, "so-w2", "Quantum delta observation")
        w3 = _add_water(router, "so-w3", "Quantum epsilon hop2 node")
        w4 = _add_water(router, "so-w4", "Quantum zeta hop2 node")

        # Create edges with distinct statuses and confidences across multiple seeds
        router.create_air_edge(
            request_id="so-edge-1",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w3,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="e1 to w3 verified high",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.95,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )
        router.create_air_edge(
            request_id="so-edge-2",
            src_dimension="earth",
            src_id=e2,
            dst_dimension="water",
            dst_id=w4,
            edge_type=AirEdgeType.FIXES,
            rationale="e2 to w4 verified mid",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.80,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )
        router.create_air_edge(
            request_id="so-edge-3",
            src_dimension="water",
            src_id=w1,
            dst_dimension="water",
            dst_id=w3,
            edge_type=AirEdgeType.CAUSES,
            rationale="w1 to w3 unverified high",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.99,
        )
        router.create_air_edge(
            request_id="so-edge-4",
            src_dimension="water",
            src_id=w2,
            dst_dimension="water",
            dst_id=w4,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="w2 to w4 unverified low",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.40,
        )
        # Hop 2 edge between w3 and w4
        router.create_air_edge(
            request_id="so-edge-5",
            src_dimension="water",
            src_id=w3,
            dst_dimension="water",
            dst_id=w4,
            edge_type=AirEdgeType.CORRECTS,
            rationale="hop2 w3 to w4",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.90,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )

        traverser = AirTraverser()
        base_seeds = [
            AirSeed("earth", e1),
            AirSeed("earth", e2),
            AirSeed("water", w1),
            AirSeed("water", w2),
        ]

        # Test every permutation of seed order under a tight global cap (max_total_air_candidates=3)
        with router._read_connection() as ro:
            baseline = traverser.traverse(
                ro,
                seeds=base_seeds,
                max_hops=2,
                max_edges_per_node=10,
                max_total_air_candidates=3,
            )
            baseline_sig = [
                (c.edge.edge_id, c.effective_path_status, c.hop_distance)
                for c in baseline
            ]
            assert len(baseline_sig) == 3
            # Verified edges must rank ahead of unverified despite w1's 0.99 confidence
            assert baseline[0].effective_path_status is VerificationStatus.VERIFIED
            assert baseline[1].effective_path_status is VerificationStatus.VERIFIED
            assert baseline[0].edge.confidence == pytest.approx(0.95)
            assert baseline[1].edge.confidence == pytest.approx(0.80)

            for perm in itertools.permutations(base_seeds):
                res = traverser.traverse(
                    ro,
                    seeds=list(perm),
                    max_hops=2,
                    max_edges_per_node=10,
                    max_total_air_candidates=3,
                )
                sig = [
                    (c.edge.edge_id, c.effective_path_status, c.hop_distance)
                    for c in res
                ]
                assert sig == baseline_sig


# ---------------------------------------------------------------------------
# 3, 4 & 5. Edge Deduplication, Bidirectional Lookup & Direction Preservation
# ---------------------------------------------------------------------------
def test_dedup_bidirectional_lookup_and_direction_preservation(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e_seed = _add_earth(router, "bi-seed", "Hyperion seed anchor", "bi.seed")
        w_out = _add_water(router, "bi-out", "Outgoing neighbor node")
        w_in = _add_water(router, "bi-in", "Incoming neighbor node")

        # Outgoing edge: e_seed --causes--> w_out
        e_outgoing = router.create_air_edge(
            request_id="bi-e-out",
            src_dimension="earth",
            src_id=e_seed,
            dst_dimension="water",
            dst_id=w_out,
            edge_type=AirEdgeType.CAUSES,
            rationale="seed causes outgoing",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.85,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )
        # Incoming edge pointing INTO seed: w_in --fixes--> e_seed
        e_incoming = router.create_air_edge(
            request_id="bi-e-in",
            src_dimension="water",
            src_id=w_in,
            dst_dimension="earth",
            dst_id=e_seed,
            edge_type=AirEdgeType.FIXES,
            rationale="incoming fixes seed",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.90,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )
        # Shared bridge between w_out and w_in (reachable from both hop-1 neighbors -> must dedup)
        e_bridge = router.create_air_edge(
            request_id="bi-e-bridge",
            src_dimension="water",
            src_id=w_out,
            dst_dimension="water",
            dst_id=w_in,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="shared hop2 bridge",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.70,
        )

        traverser = AirTraverser()
        with router._read_connection() as ro:
            cands = traverser.traverse(
                ro,
                seeds=[AirSeed("earth", e_seed)],
                max_hops=2,
            )

        ids = [c.edge.edge_id for c in cands]
        # Every edge appears exactly once (no duplicate bridge)
        assert len(ids) == len(set(ids)) == 3
        assert set(ids) == {e_outgoing.edge_id, e_incoming.edge_id, e_bridge.edge_id}

        by_id = {c.edge.edge_id: c for c in cands}
        # Incoming edge MUST preserve original direction: w_in --fixes--> e_seed
        inc = by_id[e_incoming.edge_id]
        assert inc.src_id == w_in
        assert inc.dst_id == e_seed
        assert inc.edge.edge_type is AirEdgeType.FIXES

        # Verify Fire rendered text also preserves exact direction
        ctx = router.assemble_fire_context(
            query="Hyperion seed",
            budget=FireBudgetConfig(max_tokens=1000, earth_ratio=0.4, water_ratio=0.2, air_ratio=0.4),
            max_air_hops=2,
        )
        assert AIR_SECTION_HEADER in ctx.rendered_text
        assert f"[verified | {w_in} --fixes--> {e_seed} | conf=0.90]" in ctx.rendered_text
        assert f"[verified | {e_seed} --causes--> {w_out} | conf=0.85]" in ctx.rendered_text


# ---------------------------------------------------------------------------
# 6 & 7. Weakest-Link Multi-Hop Trust Propagation & verified_only BFS Pruning
# ---------------------------------------------------------------------------
def test_weakest_link_and_verified_only_bfs_pruning(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        n0 = _add_earth(router, "wl-n0", "Zephyr origin anchor", "wl.n0")
        n1_ver = _add_water(router, "wl-n1v", "Verified hop1 node")
        n2_ver = _add_water(router, "wl-n2v", "Verified hop2 node")
        n1_unv = _add_water(router, "wl-n1u", "Unverified hop1 node")
        n2_unv = _add_water(router, "wl-n2u", "Verified hop2 behind unverified")
        n1_disp = _add_water(router, "wl-n1d", "Disputed hop1 node")
        n2_disp = _add_water(router, "wl-n2d", "Verified hop2 behind disputed")
        n1_rej = _add_water(router, "wl-n1r", "Rejected hop1 node")
        n2_rej = _add_water(router, "wl-n2r", "Verified hop2 behind rejected")

        # Chain A: verified -> verified (effective: verified)
        router.create_air_edge(
            request_id="wl-a1",
            src_dimension="earth",
            src_id=n0,
            dst_dimension="water",
            dst_id=n1_ver,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="a1 verified",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.90,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )
        e_a2 = router.create_air_edge(
            request_id="wl-a2",
            src_dimension="water",
            src_id=n1_ver,
            dst_dimension="water",
            dst_id=n2_ver,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="a2 verified",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.88,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        # Chain B: unverified -> verified (effective: UNVERIFIED; pruned when verified_only=True)
        e_b1 = router.create_air_edge(
            request_id="wl-b1",
            src_dimension="earth",
            src_id=n0,
            dst_dimension="water",
            dst_id=n1_unv,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="b1 unverified",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.80,
        )
        e_b2 = router.create_air_edge(
            request_id="wl-b2",
            src_dimension="water",
            src_id=n1_unv,
            dst_dimension="water",
            dst_id=n2_unv,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="b2 verified behind unverified",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.99,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        # Chain C: disputed -> verified (excluded by default; effective: DISPUTED when authorized)
        e_c1 = router.create_air_edge(
            request_id="wl-c1",
            src_dimension="earth",
            src_id=n0,
            dst_dimension="water",
            dst_id=n1_disp,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="c1 disputed",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.75,
        )
        router.update_air_edge_status(
            request_id="wl-c1-disp",
            edge_id=e_c1.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="disputed link",
        )
        e_c2 = router.create_air_edge(
            request_id="wl-c2",
            src_dimension="water",
            src_id=n1_disp,
            dst_dimension="water",
            dst_id=n2_disp,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="c2 verified behind disputed",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.95,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        # Chain D: rejected -> verified (NEVER traversed)
        e_d1 = router.create_air_edge(
            request_id="wl-d1",
            src_dimension="earth",
            src_id=n0,
            dst_dimension="water",
            dst_id=n1_rej,
            edge_type=AirEdgeType.CAUSES,
            rationale="d1 rejected",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            confidence=0.70,
        )
        router.update_air_edge_status(
            request_id="wl-d1-rej",
            edge_id=e_d1.edge_id,
            verification_status=VerificationStatus.REJECTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="rejected link",
        )
        e_d2 = router.create_air_edge(
            request_id="wl-d2",
            src_dimension="water",
            src_id=n1_rej,
            dst_dimension="water",
            dst_id=n2_rej,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="d2 verified behind rejected",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.95,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        traverser = AirTraverser()
        with router._read_connection() as ro:
            # Default traversal: Chain A (verified), Chain B (weakest-link=unverified);
            # Chain C (disputed) and Chain D (rejected) excluded.
            default_res = traverser.traverse(ro, seeds=[AirSeed("earth", n0)], max_hops=2)
            by_id = {c.edge.edge_id: c for c in default_res}
            assert by_id[e_a2.edge_id].effective_path_status is VerificationStatus.VERIFIED
            assert by_id[e_b1.edge_id].effective_path_status is VerificationStatus.UNVERIFIED
            # Weakest-link rule: verified hop2 behind unverified hop1 MUST be UNVERIFIED
            assert by_id[e_b2.edge_id].effective_path_status is VerificationStatus.UNVERIFIED
            assert e_c1.edge_id not in by_id and e_c2.edge_id not in by_id
            assert e_d1.edge_id not in by_id and e_d2.edge_id not in by_id

            # verified_only=True prunes unverified intermediate hop DURING BFS -> e_b2 unreachable!
            ver_only = traverser.traverse(
                ro, seeds=[AirSeed("earth", n0)], max_hops=2, verified_only=True
            )
            ver_ids = {c.edge.edge_id for c in ver_only}
            assert e_a2.edge_id in ver_ids
            assert e_b1.edge_id not in ver_ids
            assert e_b2.edge_id not in ver_ids

            # include_disputed_air=True reaches Chain C with effective status DISPUTED, still excludes Chain D
            with_disp = traverser.traverse(
                ro, seeds=[AirSeed("earth", n0)], max_hops=2, include_disputed_air=True
            )
            disp_by_id = {c.edge.edge_id: c for c in with_disp}
            assert disp_by_id[e_c1.edge_id].effective_path_status is VerificationStatus.DISPUTED
            assert disp_by_id[e_c2.edge_id].effective_path_status is VerificationStatus.DISPUTED
            assert e_d1.edge_id not in disp_by_id and e_d2.edge_id not in disp_by_id


# ---------------------------------------------------------------------------
# 8. include_disputed_air=True RBAC via MemoryRouter
# ---------------------------------------------------------------------------
def test_include_disputed_air_rbac_enforced_by_router(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e1 = _add_earth(router, "disp-e1", "Cobalt disputed anchor", "disp.e1")
        w1 = _add_water(router, "disp-w1", "Cobalt neighbor")
        edge = router.create_air_edge(
            request_id="disp-edge",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="disputed contradiction rationale",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        router.update_air_edge_status(
            request_id="disp-mark",
            edge_id=edge.edge_id,
            verification_status=VerificationStatus.DISPUTED,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="under review",
        )

        budget = FireBudgetConfig(max_tokens=800, earth_ratio=0.4, water_ratio=0.2, air_ratio=0.4)

        # All non-EARTH_WRITE_ROLES fail closed with AuthorizationError
        for role in ActorRole:
            if role in EARTH_WRITE_ROLES:
                continue
            with pytest.raises(AuthorizationError):
                router.assemble_fire_context(
                    query="Cobalt disputed",
                    actor_id=f"u-{role.value}",
                    actor_role=role,
                    budget=budget,
                    include_disputed_air=True,
                )

        # qc_agent and human succeed and see [disputed | ...] tag
        for priv_role in (ActorRole.QC_AGENT, ActorRole.HUMAN):
            ctx = router.assemble_fire_context(
                query="Cobalt disputed",
                actor_id=f"priv-{priv_role.value}",
                actor_role=priv_role,
                budget=budget,
                include_disputed_air=True,
            )
            assert any(item.memory_id == edge.edge_id for item in ctx.air_items)
            assert f"[disputed | {e1} --contradicts--> {w1}" in ctx.rendered_text


# ---------------------------------------------------------------------------
# 9. Superseded, Soft-Deleted & Rejected Filtering (0% Bleed-Through)
# ---------------------------------------------------------------------------
def test_zero_bleed_through_for_superseded_deleted_and_rejected(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        e_active = _add_earth(router, "zb-e1", "Obsidian active seed", "zb.active")
        e_sup_v1 = _add_earth(router, "zb-sup1", "Obsidian old version", "zb.sup")
        e_del = _add_earth(router, "zb-del", "Obsidian to delete", "zb.del")
        w_ok = _add_water(router, "zb-wok", "Obsidian healthy neighbor")
        w_for_del_edge = _add_water(router, "zb-wde", "Obsidian soft-deleted edge target")

        # Edge to Earth record that will be superseded
        e_to_sup = router.create_air_edge(
            request_id="zb-edge-sup",
            src_dimension="earth",
            src_id=e_active,
            dst_dimension="earth",
            dst_id=e_sup_v1,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="points to soon-superseded earth",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )
        # Edge to Earth record that will be soft-deleted
        e_to_del_earth = router.create_air_edge(
            request_id="zb-edge-del-e",
            src_dimension="earth",
            src_id=e_active,
            dst_dimension="earth",
            dst_id=e_del,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="points to soon-deleted earth",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )
        # Edge that itself will be soft-deleted
        e_soft_del = router.create_air_edge(
            request_id="zb-edge-self-del",
            src_dimension="earth",
            src_id=e_active,
            dst_dimension="water",
            dst_id=w_for_del_edge,
            edge_type=AirEdgeType.FIXES,
            rationale="soft-deleted edge",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        # Healthy active edge
        e_healthy = router.create_air_edge(
            request_id="zb-edge-ok",
            src_dimension="earth",
            src_id=e_active,
            dst_dimension="water",
            dst_id=w_ok,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="healthy active edge",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        # Now supersede e_sup_v1, soft-delete e_del, and soft-delete e_soft_del
        router.supersede_earth(
            request_id="zb-sup2",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Obsidian new version",
            category="architecture",
            reason="supersede",
            supersedes_memory_id=e_sup_v1,
        )
        router.soft_delete_earth(
            request_id="zb-del-exec",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            memory_id=e_del,
            reason="retired",
        )
        router.soft_delete_air_edge(
            request_id="zb-self-del-exec",
            edge_id=e_soft_del.edge_id,
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
            reason="retired edge",
        )

        ctx = router.assemble_fire_context(
            query="Obsidian active",
            budget=FireBudgetConfig(max_tokens=1000, earth_ratio=0.4, water_ratio=0.2, air_ratio=0.4),
        )
        air_ids = {item.memory_id for item in ctx.air_items}
        assert air_ids == {e_healthy.edge_id}
        assert e_to_sup.edge_id not in air_ids
        assert e_to_del_earth.edge_id not in air_ids
        assert e_soft_del.edge_id not in air_ids


# ---------------------------------------------------------------------------
# 10 & 11. SQL-Level max_edges_per_node Bound, Cycle Safety & max_hops Validation
# ---------------------------------------------------------------------------
def test_hub_bound_cycle_safety_and_max_hops_cap(tmp_path: Path) -> None:
    with _make_router(tmp_path) as router:
        hub = _add_earth(router, "hub-e0", "Nebula hub anchor", "hub.e0")
        ring_a = _add_water(router, "hub-ra", "Ring node A")
        ring_b = _add_water(router, "hub-rb", "Ring node B")
        hop3_node = _add_water(router, "hub-h3", "Hop 3 distant node")

        # 15 edges radiating from hub -> max_edges_per_node=5 must bound SQL output to 5
        for i in range(15):
            wn = _add_water(router, f"hub-w-{i}", f"Spoke {i}")
            router.create_air_edge(
                request_id=f"hub-edge-{i}",
                src_dimension="earth",
                src_id=hub,
                dst_dimension="water",
                dst_id=wn,
                edge_type=AirEdgeType.RELATES_TO,
                rationale=f"spoke {i}",
                actor_id="dev-1",
                actor_role=ActorRole.DEVELOPER,
                confidence=round(0.1 + 0.05 * i, 2),
            )

        # Cycle: ring_a <-> ring_b <-> hub, plus hop3_node off ring_b
        router.create_air_edge(
            request_id="cyc-1",
            src_dimension="water",
            src_id=ring_a,
            dst_dimension="water",
            dst_id=ring_b,
            edge_type=AirEdgeType.CAUSES,
            rationale="a to b",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.95,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )
        router.create_air_edge(
            request_id="cyc-2",
            src_dimension="water",
            src_id=ring_b,
            dst_dimension="water",
            dst_id=ring_a,
            edge_type=AirEdgeType.FIXES,
            rationale="b to a cycle",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.94,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )
        e_hop2 = router.create_air_edge(
            request_id="cyc-3",
            src_dimension="water",
            src_id=ring_b,
            dst_dimension="water",
            dst_id=hop3_node,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="hop 2 from ring_a",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            confidence=0.90,
            verification_status=VerificationStatus.VERIFIED,
            reason="ok",
        )

        traverser = AirTraverser()
        with router._read_connection() as ro:
            # Hub bounded strictly to 5 edges at hop=1
            hub_res = traverser.traverse(
                ro,
                seeds=[AirSeed("earth", hub)],
                max_hops=1,
                max_edges_per_node=5,
                max_total_air_candidates=30,
            )
            assert len(hub_res) == 5
            # Top 5 highest confidence spokes selected by SQL ORDER BY ... LIMIT 5
            assert [c.edge.confidence for c in hub_res] == pytest.approx(
                [0.80, 0.75, 0.70, 0.65, 0.60]
            )

            # Cycle terminates cleanly even at max_hops=4; hop=1 stops before e_hop2
            cyc_h1 = traverser.traverse(
                ro, seeds=[AirSeed("water", ring_a)], max_hops=1
            )
            assert e_hop2.edge_id not in {c.edge.edge_id for c in cyc_h1}
            cyc_h4 = traverser.traverse(
                ro, seeds=[AirSeed("water", ring_a)], max_hops=4
            )
            assert e_hop2.edge_id in {c.edge.edge_id for c in cyc_h4}
            assert len(cyc_h4) == len({c.edge.edge_id for c in cyc_h4})

            # Out-of-range max_hops / limits rejected fail-closed
            for bad_hops in (0, 5, -1, True):
                with pytest.raises(ValidationError):
                    traverser.traverse(
                        ro, seeds=[AirSeed("earth", hub)], max_hops=bad_hops  # type: ignore[arg-type]
                    )
            with pytest.raises(ValidationError):
                traverser.traverse(ro, seeds=[AirSeed("earth", hub)], max_edges_per_node=0)
            with pytest.raises(ValidationError):
                traverser.traverse(
                    ro, seeds=[AirSeed("earth", hub)], max_total_air_candidates=0
                )

    # Read-write connection (query_only=0) rejected fail-closed
    rw_conn = open_connection(tmp_path / "air_fire.db", read_only=False)
    try:
        with pytest.raises(ValidationError):
            AirTraverser().traverse(rw_conn, seeds=[AirSeed("earth", hub)])
    finally:
        rw_conn.close()


# ---------------------------------------------------------------------------
# 12. Strict Token Budget, Sequential retrieval_rank & Telemetry source_dimension='air'
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("tokenizer", [WhitespaceTokenizer(), CharApproxTokenizer()])
def test_fire_air_strict_token_budget_and_telemetry_logging(
    tmp_path: Path, tokenizer: WhitespaceTokenizer | CharApproxTokenizer
) -> None:
    db_path = tmp_path / f"budget_{tokenizer.tokenizer_id}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1 = _add_earth(
            router,
            "b-e1",
            "Titanium storage durability invariant " + " ".join(f"word{i}" for i in range(25)),
            "b.e1",
        )
        w1 = _add_water(
            router,
            "b-w1",
            "Titanium operational observation " + " ".join(f"log{i}" for i in range(25)),
        )
        for i in range(6):
            wn = _add_water(router, f"b-wn-{i}", f"Target node {i}")
            router.create_air_edge(
                request_id=f"b-air-{i}",
                src_dimension="earth",
                src_id=e1,
                dst_dimension="water",
                dst_id=wn,
                edge_type=AirEdgeType.SUPPORTS,
                rationale=f"Association rationale {i} " + " ".join(f"detail{j}" for j in range(15)),
                actor_id="qc-1",
                actor_role=ActorRole.QC_AGENT,
                confidence=round(0.95 - 0.05 * i, 2),
                verification_status=VerificationStatus.VERIFIED,
                reason="ok",
            )

        budget = FireBudgetConfig(
            max_tokens=140,
            earth_ratio=0.35,
            water_ratio=0.30,
            air_ratio=0.35,
            allow_spillover=False,
        )
        ctx = router.assemble_fire_context(
            query="Titanium storage observation",
            budget=budget,
            tokenizer=tokenizer,
        )
        assert ctx.telemetry_committed is True
        assert ctx.tokens_used <= budget.max_tokens
        assert tokenizer.count_tokens(ctx.rendered_text) == ctx.tokens_used
        assert len(ctx.earth_items) >= 1
        assert len(ctx.air_items) >= 1
        assert AIR_SECTION_HEADER in ctx.rendered_text

        # Strictly sequential 1..N retrieval_rank across earth + water + air
        ranks = [item.retrieval_rank for item in ctx.all_items]
        assert ranks == list(range(1, len(ctx.all_items) + 1))

        # Verify fire_retrieval_items persisted source_dimension='air'
        with router._read_connection() as ro:
            rows = ro.execute(
                """
                SELECT retrieval_rank, memory_id, source_dimension
                FROM fire_retrieval_items
                WHERE query_id = ?
                ORDER BY retrieval_rank ASC
                """,
                (ctx.query_id,),
            ).fetchall()
            assert len(rows) == len(ctx.all_items)
            assert any(r["source_dimension"] == "air" for r in rows)
            for row, item in zip(rows, ctx.all_items):
                assert row["retrieval_rank"] == item.retrieval_rank
                assert row["memory_id"] == item.memory_id
                assert row["source_dimension"] == item.source_dimension


# ---------------------------------------------------------------------------
# 13. Exact air_ratio == 0.0 v1.1.1 Parity Test
# ---------------------------------------------------------------------------
def test_exact_air_ratio_zero_v1_1_1_parity(tmp_path: Path) -> None:
    with _make_router(tmp_path, "parity_same_db.db") as router:
        e1 = _add_earth(router, "p-e1", "Emerald canonical fact alpha", "p.e1")
        e2 = _add_earth(router, "p-e2", "Emerald canonical fact beta", "p.e2")
        w1 = _add_water(router, "p-w1", "Emerald operational log gamma")

        default_budget = FireBudgetConfig(max_tokens=500)  # air_ratio=0.0 default

        # Baseline Fire retrieval BEFORE any Air edges exist
        ctx_before = router.assemble_fire_context(
            query="Emerald canonical operational", budget=default_budget
        )

        # Add both verified and unverified Air edges touching the exact same seeds
        router.create_air_edge(
            request_id="p-air-1",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="earth",
            dst_id=e2,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="Air edge present in DB must NOT affect air_ratio=0.0",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            verification_status=VerificationStatus.VERIFIED,
            reason="verified",
        )
        router.create_air_edge(
            request_id="p-air-2",
            src_dimension="earth",
            src_id=e1,
            dst_dimension="water",
            dst_id=w1,
            edge_type=AirEdgeType.RELATES_TO,
            rationale="Unverified Air edge also ignored",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )

        # Fire retrieval AFTER Air edges exist with air_ratio=0.0 must be 100% identical
        ctx_after = router.assemble_fire_context(
            query="Emerald canonical operational", budget=default_budget
        )

        assert ctx_after.air_items == ()
        assert AIR_SECTION_HEADER not in ctx_after.rendered_text
        assert EARTH_SECTION_HEADER in ctx_after.rendered_text
        assert WATER_SECTION_HEADER in ctx_after.rendered_text
        assert ctx_after.tokens_used == ctx_before.tokens_used
        assert ctx_after.rendered_text == ctx_before.rendered_text
        assert ctx_after.earth_items == ctx_before.earth_items
        assert ctx_after.water_items == ctx_before.water_items
        assert ctx_after.all_items == ctx_before.all_items

        # Retrieval log rows match identically and contain zero 'air' items
        with router._read_connection() as ro:
            before_rows = ro.execute(
                """
                SELECT retrieval_rank, memory_id, source_dimension, relevance_score
                FROM fire_retrieval_items
                WHERE query_id = ?
                ORDER BY retrieval_rank ASC
                """,
                (ctx_before.query_id,),
            ).fetchall()
            after_rows = ro.execute(
                """
                SELECT retrieval_rank, memory_id, source_dimension, relevance_score
                FROM fire_retrieval_items
                WHERE query_id = ?
                ORDER BY retrieval_rank ASC
                """,
                (ctx_after.query_id,),
            ).fetchall()
            assert [tuple(r) for r in after_rows] == [tuple(r) for r in before_rows]
            assert all(r["source_dimension"] != "air" for r in after_rows)


# ---------------------------------------------------------------------------
# 14. Concurrent Read-Only Fire+Air Retrieval Alongside Serialized Writes
# ---------------------------------------------------------------------------
def test_concurrent_fire_air_reads_and_serialized_writes(tmp_path: Path) -> None:
    with _make_router(tmp_path, "air_fire_conc.db") as router:
        e1 = _add_earth(router, "cf-e1", "Valkyrie concurrency anchor", "cf.e1")
        water_ids = [
            _add_water(router, f"cf-w-{i}", f"Valkyrie observation {i}")
            for i in range(16)
        ]

        errors: list[BaseException] = []
        stop_readers = threading.Event()
        budget = FireBudgetConfig(max_tokens=600, earth_ratio=0.4, water_ratio=0.3, air_ratio=0.3)

        def _writer(idx: int) -> None:
            try:
                for offset in range(4):
                    wid = water_ids[idx * 4 + offset]
                    edge = router.create_air_edge(
                        request_id=f"cf-air-{idx}-{offset}",
                        src_dimension="earth",
                        src_id=e1,
                        dst_dimension="water",
                        dst_id=wid,
                        edge_type=AirEdgeType.SUPPORTS,
                        rationale=f"concurrent link {idx}:{offset}",
                        actor_id=f"dev-{idx}",
                        actor_role=ActorRole.DEVELOPER,
                    )
                    if offset % 2 == 0:
                        router.verify_air_edge(
                            request_id=f"cf-ver-{idx}-{offset}",
                            edge_id=edge.edge_id,
                            actor_id="qc-1",
                            actor_role=ActorRole.QC_AGENT,
                            reason="verified",
                        )
            except BaseException as exc:
                errors.append(exc)

        def _reader(idx: int) -> int:
            count = 0
            try:
                while not stop_readers.is_set():
                    ctx = router.assemble_fire_context(
                        query="Valkyrie concurrency observation",
                        actor_id=f"reader-{idx}",
                        actor_role=ActorRole.AGENT,
                        budget=budget,
                        telemetry_mode="batched",
                    )
                    assert ctx.tokens_used <= budget.max_tokens
                    count += 1
            except BaseException as exc:
                errors.append(exc)
            return count

        with ThreadPoolExecutor(max_workers=8) as pool:
            r_futs = [pool.submit(_reader, r) for r in range(4)]
            w_futs = [pool.submit(_writer, w) for w in range(4)]
            for wf in w_futs:
                wf.result()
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
