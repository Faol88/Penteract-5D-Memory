"""Step 6C tests: Deterministic Void-Pass (Consolidation, Noise Regulation & Reconciliation)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    AirEdgeType,
    MemoryConfig,
    MemoryRouter,
    ProposalStatus,
    ProposalType,
    ValidationError,
    VerificationStatus,
    VoidPassConfig,
    VoidPassEngine,
    compute_void_dedup_hash,
    count_independent_sources,
)
from memory5d.storage.database import open_connection


def _iso_offset_days(days: int) -> str:
    """Return a UTC ISO-8601 timestamp (YYYY-MM-DDTHH:MM:SS.000Z) offset from now."""
    dt = datetime.now(timezone.utc) + timedelta(days=days)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _make_router(tmp_path: Path, name: str = "void_pass.db") -> MemoryRouter:
    return MemoryRouter(MemoryConfig(db_path=tmp_path / name))


def _set_water_timestamp(db_path: Path, event_id: str, ts: str) -> None:
    """Backdate a Water record's timestamp directly for deterministic age testing."""
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("UPDATE water SET timestamp = ? WHERE event_id = ?", (ts, event_id))
        conn.commit()
    finally:
        conn.close()


def _all_table_counts(conn: sqlite3.Connection) -> dict[str, int]:
    tables = (
        "earth",
        "water",
        "air_edges",
        "memory_suppressions",
        "governance_proposals",
        "audit_events",
        "provenance",
        "write_requests",
        "system_meta",
    )
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in tables}


# ---------------------------------------------------------------------------
# 1 & 2. True Read-Only dry_run=True & pass^5 Absolute Determinism
# ---------------------------------------------------------------------------
def test_dry_run_is_strictly_read_only_and_pass5_deterministic(tmp_path: Path) -> None:
    db_path = tmp_path / "dry_det.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        e1 = router.promote_to_earth(
            request_id="dd-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Canonical WAL rule v1",
            category="storage",
            reason="seed",
            topic_key="dd.wal",
            origin="doc:spec-1",
        ).result_id
        w_stale = router.ingest_water(
            request_id="dd-w-stale",
            content="Old noisy log",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            origin="log:old-1",
        ).result_id
        w_conflict = router.ingest_water(
            request_id="dd-w-conf",
            content="Conflicting observation against WAL rule",
            source_agent="res-1",
            actor_role=ActorRole.RESEARCH,
            origin="audit:run-9",
        ).result_id
        router.create_air_edge(
            request_id="dd-edge-conf",
            src_dimension="water",
            src_id=w_conflict,
            dst_dimension="earth",
            dst_id=e1,
            edge_type=AirEdgeType.CONTRADICTS,
            rationale="direct contradiction",
            actor_id="res-1",
            actor_role=ActorRole.RESEARCH,
            confidence=0.85,
            origin="audit:run-9",
        )

    _set_water_timestamp(db_path, w_stale, _iso_offset_days(-365))

    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        observer = open_connection(db_path, read_only=True)
        try:
            dv_before = observer.execute("PRAGMA data_version;").fetchone()[0]
            counts_before = _all_table_counts(observer)

            engine = VoidPassEngine()
            cfg = VoidPassConfig(
                dry_run=True,
                reference_time=_iso_offset_days(1),
                noise_min_age_days=30,
            )

            reports = [engine.run(router, cfg) for _ in range(5)]

            # pass^5: all 5 reports are 100% identical
            for r in reports[1:]:
                assert r == reports[0]
            assert reports[0].dry_run is True
            assert reports[0].proposals_planned >= 2
            assert reports[0].proposals_submitted == 0

            # True read-only: PRAGMA data_version and EVERY table count unchanged
            dv_after = observer.execute("PRAGMA data_version;").fetchone()[0]
            counts_after = _all_table_counts(observer)
            assert dv_after == dv_before
            assert counts_after == counts_before
        finally:
            observer.close()


# ---------------------------------------------------------------------------
# 3 & 4. Fixed Snapshot Window, Incremental Cursoring, Hard Caps & Safe Resume
# ---------------------------------------------------------------------------
def test_snapshot_boundary_incremental_cursor_caps_and_safe_resume(tmp_path: Path) -> None:
    db_path = tmp_path / "cursor_caps.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        w_ids = [
            router.ingest_water(
                request_id=f"cur-w-{i}",
                content=f"Stale observation {i}",
                source_agent="dev-1",
                actor_role=ActorRole.DEVELOPER,
                origin=f"log:cur-{i}",
            ).result_id
            for i in range(6)
        ]

    # Assign deterministic timestamps: 5 inside snapshot window, 1 AFTER snapshot_upper_bound
    timestamps = [
        "2026-01-01T00:00:00.000Z",
        "2026-01-02T00:00:00.000Z",
        "2026-01-03T00:00:00.000Z",
        "2026-01-04T00:00:00.000Z",
        "2026-01-05T00:00:00.000Z",
        "2026-06-01T00:00:00.000Z",  # newer than snapshot_upper_bound 2026-03-01
    ]
    for wid, ts in zip(w_ids, timestamps):
        _set_water_timestamp(db_path, wid, ts)

    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        engine = VoidPassEngine()
        upper = "2026-03-01T00:00:00.000Z"

        # Pass 1 capped at 3 candidates, batch_size=2 -> processes first 3, sets high_watermark
        r1 = engine.run(
            router,
            VoidPassConfig(
                dry_run=True,
                reference_time=upper,
                max_candidates_per_pass=3,
                batch_size=2,
                max_proposals_per_pass=2,
            ),
        )
        assert r1.capped is True
        assert r1.candidates_scanned == 3
        assert r1.batches_processed == 2
        assert r1.proposals_planned == 2  # hard cap enforced
        assert r1.high_watermark_timestamp == "2026-01-03T00:00:00.000Z"

        # Pass 2 resumes from high_watermark_timestamp -> captures remaining 2 in window, excludes 2026-06-01
        r2 = engine.run(
            router,
            VoidPassConfig(
                dry_run=True,
                reference_time=upper,
                since_timestamp=r1.high_watermark_timestamp,
                max_candidates_per_pass=10,
                batch_size=2,
            ),
        )
        assert r2.capped is False
        # Records 2, 3, 4 (inclusive >= 2026-01-03, <= 2026-03-01); record 5 (2026-06-01) EXCLUDED!
        planned_ids = {p.target_id for p in r2.planned_proposals}
        assert w_ids[5] not in planned_ids
        assert w_ids[3] in planned_ids and w_ids[4] in planned_ids

        # Safe resume after simulated mid-pass submission failure:
        # First fail on 2nd submit_proposal call, then re-run cleanly -> 0 duplicates!
        real_submit = router.submit_proposal
        calls = {"n": 0}

        def _flaky_submit(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("simulated mid-pass crash")
            return real_submit(*args, **kwargs)

        router.submit_proposal = _flaky_submit  # type: ignore[method-assign]
        try:
            with pytest.raises(RuntimeError, match="simulated mid-pass crash"):
                engine.run(
                    router,
                    VoidPassConfig(
                        dry_run=False,
                        reference_time=upper,
                        max_candidates_per_pass=5,
                    ),
                )
        finally:
            router.submit_proposal = real_submit  # type: ignore[method-assign]

        # Re-run full pass after crash -> resumes cleanly with 0 duplicate pending proposals
        resumed = engine.run(
            router,
            VoidPassConfig(
                dry_run=False,
                reference_time=upper,
                max_candidates_per_pass=5,
            ),
        )
        assert resumed.completed is True
        pending = router.list_proposals(status=ProposalStatus.PENDING, limit=100)
        assert len(pending) == 5  # exact 5 records in window, 0 duplicates!


# ---------------------------------------------------------------------------
# 5. Strict Independent Source Anti-Gaming Test (actor_id AND source_ref)
# ---------------------------------------------------------------------------
def test_strict_independent_source_anti_gaming(tmp_path: Path) -> None:
    # Direct unit verification of bipartite independence counter
    assert count_independent_sources([("dev-1", "src-1")] * 10) == 1
    assert count_independent_sources([("dev-1", f"src-{i}") for i in range(10)]) == 1
    assert count_independent_sources([("dev-1", "same-doc"), ("dev-2", "same-doc")]) == 1
    assert count_independent_sources([("dev-1", "unknown"), ("dev-2", "")]) == 0
    assert count_independent_sources([("dev-1", "ticket:1"), ("res-2", "audit:2")]) == 2

    with _make_router(tmp_path, "antigaming.db") as router:
        # Case A: 10 corroborating records & edges from the SAME actor_id -> 0 proposals
        w_same_actor = router.ingest_water(
            request_id="ag-sa-main",
            content="Claim from single actor",
            source_agent="dev-solo",
            actor_role=ActorRole.DEVELOPER,
            origin="ticket:SA-0",
        ).result_id
        for i in range(10):
            sup_w = router.ingest_water(
                request_id=f"ag-sa-s-{i}",
                content=f"Repeat observation {i}",
                source_agent="dev-solo",
                actor_role=ActorRole.DEVELOPER,
                origin=f"ticket:SA-{i + 1}",
            ).result_id
            router.create_air_edge(
                request_id=f"ag-sa-e-{i}",
                src_dimension="water",
                src_id=sup_w,
                dst_dimension="water",
                dst_id=w_same_actor,
                edge_type=AirEdgeType.SUPPORTS,
                rationale="self corroboration",
                actor_id="dev-solo",
                actor_role=ActorRole.DEVELOPER,
                confidence=0.95,
                origin=f"ticket:SA-E-{i}",
            )

        # Case B: Agent A and Agent B copying the SAME source_ref -> 0 proposals
        w_copied = router.ingest_water(
            request_id="ag-cp-main",
            content="Claim copied from one report",
            source_agent="agent-A",
            actor_role=ActorRole.DEVELOPER,
            origin="report:SHARED-42",
        ).result_id
        w_copy_b = router.ingest_water(
            request_id="ag-cp-b",
            content="Second agent repeating same report",
            source_agent="agent-B",
            actor_role=ActorRole.RESEARCH,
            origin="report:SHARED-42",
        ).result_id
        router.create_air_edge(
            request_id="ag-cp-edge",
            src_dimension="water",
            src_id=w_copy_b,
            dst_dimension="water",
            dst_id=w_copied,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="copied support",
            actor_id="agent-B",
            actor_role=ActorRole.RESEARCH,
            confidence=0.95,
            origin="report:SHARED-42",
        )

        # Case C: Unknown / unverifiable origin markers -> 0 proposals
        w_unk = router.ingest_water(
            request_id="ag-unk-main",
            content="Claim with unknown origin",
            source_agent="agent-X",
            actor_role=ActorRole.DEVELOPER,
            origin="unknown",
        ).result_id
        w_unk2 = router.ingest_water(
            request_id="ag-unk-2",
            content="Support with unverified origin",
            source_agent="agent-Y",
            actor_role=ActorRole.RESEARCH,
            origin="unverified",
        ).result_id
        router.create_air_edge(
            request_id="ag-unk-edge",
            src_dimension="water",
            src_id=w_unk2,
            dst_dimension="water",
            dst_id=w_unk,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="unverifiable origin support",
            actor_id="agent-Y",
            actor_role=ActorRole.RESEARCH,
            confidence=0.95,
            origin="none",
        )

        # Case D: >= 2 genuinely distinct traceable actor_ids AND distinct traceable source_refs -> VALID proposal!
        w_valid = router.ingest_water(
            request_id="ag-ok-main",
            content="Independently verified WAL insight",
            source_agent="dev-alpha",
            actor_role=ActorRole.DEVELOPER,
            origin="benchmark:run-101",
        ).result_id
        w_valid_sup = router.ingest_water(
            request_id="ag-ok-sup",
            content="Independent reproduction of WAL insight",
            source_agent="res-beta",
            actor_role=ActorRole.RESEARCH,
            origin="lab:repro-202",
        ).result_id
        router.create_air_edge(
            request_id="ag-ok-edge",
            src_dimension="water",
            src_id=w_valid_sup,
            dst_dimension="water",
            dst_id=w_valid,
            edge_type=AirEdgeType.SUPPORTS,
            rationale="independent reproduction confirms observation",
            actor_id="res-beta",
            actor_role=ActorRole.RESEARCH,
            confidence=0.92,
            origin="lab:repro-202",
        )

        report = VoidPassEngine().run(
            router,
            VoidPassConfig(
                dry_run=True,
                reference_time=_iso_offset_days(1),
                noise_min_age_days=365,  # isolate consolidation
            ),
        )
        promo_targets = {
            p.target_id
            for p in report.planned_proposals
            if p.proposal_type is ProposalType.PROMOTE_TO_EARTH
        }
        assert w_same_actor not in promo_targets
        assert w_copied not in promo_targets
        assert w_unk not in promo_targets
        assert w_valid in promo_targets


# ---------------------------------------------------------------------------
# 6. Canonical Order-Independent dedup_hash & Repeated-Pass Deduplication
# ---------------------------------------------------------------------------
def test_canonical_order_independent_dedup_hash(tmp_path: Path) -> None:
    h1 = compute_void_dedup_hash(
        proposal_type=ProposalType.PROMOTE_TO_EARTH,
        target_dimension="water",
        target_id="wat_1",
        evidence_ids=["wat_1", "air_2", "wat_3"],
        edge_ids=["air_2", "air_1"],
        evidence_state={"b": 2, "a": 1},
    )
    h2 = compute_void_dedup_hash(
        proposal_type="promote_to_earth",
        target_dimension="WATER",
        target_id="wat_1",
        evidence_ids=["wat_3", "wat_1", "air_2", "wat_1"],
        edge_ids=["air_1", "air_2"],
        evidence_state={"a": 1, "b": 2},
    )
    assert h1 == h2

    # Repeated dry_run=False passes with identical DB produce 0 duplicate pending proposals
    db_path = tmp_path / "dedup_repeat.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        w1 = router.ingest_water(
            request_id="dr-w1",
            content="Stale item",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            origin="log:1",
        ).result_id
    _set_water_timestamp(db_path, w1, _iso_offset_days(-365))

    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        cfg = VoidPassConfig(dry_run=False, reference_time=_iso_offset_days(1))
        r1 = VoidPassEngine().run(router, cfg)
        r2 = VoidPassEngine().run(router, cfg)
        assert r1.proposals_submitted == 1
        # Replay via deterministic request_id returns same proposal_id without creating a duplicate row
        assert len(router.list_proposals(status=ProposalStatus.PENDING)) == 1
        assert r2.proposals_planned == 1


# ---------------------------------------------------------------------------
# 7, 8 & 9. Noise Regulation, Memory Reconciliation, Governance-Only & Suppression Exclusion
# ---------------------------------------------------------------------------
def test_noise_regulation_reconciliation_governance_only_and_suppression_exclusion(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "full_void_pass.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        # 1. Stale unsupported Water -> Noise Regulation proposal
        w_stale = router.ingest_water(
            request_id="fv-w-stale",
            content="Ancient unreferenced log",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            origin="log:old",
        ).result_id
        # 2. Recent unsupported Water -> untouched
        w_recent = router.ingest_water(
            request_id="fv-w-recent",
            content="Fresh observation from today",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            origin="log:fresh",
        ).result_id
        # 3. Stale Water that IS already suppressed -> excluded from Void-Pass
        w_sup = router.ingest_water(
            request_id="fv-w-sup",
            content="Already suppressed stale log",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            origin="log:sup",
        ).result_id
        router.suppress_memory(
            request_id="fv-sup-do",
            target_dimension="water",
            target_id=w_sup,
            reason="already hidden",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        # 4. Active Earth anchor + newer conflicting Water + active corrects Air edge -> Reconciliation!
        e_anchor = router.promote_to_earth(
            request_id="fv-e1",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            content="Old API timeout is 5 seconds",
            category="runtime",
            reason="v1",
            topic_key="api.timeout",
            origin="doc:v1",
        ).result_id
        w_fix = router.ingest_water(
            request_id="fv-w-fix",
            content="Updated API timeout is 15 seconds after v2 migration",
            source_agent="res-1",
            actor_role=ActorRole.RESEARCH,
            origin="incident:INC-99",
        ).result_id
        e_corr = router.create_air_edge(
            request_id="fv-edge-corr",
            src_dimension="water",
            src_id=w_fix,
            dst_dimension="earth",
            dst_id=e_anchor,
            edge_type=AirEdgeType.CORRECTS,
            rationale="timeout increased to 15s",
            actor_id="res-1",
            actor_role=ActorRole.RESEARCH,
            confidence=0.90,
            origin="incident:INC-99",
        ).edge_id

    _set_water_timestamp(db_path, w_stale, _iso_offset_days(-365))
    _set_water_timestamp(db_path, w_sup, _iso_offset_days(-365))
    _set_water_timestamp(db_path, w_recent, _iso_offset_days(-5))

    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        earth_before = router.get_earth(e_anchor)
        sup_before = len(router.list_suppressions(active_only=True))

        # Execute Void-Pass with dry_run=False -> submits proposals ONLY, mutates ZERO memories directly!
        report = VoidPassEngine().run(
            router,
            VoidPassConfig(
                dry_run=False,
                reference_time=_iso_offset_days(1),
                noise_min_age_days=30,
            ),
        )
        assert report.noise_proposals_planned == 1
        assert report.reconciliation_proposals_planned == 1
        assert report.proposals_submitted == 2

        # Noise proposal rationale explicitly states age, confidence, and 0 active supports edges
        noise_p = next(p for p in report.planned_proposals if p.subsystem == "noise_regulation")
        assert noise_p.target_id == w_stale
        assert "age=" in noise_p.rationale and "confidence=" in noise_p.rationale and "active_supports_edges=0" in noise_p.rationale
        # Recent & already-suppressed Water NOT proposed
        assert all(p.target_id not in (w_recent, w_sup) for p in report.planned_proposals)

        # Reconciliation proposal cites Earth, Water, and Air edge
        recon_p = next(p for p in report.planned_proposals if p.subsystem == "reconciliation")
        assert recon_p.proposal_type is ProposalType.SUPERSEDE_EARTH
        assert recon_p.target_id == e_anchor
        assert e_corr in recon_p.edge_ids
        assert w_fix in recon_p.evidence_ids

        # Governance-only boundary: Earth anchor and suppressions are 100% UNCHANGED before QC approval
        assert router.get_earth(e_anchor) == earth_before
        assert len(router.list_suppressions(active_only=True)) == sup_before

        # End-to-end: qc_agent approves the reconciliation proposal -> Earth cleanly superseded!
        pending_recon = next(
            p
            for p in router.list_proposals(status=ProposalStatus.PENDING)
            if p.proposal_type is ProposalType.SUPERSEDE_EARTH
        )
        approved = router.approve_proposal(
            request_id="fv-qc-approve-recon",
            proposal_id=pending_recon.proposal_id,
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            reason="confirmed 15s timeout",
        )
        assert approved.status is ProposalStatus.APPROVED
        active_earth = router.get_active_earth_by_topic("api.timeout")
        assert active_earth is not None
        assert active_earth.version == 2
        assert "15 seconds" in active_earth.content


def test_void_pass_config_validation_fail_closed() -> None:
    with pytest.raises(ValidationError):
        VoidPassConfig(max_candidates_per_pass=0)
    with pytest.raises(ValidationError):
        VoidPassConfig(max_proposals_per_pass=0)
    with pytest.raises(ValidationError):
        VoidPassConfig(batch_size=0)
    with pytest.raises(ValidationError):
        VoidPassConfig(noise_max_confidence=1.5)
    with pytest.raises(ValidationError):
        VoidPassConfig(reference_time="not-a-timestamp")


def test_void_pass_explain_query_plan_uses_partial_cursor_indexes_without_temp_btree(
    tmp_path: Path,
) -> None:
    """Verify SQLite uses idx_water_active_timestamp & idx_earth_active_created_at with 0 SCAN and 0 TEMP B-TREE."""
    db_path = tmp_path / "eqp_cursor.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        with router._read_connection() as ro:
            water_plan = [
                str(r[3])
                for r in ro.execute(
                    """
                    EXPLAIN QUERY PLAN
                    SELECT w.event_id, w.timestamp
                    FROM water AS w
                    JOIN provenance AS p ON p.provenance_id = w.provenance_id
                    WHERE w.is_deleted = 0
                      AND w.timestamp <= ?
                      AND (w.timestamp, w.event_id) > (?, ?)
                      AND NOT EXISTS (
                          SELECT 1 FROM memory_suppressions AS ms
                          WHERE ms.water_id = w.event_id AND ms.is_active = 1
                      )
                    ORDER BY w.timestamp ASC, w.event_id ASC
                    LIMIT 501
                    """,
                    ("2027-06-01T00:00:00.000Z", "2027-01-01T00:00:00.000Z", "wat_0"),
                ).fetchall()
            ]
            earth_plan = [
                str(r[3])
                for r in ro.execute(
                    """
                    EXPLAIN QUERY PLAN
                    SELECT e.memory_id, e.created_at
                    FROM earth AS e
                    JOIN provenance AS p ON p.provenance_id = e.provenance_id
                    WHERE e.is_deleted = 0
                      AND e.superseded_by IS NULL
                      AND e.created_at <= ?
                      AND (e.created_at, e.memory_id) > (?, ?)
                      AND NOT EXISTS (
                          SELECT 1 FROM memory_suppressions AS ms
                          WHERE ms.earth_id = e.memory_id AND ms.is_active = 1
                      )
                    ORDER BY e.created_at ASC, e.memory_id ASC
                    LIMIT 501
                    """,
                    ("2027-06-01T00:00:00.000Z", "2027-01-01T00:00:00.000Z", "mem_0"),
                ).fetchall()
            ]

    assert any("SEARCH w USING INDEX idx_water_active_timestamp" in ln for ln in water_plan)
    assert not any(ln.startswith("SCAN w") for ln in water_plan)
    assert not any("USE TEMP B-TREE FOR ORDER BY" in ln for ln in water_plan)

    assert any("SEARCH e USING INDEX idx_earth_active_created_at" in ln for ln in earth_plan)
    assert not any(ln.startswith("SCAN e") for ln in earth_plan)
    assert not any("USE TEMP B-TREE FOR ORDER BY" in ln for ln in earth_plan)


def test_equal_timestamp_keyset_cursor_zero_skips_and_zero_duplicates(tmp_path: Path) -> None:
    """Multiple records sharing the exact same timestamp across capped batches: 0 skipped, 0 duplicated."""
    db_path = tmp_path / "eq_ts_cursor.db"
    shared_ts = "2027-01-01T00:00:00.000Z"
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        w_ids = [
            router.ingest_water(
                request_id=f"eqts-w-{i}",
                content=f"Equal timestamp observation {i}",
                source_agent="dev-1",
                actor_role=ActorRole.DEVELOPER,
                origin=f"log:eq-{i}",
            ).result_id
            for i in range(7)
        ]

    for wid in w_ids:
        _set_water_timestamp(db_path, wid, shared_ts)

    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        engine = VoidPassEngine()
        seen_targets: list[str] = []
        since_ts: str | None = shared_ts
        since_dim: str | None = None
        since_id: str | None = None

        for _ in range(10):
            rep = engine.run(
                router,
                VoidPassConfig(
                    dry_run=True,
                    reference_time="2027-06-01T00:00:00.000Z",
                    since_timestamp=since_ts,
                    since_dimension=since_dim,
                    since_record_id=since_id,
                    max_candidates_per_pass=2,
                    batch_size=2,
                    noise_min_age_days=30,
                ),
            )
            seen_targets.extend(p.target_id for p in rep.planned_proposals)
            if not rep.capped:
                break
            since_ts = rep.high_watermark_timestamp
            since_dim = rep.high_watermark_dimension
            since_id = rep.high_watermark_record_id

        # Every single one of the 7 equal-timestamp records seen exactly once!
        assert len(seen_targets) == 7
        assert set(seen_targets) == set(w_ids)
