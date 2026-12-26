"""Deterministic, incremental Void-Pass consolidation engine (v1.3.0).

Strictly 100% Python 3.11+ standard library, LLM-free, and governance-only:
- Reads exclusively via pooled mode=ro / PRAGMA query_only = ON connections.
- Never mutates Earth, Water, Air, or memory_suppressions directly.
- When dry_run=True (default): 100% read-only (zero DB writes of any kind).
- When dry_run=False: submits structured proposals ONLY via MemoryRouter.submit_proposal(...).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import sqlite3
from typing import TYPE_CHECKING, Any

from memory5d.exceptions import ValidationError
from memory5d.models import ActorRole, ProposalType
from memory5d.storage.database import utc_now_iso

if TYPE_CHECKING:
    from memory5d.router import MemoryRouter

_UNVERIFIABLE_ORIGINS: frozenset[str] = frozenset(
    {
        "",
        "unknown",
        "unverified",
        "none",
        "null",
        "n/a",
        "na",
        "unspecified",
    }
)


def _parse_iso_utc(value: str, field_name: str) -> datetime:
    """Parse an ISO-8601 UTC timestamp string fail-closed."""
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty ISO-8601 UTC string")
    raw = value.strip()
    normalized = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValidationError(
            f"Invalid ISO-8601 timestamp for {field_name}: {value!r}"
        ) from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_void_dedup_hash(
    *,
    proposal_type: ProposalType | str,
    target_dimension: str,
    target_id: str,
    evidence_ids: Sequence[str],
    edge_ids: Sequence[str],
    evidence_state: dict[str, Any],
) -> str:
    """Compute a canonical, order-independent SHA-256 dedup_hash for a Void-Pass decision."""
    ptype = (
        proposal_type.value
        if isinstance(proposal_type, ProposalType)
        else str(proposal_type).strip().lower()
    )
    canonical = json.dumps(
        {
            "edge_ids": sorted({str(e) for e in edge_ids}),
            "evidence_ids": sorted({str(e) for e in evidence_ids}),
            "evidence_state": evidence_state,
            "proposal_type": ptype,
            "target_dimension": target_dimension.strip().lower(),
            "target_id": target_id.strip(),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def count_independent_sources(pairs: Sequence[tuple[str, str]]) -> int:
    """Count genuinely independent corroborating sources (distinct actor_id AND distinct origin).

    Rejects empty, unknown, or unverifiable origin markers (count = 0).
    Uses exact maximum bipartite matching between distinct traceable actor_ids
    and distinct traceable origins (source_refs) so neither single-actor repetition
    nor two agents copying the same source_ref can inflate the count.
    """
    adj: dict[str, set[str]] = {}
    for raw_actor, raw_origin in pairs:
        if not isinstance(raw_actor, str) or not isinstance(raw_origin, str):
            continue
        actor = raw_actor.strip().lower()
        origin = raw_origin.strip().lower()
        if not actor or origin in _UNVERIFIABLE_ORIGINS:
            continue
        adj.setdefault(actor, set()).add(origin)

    if not adj:
        return 0

    match_origin_to_actor: dict[str, str] = {}

    def _dfs(actor: str, seen_origins: set[str]) -> bool:
        for origin in sorted(adj[actor]):
            if origin in seen_origins:
                continue
            seen_origins.add(origin)
            if origin not in match_origin_to_actor or _dfs(
                match_origin_to_actor[origin], seen_origins
            ):
                match_origin_to_actor[origin] = actor
                return True
        return False

    matched = 0
    for actor in sorted(adj.keys()):
        if _dfs(actor, set()):
            matched += 1
    return matched


@dataclass(frozen=True, slots=True)
class VoidPassConfig:
    """Immutable, fail-closed configuration for a deterministic Void-Pass run."""

    max_candidates_per_pass: int = 500
    max_proposals_per_pass: int = 100
    max_air_edges_per_candidate: int = 30
    batch_size: int = 50
    dry_run: bool = True
    reference_time: str | None = None
    since_timestamp: str | None = None
    since_dimension: str | None = None
    since_record_id: str | None = None
    noise_min_age_days: int = 30
    noise_max_confidence: float = 0.45
    consolidation_min_independent_sources: int = 2
    consolidation_min_support_edges: int = 1
    consolidation_min_confidence: float = 0.70
    proposer_id: str = "void-pass-engine"
    proposer_role: ActorRole = ActorRole.AGENT

    def __post_init__(self) -> None:
        for name in (
            "max_candidates_per_pass",
            "max_proposals_per_pass",
            "max_air_edges_per_candidate",
            "batch_size",
            "consolidation_min_independent_sources",
            "consolidation_min_support_edges",
        ):
            val = getattr(self, name)
            if isinstance(val, bool) or not isinstance(val, int) or val < 1:
                raise ValidationError(f"{name} must be an integer >= 1")

        if (
            isinstance(self.noise_min_age_days, bool)
            or not isinstance(self.noise_min_age_days, int)
            or self.noise_min_age_days < 0
        ):
            raise ValidationError("noise_min_age_days must be an integer >= 0")

        for name in ("noise_max_confidence", "consolidation_min_confidence"):
            val = getattr(self, name)
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or math.isnan(float(val))
                or math.isinf(float(val))
                or not (0.0 <= float(val) <= 1.0)
            ):
                raise ValidationError(f"{name} must be a finite float in [0.0, 1.0]")

        if not isinstance(self.dry_run, bool):
            raise ValidationError("dry_run must be a boolean")
        if self.reference_time is not None:
            _parse_iso_utc(self.reference_time, "reference_time")
        if self.since_timestamp is not None:
            _parse_iso_utc(self.since_timestamp, "since_timestamp")
        if self.since_dimension is not None and self.since_dimension not in ("earth", "water"):
            raise ValidationError("since_dimension must be 'earth', 'water', or None")
        if self.since_record_id is not None:
            if not isinstance(self.since_record_id, str) or not self.since_record_id.strip():
                raise ValidationError("since_record_id must be a non-empty string or None")
            if self.since_timestamp is None:
                raise ValidationError("since_record_id requires since_timestamp to be set")
        if not isinstance(self.proposer_id, str) or not self.proposer_id.strip():
            raise ValidationError("proposer_id must be a non-empty string")
        if not isinstance(self.proposer_role, ActorRole):
            raise ValidationError("proposer_role must be an ActorRole")


@dataclass(frozen=True, slots=True)
class PlannedGovernanceProposal:
    """Deterministic governance proposal planned by Void-Pass before submission."""

    subsystem: str  # 'noise_regulation' | 'consolidation' | 'reconciliation'
    proposal_type: ProposalType
    target_dimension: str
    target_id: str
    topic_key: str | None
    evidence_ids: tuple[str, ...]
    edge_ids: tuple[str, ...]
    proposed_payload: dict[str, Any]
    confidence: float
    priority: int
    rationale: str
    evidence_summary: dict[str, Any]
    dedup_hash: str


@dataclass(frozen=True, slots=True)
class VoidPassReport:
    """Immutable audit report returned after a Void-Pass run completes."""

    dry_run: bool
    reference_time: str
    since_timestamp: str | None
    snapshot_upper_bound: str
    high_watermark_timestamp: str | None
    completed: bool
    capped: bool
    candidates_scanned: int
    batches_processed: int
    noise_proposals_planned: int
    consolidation_proposals_planned: int
    reconciliation_proposals_planned: int
    proposals_planned: int
    proposals_submitted: int
    proposals_deduplicated: int
    planned_proposals: tuple[PlannedGovernanceProposal, ...]
    submitted_proposal_ids: tuple[str, ...]
    high_watermark_dimension: str | None = None
    high_watermark_record_id: str | None = None


class VoidPassEngine:
    """Deterministic, incremental Fifth Dimension consolidation & reconciliation engine.

    Runs strictly read-only analysis on pooled mode=ro / PRAGMA query_only = ON
    connections within a fixed [since_timestamp, snapshot_upper_bound] window.
    When dry_run=False, submits planned proposals strictly through
    MemoryRouter.submit_proposal(...), never mutating memories directly.
    """

    def _fetch_bounded_candidates(
        self,
        conn: sqlite3.Connection,
        *,
        since_ts: str | None,
        since_dimension: str | None,
        since_record_id: str | None,
        upper_bound: str,
        limit: int,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Select active, non-suppressed Water and Earth candidates via partial cursor indexes."""
        fetch_limit = limit + 1

        # 1. Active, non-suppressed, non-deleted Water candidates (uses idx_water_active_timestamp)
        w_clauses = [
            "w.is_deleted = 0",
            "w.timestamp <= ?",
            "NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.water_id = w.event_id AND ms.is_active = 1)",
        ]
        w_params: list[Any] = [upper_bound]
        if since_ts is not None:
            if since_record_id is not None and (since_dimension is None or since_dimension == "water"):
                w_clauses.append("(w.timestamp, w.event_id) > (?, ?)")
                w_params.extend([since_ts, since_record_id])
            else:
                w_clauses.append("w.timestamp >= ?")
                w_params.append(since_ts)
        w_params.append(fetch_limit)

        water_rows = conn.execute(
            f"""
            SELECT
                w.event_id AS record_id,
                w.content,
                w.verification_status,
                w.operational_tags,
                w.source_agent,
                w.task_category,
                w.timestamp AS ts,
                w.provenance_id,
                p.agent_id AS prov_agent_id,
                p.origin AS prov_origin
            FROM water AS w
            JOIN provenance AS p ON p.provenance_id = w.provenance_id
            WHERE {' AND '.join(w_clauses)}
            ORDER BY w.timestamp ASC, w.event_id ASC
            LIMIT ?
            """,
            w_params,
        ).fetchall()

        # 2. Active, non-suppressed, non-deleted, non-superseded Earth candidates (uses idx_earth_active_created_at)
        e_clauses = [
            "e.is_deleted = 0",
            "e.superseded_by IS NULL",
            "e.created_at <= ?",
            "NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.earth_id = e.memory_id AND ms.is_active = 1)",
        ]
        e_params: list[Any] = [upper_bound]
        if since_ts is not None:
            if since_record_id is not None and since_dimension == "water":
                e_clauses.append("e.created_at > ?")
                e_params.append(since_ts)
            elif since_record_id is not None and (since_dimension is None or since_dimension == "earth"):
                e_clauses.append("(e.created_at, e.memory_id) > (?, ?)")
                e_params.extend([since_ts, since_record_id])
            else:
                e_clauses.append("e.created_at >= ?")
                e_params.append(since_ts)
        e_params.append(fetch_limit)

        earth_rows = conn.execute(
            f"""
            SELECT
                e.memory_id AS record_id,
                e.topic_key,
                e.content,
                e.category,
                e.confidence,
                e.version,
                e.created_at AS ts,
                e.provenance_id,
                p.agent_id AS prov_agent_id,
                p.origin AS prov_origin
            FROM earth AS e
            JOIN provenance AS p ON p.provenance_id = e.provenance_id
            WHERE {' AND '.join(e_clauses)}
            ORDER BY e.created_at ASC, e.memory_id ASC
            LIMIT ?
            """,
            e_params,
        ).fetchall()

        combined: list[dict[str, Any]] = []
        for r in water_rows:
            combined.append({"dimension": "water", **dict(r)})
        for r in earth_rows:
            combined.append({"dimension": "earth", **dict(r)})

        combined.sort(key=lambda item: (item["ts"], item["dimension"], item["record_id"]))
        capped = len(combined) > limit
        return combined[:limit], capped

    def _fetch_candidate_air_edges(
        self,
        conn: sqlite3.Connection,
        *,
        dimension: str,
        record_id: str,
        upper_bound: str,
        max_edges: int,
    ) -> list[sqlite3.Row]:
        """Fetch bounded active, non-suppressed, non-rejected Air edges for one candidate."""
        endpoint_clause = (
            "(ae.src_earth_id = ? OR ae.dst_earth_id = ?)"
            if dimension == "earth"
            else "(ae.src_water_id = ? OR ae.dst_water_id = ?)"
        )
        return conn.execute(
            f"""
            SELECT
                ae.*,
                ep.agent_id AS edge_prov_agent_id,
                ep.origin AS edge_prov_origin,
                se.content AS src_earth_content,
                se.created_at AS src_earth_ts,
                sep.agent_id AS src_earth_prov_agent_id,
                sep.origin AS src_earth_prov_origin,
                sw.content AS src_water_content,
                sw.timestamp AS src_water_ts,
                swp.agent_id AS src_water_prov_agent_id,
                swp.origin AS src_water_prov_origin,
                de.content AS dst_earth_content,
                de.created_at AS dst_earth_ts,
                dep.agent_id AS dst_earth_prov_agent_id,
                dep.origin AS dst_earth_prov_origin,
                dw.content AS dst_water_content,
                dw.timestamp AS dst_water_ts,
                dwp.agent_id AS dst_water_prov_agent_id,
                dwp.origin AS dst_water_prov_origin
            FROM air_edges AS ae
            JOIN provenance AS ep ON ep.provenance_id = ae.provenance_id
            LEFT JOIN earth AS se ON se.memory_id = ae.src_earth_id
            LEFT JOIN provenance AS sep ON sep.provenance_id = se.provenance_id
            LEFT JOIN water AS sw ON sw.event_id = ae.src_water_id
            LEFT JOIN provenance AS swp ON swp.provenance_id = sw.provenance_id
            LEFT JOIN earth AS de ON de.memory_id = ae.dst_earth_id
            LEFT JOIN provenance AS dep ON dep.provenance_id = de.provenance_id
            LEFT JOIN water AS dw ON dw.event_id = ae.dst_water_id
            LEFT JOIN provenance AS dwp ON dwp.provenance_id = dw.provenance_id
            WHERE {endpoint_clause}
              AND ae.is_deleted = 0
              AND ae.created_at <= ?
              AND ae.verification_status IN ('verified', 'unverified')
              AND NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.air_edge_id = ae.edge_id AND ms.is_active = 1
              )
              AND (ae.src_earth_id IS NULL OR (
                  se.superseded_by IS NULL AND se.is_deleted = 0
                  AND NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.earth_id = ae.src_earth_id AND ms.is_active = 1)
              ))
              AND (ae.src_water_id IS NULL OR (
                  sw.is_deleted = 0
                  AND NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.water_id = ae.src_water_id AND ms.is_active = 1)
              ))
              AND (ae.dst_earth_id IS NULL OR (
                  de.superseded_by IS NULL AND de.is_deleted = 0
                  AND NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.earth_id = ae.dst_earth_id AND ms.is_active = 1)
              ))
              AND (ae.dst_water_id IS NULL OR (
                  dw.is_deleted = 0
                  AND NOT EXISTS (SELECT 1 FROM memory_suppressions AS ms WHERE ms.water_id = ae.dst_water_id AND ms.is_active = 1)
              ))
            ORDER BY ae.confidence DESC, ae.created_at DESC, ae.edge_id ASC
            LIMIT ?
            """,
            (record_id, record_id, upper_bound, max_edges),
        ).fetchall()

    def _evaluate_water_candidate(
        self,
        cand: dict[str, Any],
        edges: list[sqlite3.Row],
        *,
        ref_dt: datetime,
        config: VoidPassConfig,
    ) -> list[PlannedGovernanceProposal]:
        planned: list[PlannedGovernanceProposal] = []
        event_id = str(cand["record_id"])
        tags = tuple(json.loads(cand["operational_tags"]))
        cand_dt = _parse_iso_utc(cand["ts"], "water.timestamp")
        age_days = max(0.0, (ref_dt - cand_dt).total_seconds() / 86400.0)

        supports_edges = [e for e in edges if e["edge_type"] == "supports"]

        # 1. Noise Regulation: stale, low-confidence, unsupported Water -> suppress_memory
        if not supports_edges:
            if "critical" in tags or "constraint" in tags:
                eff_conf = 0.55
            elif "failed" in tags or "untested" in tags:
                eff_conf = 0.20
            else:
                eff_conf = 0.30

            if (
                age_days >= config.noise_min_age_days
                and eff_conf <= config.noise_max_confidence
            ):
                rationale = (
                    f"Stale unsupported Water observation: age={age_days:.1f} days "
                    f"(>= {config.noise_min_age_days}d), confidence={eff_conf:.2f} "
                    f"(<= {config.noise_max_confidence:.2f}), active_supports_edges=0"
                )
                evidence_ids = (event_id,)
                edge_ids: tuple[str, ...] = ()
                evidence_state = {
                    "active_supports_edges": 0,
                    "age_bucket_days": int(age_days),
                    "effective_confidence": round(eff_conf, 4),
                }
                dedup_hash = compute_void_dedup_hash(
                    proposal_type=ProposalType.SUPPRESS_MEMORY,
                    target_dimension="water",
                    target_id=event_id,
                    evidence_ids=evidence_ids,
                    edge_ids=edge_ids,
                    evidence_state=evidence_state,
                )
                planned.append(
                    PlannedGovernanceProposal(
                        subsystem="noise_regulation",
                        proposal_type=ProposalType.SUPPRESS_MEMORY,
                        target_dimension="water",
                        target_id=event_id,
                        topic_key=None,
                        evidence_ids=evidence_ids,
                        edge_ids=edge_ids,
                        proposed_payload={
                            "age_days": round(age_days, 2),
                            "confidence": round(eff_conf, 4),
                            "reason": rationale,
                            "supports_edges": 0,
                        },
                        confidence=round(eff_conf, 4),
                        priority=35,
                        rationale=rationale,
                        evidence_summary=evidence_state,
                        dedup_hash=dedup_hash,
                    )
                )

        # 2. Knowledge Consolidation: independent corroboration -> promote_to_earth
        if (
            cand["verification_status"] == "unverified"
            and len(supports_edges) >= config.consolidation_min_support_edges
        ):
            source_pairs: list[tuple[str, str]] = [
                (str(cand["prov_agent_id"]), str(cand["prov_origin"]))
            ]
            ev_ids: set[str] = {event_id}
            sup_edge_ids: set[str] = set()
            confs: list[float] = []

            for e in supports_edges:
                sup_edge_ids.add(str(e["edge_id"]))
                ev_ids.add(str(e["edge_id"]))
                confs.append(float(e["confidence"]))
                source_pairs.append(
                    (str(e["edge_prov_agent_id"]), str(e["edge_prov_origin"]))
                )
                # Also collect provenance of the corroborating neighbor record
                if e["src_water_id"] == event_id:
                    if e["dst_earth_id"] is not None:
                        ev_ids.add(str(e["dst_earth_id"]))
                        source_pairs.append(
                            (str(e["dst_earth_prov_agent_id"]), str(e["dst_earth_prov_origin"]))
                        )
                    elif e["dst_water_id"] is not None:
                        ev_ids.add(str(e["dst_water_id"]))
                        source_pairs.append(
                            (str(e["dst_water_prov_agent_id"]), str(e["dst_water_prov_origin"]))
                        )
                else:
                    if e["src_earth_id"] is not None:
                        ev_ids.add(str(e["src_earth_id"]))
                        source_pairs.append(
                            (str(e["src_earth_prov_agent_id"]), str(e["src_earth_prov_origin"]))
                        )
                    elif e["src_water_id"] is not None:
                        ev_ids.add(str(e["src_water_id"]))
                        source_pairs.append(
                            (str(e["src_water_prov_agent_id"]), str(e["src_water_prov_origin"]))
                        )

            indep_sources = count_independent_sources(source_pairs)
            avg_conf = sum(confs) / len(confs) if confs else 0.0
            if (
                indep_sources >= config.consolidation_min_independent_sources
                and avg_conf >= config.consolidation_min_confidence
            ):
                sorted_ev = tuple(sorted(ev_ids))
                sorted_edges = tuple(sorted(sup_edge_ids))
                rationale = (
                    f"Corroborated Water observation eligible for Earth review: "
                    f"independent_sources={indep_sources} "
                    f"(>= {config.consolidation_min_independent_sources}), "
                    f"supports_edges={len(sorted_edges)}, "
                    f"mean_confidence={avg_conf:.2f}"
                )
                evidence_state = {
                    "independent_sources": indep_sources,
                    "mean_confidence": round(avg_conf, 4),
                    "supports_edge_count": len(sorted_edges),
                }
                dedup_hash = compute_void_dedup_hash(
                    proposal_type=ProposalType.PROMOTE_TO_EARTH,
                    target_dimension="water",
                    target_id=event_id,
                    evidence_ids=sorted_ev,
                    edge_ids=sorted_edges,
                    evidence_state=evidence_state,
                )
                planned.append(
                    PlannedGovernanceProposal(
                        subsystem="consolidation",
                        proposal_type=ProposalType.PROMOTE_TO_EARTH,
                        target_dimension="water",
                        target_id=event_id,
                        topic_key=None,
                        evidence_ids=sorted_ev,
                        edge_ids=sorted_edges,
                        proposed_payload={
                            "category": cand["task_category"] or "general",
                            "content": cand["content"],
                            "independent_sources": indep_sources,
                            "rationale": rationale,
                            "supports_edge_ids": list(sorted_edges),
                        },
                        confidence=round(avg_conf, 4),
                        priority=min(95, 60 + indep_sources * 10),
                        rationale=rationale,
                        evidence_summary=evidence_state,
                        dedup_hash=dedup_hash,
                    )
                )

        return planned

    def _evaluate_earth_candidate(
        self,
        cand: dict[str, Any],
        edges: list[sqlite3.Row],
        *,
        config: VoidPassConfig,
    ) -> list[PlannedGovernanceProposal]:
        """3. Conflict Detection & Memory Reconciliation on active Earth anchors."""
        planned: list[PlannedGovernanceProposal] = []
        memory_id = str(cand["record_id"])
        conflict_edges = [
            e for e in edges if e["edge_type"] in ("contradicts", "corrects")
        ]
        if not conflict_edges:
            return planned

        for e in conflict_edges:
            edge_id = str(e["edge_id"])
            etype = str(e["edge_type"])
            conf = float(e["confidence"])
            if e["src_earth_id"] == memory_id:
                if e["dst_earth_id"] is not None:
                    other_dim, other_id = "earth", str(e["dst_earth_id"])
                    other_content = str(e["dst_earth_content"] or "")
                    other_ts = str(e["dst_earth_ts"] or "")
                else:
                    other_dim, other_id = "water", str(e["dst_water_id"])
                    other_content = str(e["dst_water_content"] or "")
                    other_ts = str(e["dst_water_ts"] or "")
            else:
                if e["src_earth_id"] is not None:
                    other_dim, other_id = "earth", str(e["src_earth_id"])
                    other_content = str(e["src_earth_content"] or "")
                    other_ts = str(e["src_earth_ts"] or "")
                else:
                    other_dim, other_id = "water", str(e["src_water_id"])
                    other_content = str(e["src_water_content"] or "")
                    other_ts = str(e["src_water_ts"] or "")

            is_newer = other_ts >= str(cand["ts"])
            if etype == "corrects" and (
                e["verification_status"] == "verified"
                or conf >= config.consolidation_min_confidence
            ):
                ptype = ProposalType.SUPERSEDE_EARTH
                priority = 92 if is_newer else 85
            else:
                ptype = ProposalType.FLAG_CONTRADICTION
                priority = 88 if is_newer else 80

            sorted_ev = tuple(sorted({memory_id, other_id, edge_id}))
            sorted_edges = (edge_id,)
            rationale = (
                f"Memory reconciliation required for Earth {memory_id}: "
                f"active {etype} Air edge {edge_id} (conf={conf:.2f}) links to "
                f"{other_dim}:{other_id} (newer={is_newer})"
            )
            evidence_state = {
                "conflicting_dimension": other_dim,
                "conflicting_record_id": other_id,
                "edge_type": etype,
                "is_newer": is_newer,
            }
            dedup_hash = compute_void_dedup_hash(
                proposal_type=ptype,
                target_dimension="earth",
                target_id=memory_id,
                evidence_ids=sorted_ev,
                edge_ids=sorted_edges,
                evidence_state=evidence_state,
            )
            payload: dict[str, Any] = {
                "air_edge_id": edge_id,
                "category": cand["category"],
                "confidence": round(conf, 4),
                "conflicting_dimension": other_dim,
                "conflicting_record_id": other_id,
                "edge_provenance_id": str(e["provenance_id"]),
                "edge_type": etype,
                "rationale": rationale,
            }
            if ptype is ProposalType.SUPERSEDE_EARTH:
                payload["content"] = other_content

            planned.append(
                PlannedGovernanceProposal(
                    subsystem="reconciliation",
                    proposal_type=ptype,
                    target_dimension="earth",
                    target_id=memory_id,
                    topic_key=cand["topic_key"],
                    evidence_ids=sorted_ev,
                    edge_ids=sorted_edges,
                    proposed_payload=payload,
                    confidence=round(conf, 4),
                    priority=priority,
                    rationale=rationale,
                    evidence_summary=evidence_state,
                    dedup_hash=dedup_hash,
                )
            )

        return planned

    def run(
        self,
        router: MemoryRouter,
        config: VoidPassConfig | None = None,
    ) -> VoidPassReport:
        """Execute one deterministic, bounded Void-Pass over the fixed snapshot window."""
        cfg = config or VoidPassConfig()
        snapshot_upper_bound = (
            cfg.reference_time if cfg.reference_time is not None else utc_now_iso()
        )
        ref_dt = _parse_iso_utc(snapshot_upper_bound, "snapshot_upper_bound")

        # Phase 1: Pure read-only analysis on mode=ro / PRAGMA query_only = ON connection
        deduped_map: dict[str, PlannedGovernanceProposal] = {}
        last_processed_ts: str | None = None
        last_processed_dim: str | None = None
        last_processed_id: str | None = None
        batches_processed = 0

        with router._read_connection() as conn:
            query_only = conn.execute("PRAGMA query_only;").fetchone()[0]
            if int(query_only) != 1:
                raise ValidationError(
                    "VoidPassEngine requires a read-only SQLite connection (PRAGMA query_only = ON)"
                )

            candidates, capped = self._fetch_bounded_candidates(
                conn,
                since_ts=cfg.since_timestamp,
                since_dimension=cfg.since_dimension,
                since_record_id=cfg.since_record_id,
                upper_bound=snapshot_upper_bound,
                limit=cfg.max_candidates_per_pass,
            )

            for offset in range(0, len(candidates), cfg.batch_size):
                batch = candidates[offset : offset + cfg.batch_size]
                batches_processed += 1
                for cand in batch:
                    edges = self._fetch_candidate_air_edges(
                        conn,
                        dimension=cand["dimension"],
                        record_id=cand["record_id"],
                        upper_bound=snapshot_upper_bound,
                        max_edges=cfg.max_air_edges_per_candidate,
                    )
                    if cand["dimension"] == "water":
                        found = self._evaluate_water_candidate(
                            cand, edges, ref_dt=ref_dt, config=cfg
                        )
                    else:
                        found = self._evaluate_earth_candidate(
                            cand, edges, config=cfg
                        )
                    for item in found:
                        existing = deduped_map.get(item.dedup_hash)
                        if existing is None or item.priority > existing.priority:
                            deduped_map[item.dedup_hash] = item
                    last_processed_ts = str(cand["ts"])
                    last_processed_dim = str(cand["dimension"])
                    last_processed_id = str(cand["record_id"])

        # Deterministic sort & cap at max_proposals_per_pass
        ordered_planned = sorted(
            deduped_map.values(),
            key=lambda p: (
                -p.priority,
                p.proposal_type.value,
                p.target_dimension,
                p.target_id,
                p.dedup_hash,
            ),
        )[: cfg.max_proposals_per_pass]

        noise_count = sum(1 for p in ordered_planned if p.subsystem == "noise_regulation")
        cons_count = sum(1 for p in ordered_planned if p.subsystem == "consolidation")
        recon_count = sum(1 for p in ordered_planned if p.subsystem == "reconciliation")

        # Phase 2: Governance-only submission when dry_run=False (ZERO direct memory writes)
        submitted_ids: list[str] = []
        deduplicated_count = 0

        if not cfg.dry_run:
            for item in ordered_planned:
                req_id = f"voidpass_{item.dedup_hash[:24]}"
                try:
                    rec = router.submit_proposal(
                        request_id=req_id,
                        proposal_type=item.proposal_type,
                        target_dimension=item.target_dimension,
                        target_id=item.target_id,
                        evidence_ids=item.evidence_ids,
                        proposed_payload=item.proposed_payload,
                        actor_id=cfg.proposer_id,
                        actor_role=cfg.proposer_role,
                        confidence=item.confidence,
                        priority=item.priority,
                        topic_key=item.topic_key,
                        source_type="void_pass_consolidation",
                        origin="consolidation_maintenance",
                    )
                    submitted_ids.append(rec.proposal_id)
                except ValidationError as exc:
                    if "identical dedup_hash" in str(exc):
                        deduplicated_count += 1
                    else:
                        raise

        # Compute safe high-watermark ONLY after full, error-free pass completion
        if capped:
            high_watermark = last_processed_ts
        else:
            high_watermark = (
                last_processed_ts
                if last_processed_ts is not None
                else snapshot_upper_bound
            )

        return VoidPassReport(
            dry_run=cfg.dry_run,
            reference_time=snapshot_upper_bound,
            since_timestamp=cfg.since_timestamp,
            snapshot_upper_bound=snapshot_upper_bound,
            high_watermark_timestamp=high_watermark,
            completed=True,
            capped=capped,
            candidates_scanned=len(candidates),
            batches_processed=batches_processed,
            noise_proposals_planned=noise_count,
            consolidation_proposals_planned=cons_count,
            reconciliation_proposals_planned=recon_count,
            proposals_planned=len(ordered_planned),
            proposals_submitted=len(submitted_ids),
            proposals_deduplicated=deduplicated_count,
            planned_proposals=tuple(ordered_planned),
            submitted_proposal_ids=tuple(submitted_ids),
            high_watermark_dimension=last_processed_dim,
            high_watermark_record_id=last_processed_id,
        )
