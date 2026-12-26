"""Typed domain models and enumerations for memory5d Core v1."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class VerificationStatus(str, Enum):
    """Epistemic verification status (kept strictly separate from operational tags)."""

    UNVERIFIED = "unverified"
    VERIFIED = "verified"
    DISPUTED = "disputed"
    REJECTED = "rejected"


class OperationalTag(str, Enum):
    """Strictly bounded set of operational tags allowed on Water records."""

    OPTIMAL = "optimal"
    FAILED = "failed"
    BLOCKER = "blocker"
    UNTESTED = "untested"
    WORKAROUND = "workaround"
    CRITICAL = "critical"
    CONSTRAINT = "constraint"


class ActorRole(str, Enum):
    """Recognized actor roles for fail-closed access control."""

    QC_AGENT = "qc_agent"
    HUMAN = "human"
    MANAGER = "manager"
    DEVELOPER = "developer"
    RESEARCH = "research"
    CREATIVE = "creative"
    AGENT = "agent"


class ApprovalDecision(str, Enum):
    """Governance approval decisions recorded in the append-only approvals ledger."""

    APPROVED = "approved"
    REJECTED = "rejected"


class AirEdgeType(str, Enum):
    """Strictly bounded set of directed associative relationship types in Air (v1.2.0)."""

    CAUSES = "causes"
    FIXES = "fixes"
    CORRECTS = "corrects"
    CONTRADICTS = "contradicts"
    SUPPORTS = "supports"
    RELATES_TO = "relates_to"


class MemoryLifecycleState(str, Enum):
    """Explicit three-state memory lifecycle in the Fifth Dimension (v1.3.0)."""

    RETAIN = "retain"
    SUPPRESS = "suppress"
    RETIRE = "retire"


class ProposalType(str, Enum):
    """Strictly bounded set of governance proposal types in the Fifth Dimension (v1.3.0)."""

    PROMOTE_TO_EARTH = "promote_to_earth"
    SUPERSEDE_EARTH = "supersede_earth"
    SUPPRESS_MEMORY = "suppress_memory"
    UNSUPPRESS_MEMORY = "unsuppress_memory"
    RETIRE_MEMORY = "retire_memory"
    VERIFY_AIR_EDGE = "verify_air_edge"
    FLAG_CONTRADICTION = "flag_contradiction"


class ProposalStatus(str, Enum):
    """Lifecycle status of a governance proposal in the Fifth Dimension (v1.3.0)."""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXPIRED = "expired"
    SUPERSEDED = "superseded"


class TelemetryMode(str, Enum):
    """Fire retrieval telemetry persistence mode (honest commit reporting)."""

    SYNC = "sync"
    BATCHED = "batched"
    DEFERRED = "deferred"


@dataclass(frozen=True, slots=True)
class WriteResult:
    """Acknowledgement returned ONLY after SQLite COMMIT (or idempotent replay)."""

    request_id: str
    operation_type: str
    result_table: str
    result_id: str
    committed_at: str
    idempotent_replay: bool = False
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ProvenanceRecord:
    """Immutable provenance ledger record."""

    provenance_id: str
    source_type: str
    origin: str
    agent_id: str
    verification_method: str | None
    verified_at: str | None
    created_at: str


@dataclass(frozen=True, slots=True)
class ApprovalRecord:
    """Immutable governance approval ledger record."""

    approval_id: str
    actor_id: str
    decision: ApprovalDecision
    target_table: str
    target_id: str
    reason: str
    timestamp: str


@dataclass(frozen=True, slots=True)
class EarthRecord:
    """Immutable verified truth or QC-approved procedural record in Earth."""

    memory_id: str
    logical_memory_id: str
    topic_key: str | None
    content: str
    content_hash: str
    category: str
    trust_level: str
    confidence: float
    verification_status: VerificationStatus
    version: int
    is_deleted: bool
    provenance_id: str
    approval_id: str
    created_at: str
    updated_at: str
    superseded_by: str | None


@dataclass(frozen=True, slots=True)
class WaterRecord:
    """Operational observation, log, workaround, or claim in Water."""

    event_id: str
    content: str
    content_hash: str
    verification_status: VerificationStatus
    operational_tags: tuple[str, ...]
    source_agent: str
    task_category: str | None
    qc_outcome: str | None
    retry_count: int
    session_id: str | None
    status: str
    provenance_id: str
    is_deleted: bool
    timestamp: str


@dataclass(frozen=True, slots=True)
class AirEdgeRecord:
    """Directed, typed associative edge connecting Earth and/or Water records in Air (v1.2.0)."""

    edge_id: str
    src_earth_id: str | None
    src_water_id: str | None
    dst_earth_id: str | None
    dst_water_id: str | None
    edge_type: AirEdgeType
    rationale: str
    confidence: float
    verification_status: VerificationStatus
    provenance_id: str
    approval_id: str | None
    is_deleted: bool
    created_at: str
    updated_at: str


@dataclass(frozen=True, slots=True)
class MemorySuppressionRecord:
    """Reversible governance suppression overlay targeting Earth, Water, or Air (v1.3.0)."""

    suppression_id: str
    earth_id: str | None
    water_id: str | None
    air_edge_id: str | None
    is_active: bool
    reason: str
    actor_id: str
    provenance_id: str
    approval_id: str | None
    created_at: str
    updated_at: str
    lifted_at: str | None
    lifted_by: str | None
    lifted_approval_id: str | None
    lifted_reason: str | None


@dataclass(frozen=True, slots=True)
class GovernanceProposalRecord:
    """Structured governance proposal queued for qc_agent/human review (v1.3.0)."""

    proposal_id: str
    proposal_type: ProposalType
    dedup_hash: str
    topic_key: str | None
    target_dimension: str
    target_id: str
    evidence_ids: tuple[str, ...]
    proposed_payload: dict[str, Any]
    confidence: float
    priority: int
    status: ProposalStatus
    proposer_id: str
    proposer_role: ActorRole
    provenance_id: str
    decision_approval_id: str | None
    decision_reason: str | None
    created_at: str
    updated_at: str
    decided_at: str | None


@dataclass(frozen=True, slots=True)
class AuditEvent:
    """Append-only governance and integrity audit event."""

    audit_id: str
    actor_id: str
    event_type: str
    target_id: str | None
    details: dict[str, Any]
    timestamp: str
