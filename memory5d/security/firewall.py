"""Memory Integrity Firewall enforcing write authority, tag separation, and conflict detection."""

from __future__ import annotations

from collections.abc import Sequence
import math
import sqlite3
from typing import Any

from memory5d.exceptions import (
    AuthorizationError,
    FirewallViolationError,
    ValidationError,
)
from memory5d.models import (
    ActorRole,
    AirEdgeType,
    OperationalTag,
    ProposalStatus,
    ProposalType,
    VerificationStatus,
)
from memory5d.security.access_control import (
    assert_earth_write_authority,
    assert_water_write_authority,
)

ALLOWED_OPERATIONAL_TAGS: frozenset[str] = frozenset(tag.value for tag in OperationalTag)
FORBIDDEN_OPERATIONAL_TAGS: frozenset[str] = frozenset({"verified"})
ALLOWED_AIR_DIMENSIONS: frozenset[str] = frozenset({"earth", "water"})
ALLOWED_VOID_DIMENSIONS: frozenset[str] = frozenset({"earth", "water", "air"})
_PROPOSAL_ALLOWED_DIMENSIONS: dict[ProposalType, frozenset[str]] = {
    ProposalType.PROMOTE_TO_EARTH: frozenset({"water"}),
    ProposalType.SUPERSEDE_EARTH: frozenset({"earth"}),
    ProposalType.VERIFY_AIR_EDGE: frozenset({"air"}),
    ProposalType.SUPPRESS_MEMORY: ALLOWED_VOID_DIMENSIONS,
    ProposalType.UNSUPPRESS_MEMORY: ALLOWED_VOID_DIMENSIONS,
    ProposalType.RETIRE_MEMORY: ALLOWED_VOID_DIMENSIONS,
    ProposalType.FLAG_CONTRADICTION: ALLOWED_VOID_DIMENSIONS,
}


def validate_void_dimension(dimension: str, field_name: str = "target_dimension") -> str:
    """Validate a Fifth Dimension target dimension ('earth', 'water', or 'air')."""
    if not isinstance(dimension, str):
        raise ValidationError(f"{field_name} must be 'earth', 'water', or 'air'")
    normalized = dimension.strip().lower()
    if normalized not in ALLOWED_VOID_DIMENSIONS:
        raise ValidationError(
            f"Invalid {field_name} {dimension!r}; must be one of 'earth', 'water', 'air'"
        )
    return normalized


def validate_proposal_type(proposal_type: ProposalType | str) -> ProposalType:
    """Validate and normalize a ProposalType (fail-closed)."""
    if isinstance(proposal_type, ProposalType):
        return proposal_type
    if isinstance(proposal_type, str):
        normalized = proposal_type.strip().lower()
        try:
            return ProposalType(normalized)
        except ValueError:
            pass
    raise ValidationError(
        f"Invalid proposal_type {proposal_type!r}; allowed types are "
        f"{[t.value for t in ProposalType]}"
    )


def validate_proposal_status(status: ProposalStatus | str) -> ProposalStatus:
    """Validate and normalize a ProposalStatus (fail-closed)."""
    if isinstance(status, ProposalStatus):
        return status
    if isinstance(status, str):
        normalized = status.strip().lower()
        try:
            return ProposalStatus(normalized)
        except ValueError:
            pass
    raise ValidationError(
        f"Invalid proposal status {status!r}; allowed statuses are "
        f"{[s.value for s in ProposalStatus]}"
    )


def validate_priority(priority: int) -> int:
    """Validate that proposal priority is an integer in [0, 100]."""
    if isinstance(priority, bool) or not isinstance(priority, int) or not (0 <= priority <= 100):
        raise ValidationError("priority must be an integer within [0, 100]")
    return priority


def validate_air_edge_type(edge_type: AirEdgeType | str) -> AirEdgeType:
    """Validate and normalize an AirEdgeType (fail-closed)."""
    if isinstance(edge_type, AirEdgeType):
        return edge_type
    if isinstance(edge_type, str):
        normalized = edge_type.strip().lower()
        try:
            return AirEdgeType(normalized)
        except ValueError:
            pass
    raise ValidationError(
        f"Invalid air edge_type {edge_type!r}; allowed types are "
        f"{[t.value for t in AirEdgeType]}"
    )


def validate_air_dimension(dimension: str, field_name: str = "dimension") -> str:
    """Validate an Air endpoint dimension ('earth' or 'water', fail-closed)."""
    if not isinstance(dimension, str):
        raise ValidationError(f"{field_name} must be 'earth' or 'water'")
    normalized = dimension.strip().lower()
    if normalized not in ALLOWED_AIR_DIMENSIONS:
        raise ValidationError(
            f"Invalid {field_name} {dimension!r}; must be 'earth' or 'water'"
        )
    return normalized


def validate_confidence(confidence: float) -> float:
    """Validate that confidence is a finite float in [0.0, 1.0]."""
    if isinstance(confidence, bool) or not isinstance(confidence, (int, float)):
        raise ValidationError("confidence must be a float between 0.0 and 1.0")
    conf_val = float(confidence)
    if math.isnan(conf_val) or math.isinf(conf_val) or not (0.0 <= conf_val <= 1.0):
        raise ValidationError("confidence must be within [0.0, 1.0]")
    return conf_val


def _normalize_verification_status(
    status: VerificationStatus | str,
) -> VerificationStatus:
    if isinstance(status, VerificationStatus):
        return status
    if isinstance(status, str):
        normalized = status.strip().lower()
        try:
            return VerificationStatus(normalized)
        except ValueError:
            pass
    raise ValidationError(f"Invalid verification_status: {status!r}")


def validate_operational_tags(
    tags: Sequence[str | OperationalTag] | None,
) -> tuple[str, ...]:
    """Enforce strict separation between operational_tags and verification_status.

    Allowed operational_tags are strictly:
    {"optimal", "failed", "blocker", "untested", "workaround", "critical", "constraint"}.
    Rejects "verified" (case-insensitive) and any unknown tag with ValidationError.
    """
    if tags is None:
        return ()
    if isinstance(tags, (str, bytes)):
        raise ValidationError(
            "operational_tags must be a sequence of tags, not a bare string"
        )

    normalized_set: set[str] = set()
    for raw_tag in tags:
        if isinstance(raw_tag, OperationalTag):
            tag_val = raw_tag.value
        elif isinstance(raw_tag, str):
            tag_val = raw_tag.strip().lower()
        else:
            raise ValidationError(
                f"Each operational tag must be a string or OperationalTag, got {type(raw_tag).__name__}"
            )

        if tag_val in FORBIDDEN_OPERATIONAL_TAGS:
            raise ValidationError(
                "'verified' is strictly forbidden in operational_tags; "
                "factual truth lives exclusively in verification_status"
            )
        if tag_val not in ALLOWED_OPERATIONAL_TAGS:
            raise ValidationError(
                f"Invalid operational tag {raw_tag!r}; allowed tags are {sorted(ALLOWED_OPERATIONAL_TAGS)}"
            )
        normalized_set.add(tag_val)

    return tuple(sorted(normalized_set))


def validate_non_empty_str(value: str | None, field_name: str) -> str:
    """Validate that a required string field is present and non-empty."""
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field_name} must be a non-empty string")
    return value.strip()


def validate_optional_str(value: str | None, field_name: str) -> str | None:
    """Normalize an optional string field (None or stripped non-empty string)."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValidationError(f"{field_name} must be a string or None")
    stripped = value.strip()
    return stripped if stripped else None


class MemoryIntegrityFirewall:
    """Python-layer Memory Integrity Firewall paired with SQLite trigger enforcement."""

    def authorize_water_ingest(
        self,
        *,
        request_id: str,
        content: str,
        source_agent: str,
        actor_role: ActorRole | str | None,
        operational_tags: Sequence[str | OperationalTag] | None = (),
        verification_status: VerificationStatus | str = VerificationStatus.UNVERIFIED,
        retry_count: int = 0,
    ) -> tuple[str, ActorRole, tuple[str, ...]]:
        """Validate authority, tag separation, and mandatory 'unverified' entry status."""
        try:
            clean_agent, resolved_role = assert_water_write_authority(
                source_agent, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        status = _normalize_verification_status(verification_status)
        if status is not VerificationStatus.UNVERIFIED:
            raise FirewallViolationError(
                f"Water ingestion must enter with verification_status='unverified', "
                f"got {status.value!r}"
            )

        validate_non_empty_str(request_id, "request_id")
        validate_non_empty_str(content, "content")

        if not isinstance(retry_count, int) or isinstance(retry_count, bool) or retry_count < 0:
            raise ValidationError("retry_count must be an integer >= 0")

        clean_tags = validate_operational_tags(operational_tags)
        return clean_agent, resolved_role, clean_tags

    def authorize_earth_write(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        content: str,
        category: str,
        trust_level: str,
        confidence: float,
        reason: str,
        verification_status: VerificationStatus | str = VerificationStatus.VERIFIED,
    ) -> tuple[str, ActorRole, float]:
        """Enforce fail-closed qc_agent/human authority and verified-only Earth entry."""
        # 1. Authority check FIRST so unauthorized actors always trigger firewall_block.
        try:
            clean_actor, resolved_role = assert_earth_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        # 2. Epistemic purity: block unverified/disputed/rejected/doubt claims on Earth.
        status = _normalize_verification_status(verification_status)
        if status is not VerificationStatus.VERIFIED:
            raise FirewallViolationError(
                f"Earth accepts ONLY verification_status='verified'; blocked status={status.value!r}"
            )

        # 3. Domain field validation.
        validate_non_empty_str(request_id, "request_id")
        validate_non_empty_str(content, "content")
        validate_non_empty_str(category, "category")
        validate_non_empty_str(trust_level, "trust_level")
        validate_non_empty_str(reason, "reason")

        if isinstance(confidence, bool) or not isinstance(confidence, (int, float)):
            raise ValidationError("confidence must be a float between 0.0 and 1.0")
        conf_val = float(confidence)
        if math.isnan(conf_val) or math.isinf(conf_val) or not (0.0 <= conf_val <= 1.0):
            raise ValidationError("confidence must be within [0.0, 1.0]")

        return clean_actor, resolved_role, conf_val

    def authorize_earth_soft_delete(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        memory_id: str,
        reason: str,
    ) -> tuple[str, ActorRole]:
        """Enforce fail-closed qc_agent/human authority for Earth soft deletion."""
        try:
            clean_actor, resolved_role = assert_earth_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        validate_non_empty_str(request_id, "request_id")
        validate_non_empty_str(memory_id, "memory_id")
        validate_non_empty_str(reason, "reason")
        return clean_actor, resolved_role

    def authorize_air_edge_create(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        src_dimension: str,
        src_id: str,
        dst_dimension: str,
        dst_id: str,
        edge_type: AirEdgeType | str,
        rationale: str,
        confidence: float,
        verification_status: VerificationStatus | str = VerificationStatus.UNVERIFIED,
    ) -> tuple[
        str,
        ActorRole,
        AirEdgeType,
        VerificationStatus,
        float,
        str,
        str,
        str,
        str,
        str,
    ]:
        """Enforce fail-closed RBAC, No Trust Inheritance, and input validation for Air edges."""
        # 1. Authority check FIRST so unknown/unauthorized actors trigger firewall_block.
        try:
            clean_actor, resolved_role = assert_water_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        status = _normalize_verification_status(verification_status)
        if status is VerificationStatus.VERIFIED:
            try:
                assert_earth_write_authority(clean_actor, resolved_role)
            except AuthorizationError as exc:
                raise FirewallViolationError(
                    f"Only qc_agent and human may create verified Air edges: {exc}"
                ) from exc
        elif status is not VerificationStatus.UNVERIFIED:
            raise FirewallViolationError(
                f"Air edges must be created as 'unverified' (or 'verified' by qc_agent/human); "
                f"blocked status={status.value!r}"
            )

        # 2. Domain field validation.
        validate_non_empty_str(request_id, "request_id")
        clean_src_dim = validate_air_dimension(src_dimension, "src_dimension")
        clean_dst_dim = validate_air_dimension(dst_dimension, "dst_dimension")
        clean_src_id = validate_non_empty_str(src_id, "src_id")
        clean_dst_id = validate_non_empty_str(dst_id, "dst_id")
        if clean_src_dim == clean_dst_dim and clean_src_id == clean_dst_id:
            raise ValidationError(
                f"Self-loop Air edge is forbidden ({clean_src_dim}:{clean_src_id})"
            )

        resolved_edge_type = validate_air_edge_type(edge_type)
        clean_rationale = validate_non_empty_str(rationale, "rationale")
        conf_val = validate_confidence(confidence)
        return (
            clean_actor,
            resolved_role,
            resolved_edge_type,
            status,
            conf_val,
            clean_src_dim,
            clean_src_id,
            clean_dst_dim,
            clean_dst_id,
            clean_rationale,
        )

    def authorize_air_edge_verify(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        edge_id: str,
        reason: str,
        confidence: float | None = None,
    ) -> tuple[str, ActorRole, str, str, float | None]:
        """Restrict Air edge verification strictly to qc_agent and human."""
        try:
            clean_actor, resolved_role = assert_earth_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        validate_non_empty_str(request_id, "request_id")
        clean_edge_id = validate_non_empty_str(edge_id, "edge_id")
        clean_reason = validate_non_empty_str(reason, "reason")
        conf_val = validate_confidence(confidence) if confidence is not None else None
        return clean_actor, resolved_role, clean_edge_id, clean_reason, conf_val

    def authorize_air_edge_status_update(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        edge_id: str,
        verification_status: VerificationStatus | str,
        reason: str,
        confidence: float | None = None,
    ) -> tuple[str, ActorRole, str, VerificationStatus, str, float | None]:
        """Restrict Air edge status transitions (disputed/rejected) to qc_agent and human."""
        try:
            clean_actor, resolved_role = assert_earth_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        status = _normalize_verification_status(verification_status)
        if status is VerificationStatus.VERIFIED:
            raise FirewallViolationError(
                "Use verify_air_edge() to promote an Air edge to 'verified' with a bound approval"
            )
        if status not in (VerificationStatus.DISPUTED, VerificationStatus.REJECTED):
            raise ValidationError(
                f"update_air_edge_status supports only 'disputed' or 'rejected', got {status.value!r}"
            )

        validate_non_empty_str(request_id, "request_id")
        clean_edge_id = validate_non_empty_str(edge_id, "edge_id")
        clean_reason = validate_non_empty_str(reason, "reason")
        conf_val = validate_confidence(confidence) if confidence is not None else None
        return clean_actor, resolved_role, clean_edge_id, status, clean_reason, conf_val

    def authorize_air_edge_soft_delete(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        edge_id: str,
        reason: str,
        existing_status: VerificationStatus | None = None,
    ) -> tuple[str, ActorRole, str, str]:
        """Enforce fail-closed authority for Air edge soft deletion.

        - Unknown/missing roles always fail closed with FirewallViolationError.
        - Verified (and disputed/rejected) edges strictly require qc_agent or human.
        - Unverified edges may be soft-deleted by recognized WATER_WRITE_ROLES.
        """
        try:
            if existing_status in (
                VerificationStatus.VERIFIED,
                VerificationStatus.DISPUTED,
                VerificationStatus.REJECTED,
            ):
                clean_actor, resolved_role = assert_earth_write_authority(
                    actor_id, actor_role
                )
            else:
                clean_actor, resolved_role = assert_water_write_authority(
                    actor_id, actor_role
                )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        validate_non_empty_str(request_id, "request_id")
        clean_edge_id = validate_non_empty_str(edge_id, "edge_id")
        clean_reason = validate_non_empty_str(reason, "reason")
        return clean_actor, resolved_role, clean_edge_id, clean_reason

    def authorize_memory_suppress(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        target_dimension: str,
        target_id: str,
        reason: str,
        target_air_status: VerificationStatus | None = None,
    ) -> tuple[str, ActorRole, str, str, str]:
        """Enforce fail-closed RBAC for Fifth Dimension memory suppression.

        - Earth records and verified Air edges strictly require qc_agent or human.
        - Water records and unverified Air edges allow recognized WATER_WRITE_ROLES.
        """
        try:
            clean_actor, resolved_role = assert_water_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        clean_dim = validate_void_dimension(target_dimension, "target_dimension")
        if clean_dim == "earth" or (
            clean_dim == "air" and target_air_status is VerificationStatus.VERIFIED
        ):
            try:
                assert_earth_write_authority(clean_actor, resolved_role)
            except AuthorizationError as exc:
                raise FirewallViolationError(
                    f"Only qc_agent and human may suppress {clean_dim} "
                    f"{'(verified) ' if clean_dim == 'air' else ''}records: {exc}"
                ) from exc

        validate_non_empty_str(request_id, "request_id")
        clean_target_id = validate_non_empty_str(target_id, "target_id")
        clean_reason = validate_non_empty_str(reason, "reason")
        return clean_actor, resolved_role, clean_dim, clean_target_id, clean_reason

    def authorize_memory_unsuppress(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        suppression_id: str,
        reason: str,
        target_dimension: str | None = None,
        target_air_status: VerificationStatus | None = None,
    ) -> tuple[str, ActorRole, str, str]:
        """Enforce fail-closed RBAC for lifting a Fifth Dimension suppression."""
        try:
            clean_actor, resolved_role = assert_water_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        if target_dimension == "earth" or (
            target_dimension == "air"
            and target_air_status is VerificationStatus.VERIFIED
        ):
            try:
                assert_earth_write_authority(clean_actor, resolved_role)
            except AuthorizationError as exc:
                raise FirewallViolationError(
                    f"Only qc_agent and human may restore suppressed {target_dimension} "
                    f"{'(verified) ' if target_dimension == 'air' else ''}records: {exc}"
                ) from exc

        validate_non_empty_str(request_id, "request_id")
        clean_sup_id = validate_non_empty_str(suppression_id, "suppression_id")
        clean_reason = validate_non_empty_str(reason, "reason")
        return clean_actor, resolved_role, clean_sup_id, clean_reason

    def authorize_proposal_submit(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        proposal_type: ProposalType | str,
        target_dimension: str,
        target_id: str,
        evidence_ids: Sequence[str],
        confidence: float,
        priority: int,
    ) -> tuple[
        str,
        ActorRole,
        ProposalType,
        str,
        str,
        tuple[str, ...],
        float,
        int,
    ]:
        """Validate authority, (proposal_type, target_dimension) matrix, and fields for proposals."""
        try:
            clean_actor, resolved_role = assert_water_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        validate_non_empty_str(request_id, "request_id")
        resolved_type = validate_proposal_type(proposal_type)
        clean_dim = validate_void_dimension(target_dimension, "target_dimension")
        allowed_dims = _PROPOSAL_ALLOWED_DIMENSIONS[resolved_type]
        if clean_dim not in allowed_dims:
            raise ValidationError(
                f"proposal_type {resolved_type.value!r} is incompatible with "
                f"target_dimension {clean_dim!r}; allowed: {sorted(allowed_dims)}"
            )
        clean_target_id = validate_non_empty_str(target_id, "target_id")

        if isinstance(evidence_ids, (str, bytes)) or not isinstance(evidence_ids, Sequence):
            raise ValidationError("evidence_ids must be a non-empty sequence of record IDs")
        clean_evidence = tuple(
            validate_non_empty_str(eid, "evidence_id") for eid in evidence_ids
        )
        if not clean_evidence:
            raise ValidationError("evidence_ids must contain at least one cited record ID")

        conf_val = validate_confidence(confidence)
        prio_val = validate_priority(priority)
        return (
            clean_actor,
            resolved_role,
            resolved_type,
            clean_dim,
            clean_target_id,
            clean_evidence,
            conf_val,
            prio_val,
        )

    def authorize_proposal_decide(
        self,
        *,
        request_id: str,
        actor_id: str | None,
        actor_role: ActorRole | str | None,
        proposal_id: str,
        decision: str,
        reason: str,
    ) -> tuple[str, ActorRole, str, str, str]:
        """Restrict approving or rejecting governance proposals strictly to qc_agent and human."""
        try:
            clean_actor, resolved_role = assert_earth_write_authority(
                actor_id, actor_role
            )
        except AuthorizationError as exc:
            raise FirewallViolationError(str(exc)) from exc

        validate_non_empty_str(request_id, "request_id")
        clean_prop_id = validate_non_empty_str(proposal_id, "proposal_id")
        clean_decision = validate_non_empty_str(decision, "decision").lower()
        if clean_decision not in ("approved", "rejected"):
            raise ValidationError(
                f"decision must be 'approved' or 'rejected', got {decision!r}"
            )
        clean_reason = validate_non_empty_str(reason, "reason")
        return clean_actor, resolved_role, clean_prop_id, clean_decision, clean_reason

    def detect_active_earth_topic_conflict(
        self,
        conn: sqlite3.Connection,
        *,
        topic_key: str | None,
        content_hash: str,
    ) -> dict[str, Any] | None:
        """Detect if a Water claim conflicts with an active Earth anchor on topic_key."""
        if not topic_key:
            return None
        row = conn.execute(
            """
            SELECT memory_id, logical_memory_id, content_hash, version
            FROM earth
            WHERE topic_key = ? AND superseded_by IS NULL AND is_deleted = 0
            ORDER BY version DESC
            LIMIT 1
            """,
            (topic_key,),
        ).fetchone()
        if row is None:
            return None
        if row["content_hash"] == content_hash:
            return None
        return {
            "earth_memory_id": row["memory_id"],
            "logical_memory_id": row["logical_memory_id"],
            "earth_version": int(row["version"]),
            "earth_content_hash": row["content_hash"],
            "water_content_hash": content_hash,
            "topic_key": topic_key,
        }
