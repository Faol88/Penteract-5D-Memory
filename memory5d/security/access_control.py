"""Fail-closed role and authority checks for memory5d Core v1."""

from __future__ import annotations

from memory5d.exceptions import AuthorizationError
from memory5d.models import ActorRole

EARTH_WRITE_ROLES: frozenset[ActorRole] = frozenset(
    {
        ActorRole.QC_AGENT,
        ActorRole.HUMAN,
    }
)

WATER_WRITE_ROLES: frozenset[ActorRole] = frozenset(ActorRole)

READ_ROLES: frozenset[ActorRole] = frozenset(ActorRole)


def validate_actor_id(actor_id: str | None) -> str:
    """Validate that actor_id is a non-empty identifier (fail-closed)."""
    if not isinstance(actor_id, str) or not actor_id.strip():
        raise AuthorizationError("actor_id must be a non-empty string (fail-closed)")
    return actor_id.strip()


def resolve_actor_role(actor_role: ActorRole | str | None) -> ActorRole:
    """Resolve and strictly validate an actor role (fail-closed on unknown roles)."""
    if isinstance(actor_role, ActorRole):
        return actor_role
    if isinstance(actor_role, str):
        normalized = actor_role.strip().lower()
        if normalized:
            try:
                return ActorRole(normalized)
            except ValueError:
                pass
    raise AuthorizationError(
        f"Unrecognized or missing actor role {actor_role!r} (fail-closed)"
    )


def assert_earth_write_authority(
    actor_id: str | None,
    actor_role: ActorRole | str | None,
) -> tuple[str, ActorRole]:
    """Allow ONLY qc_agent and human roles to promote, supersede, or soft-delete Earth."""
    clean_actor = validate_actor_id(actor_id)
    role = resolve_actor_role(actor_role)
    if role not in EARTH_WRITE_ROLES:
        raise AuthorizationError(
            f"Actor {clean_actor!r} with role {role.value!r} lacks Earth write authority; "
            f"only {[r.value for r in sorted(EARTH_WRITE_ROLES, key=lambda x: x.value)]} are permitted"
        )
    return clean_actor, role


def assert_water_write_authority(
    actor_id: str | None,
    actor_role: ActorRole | str | None,
) -> tuple[str, ActorRole]:
    """Allow recognized agent/human roles to ingest Water observations (fail-closed)."""
    clean_actor = validate_actor_id(actor_id)
    role = resolve_actor_role(actor_role)
    if role not in WATER_WRITE_ROLES:
        raise AuthorizationError(
            f"Actor {clean_actor!r} with role {role.value!r} lacks Water write authority"
        )
    return clean_actor, role


def assert_read_authority(
    actor_id: str | None,
    actor_role: ActorRole | str | None,
) -> tuple[str, ActorRole]:
    """Allow recognized roles to read authorized records (fail-closed)."""
    clean_actor = validate_actor_id(actor_id)
    role = resolve_actor_role(actor_role)
    if role not in READ_ROLES:
        raise AuthorizationError(
            f"Actor {clean_actor!r} with role {role.value!r} lacks read authority"
        )
    return clean_actor, role


def assert_disputed_air_read_authority(
    actor_id: str | None,
    actor_role: ActorRole | str | None,
) -> tuple[str, ActorRole]:
    """Allow ONLY qc_agent and human roles to read disputed Air edges (fail-closed)."""
    clean_actor = validate_actor_id(actor_id)
    role = resolve_actor_role(actor_role)
    if role not in EARTH_WRITE_ROLES:
        raise AuthorizationError(
            f"Actor {clean_actor!r} with role {role.value!r} lacks authority to read disputed Air edges; "
            f"only {[r.value for r in sorted(EARTH_WRITE_ROLES, key=lambda x: x.value)]} are permitted"
        )
    return clean_actor, role


def assert_suppressed_read_authority(
    actor_id: str | None,
    actor_role: ActorRole | str | None,
) -> tuple[str, ActorRole]:
    """Allow ONLY qc_agent and human roles to inspect suppressed records (fail-closed).

    Enforced independently from assert_disputed_air_read_authority() so neither
    override can implicitly unlock the other.
    """
    clean_actor = validate_actor_id(actor_id)
    role = resolve_actor_role(actor_role)
    if role not in EARTH_WRITE_ROLES:
        raise AuthorizationError(
            f"Actor {clean_actor!r} with role {role.value!r} lacks authority to inspect suppressed records; "
            f"only {[r.value for r in sorted(EARTH_WRITE_ROLES, key=lambda x: x.value)]} are permitted"
        )
    return clean_actor, role
