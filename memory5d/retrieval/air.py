"""Deterministic, cycle-safe, bounded Air associative graph traverser (v1.2.0)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from functools import total_ordering
import sqlite3
from typing import Any

from memory5d.exceptions import ValidationError
from memory5d.models import AirEdgeRecord, AirEdgeType, VerificationStatus

_STATUS_PRIORITY: dict[VerificationStatus, int] = {
    VerificationStatus.VERIFIED: 0,
    VerificationStatus.UNVERIFIED: 1,
    VerificationStatus.DISPUTED: 2,
    VerificationStatus.REJECTED: 3,
}


@total_ordering
class _DescStr:
    """Wrapper reversing lexicographical order for deterministic DESC sorting."""

    __slots__ = ("value",)

    def __init__(self, value: str) -> None:
        self.value = value

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _DescStr):
            return NotImplemented
        return self.value == other.value

    def __lt__(self, other: _DescStr) -> bool:
        return self.value > other.value


def _weakest_status(
    a: VerificationStatus, b: VerificationStatus
) -> VerificationStatus:
    """Return the weaker epistemic status along a multi-hop Air path."""
    return a if _STATUS_PRIORITY[a] >= _STATUS_PRIORITY[b] else b


def _stronger_status(
    a: VerificationStatus | None, b: VerificationStatus
) -> VerificationStatus:
    """Return the stronger epistemic status among alternative paths to the same node."""
    if a is None:
        return b
    return a if _STATUS_PRIORITY[a] <= _STATUS_PRIORITY[b] else b


def _row_to_air_edge(row: sqlite3.Row) -> AirEdgeRecord:
    return AirEdgeRecord(
        edge_id=row["edge_id"],
        src_earth_id=row["src_earth_id"],
        src_water_id=row["src_water_id"],
        dst_earth_id=row["dst_earth_id"],
        dst_water_id=row["dst_water_id"],
        edge_type=AirEdgeType(row["edge_type"]),
        rationale=row["rationale"],
        confidence=float(row["confidence"]),
        verification_status=VerificationStatus(row["verification_status"]),
        provenance_id=row["provenance_id"],
        approval_id=row["approval_id"],
        is_deleted=bool(row["is_deleted"]),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


@dataclass(frozen=True, slots=True)
class AirSeed:
    """Active seed node (Earth or Water) for bounded Air graph traversal."""

    dimension: str  # 'earth' or 'water'
    record_id: str

    def __post_init__(self) -> None:
        if self.dimension not in ("earth", "water"):
            raise ValidationError(
                f"AirSeed dimension must be 'earth' or 'water', got {self.dimension!r}"
            )
        if not isinstance(self.record_id, str) or not self.record_id.strip():
            raise ValidationError("AirSeed record_id must be a non-empty string")


@dataclass(frozen=True, slots=True)
class AirTraversalCandidate:
    """Ranked associative edge candidate produced by bounded BFS traversal."""

    edge: AirEdgeRecord
    hop_distance: int
    effective_path_status: VerificationStatus
    src_dimension: str
    src_id: str
    dst_dimension: str
    dst_id: str
    is_suppressed: bool = False

    @property
    def rank_key(self) -> tuple[int, int, float, _DescStr, str]:
        """Deterministic global ranking tuple (lower sorts first)."""
        return (
            _STATUS_PRIORITY[self.effective_path_status],
            self.hop_distance,
            -self.edge.confidence,
            _DescStr(self.edge.created_at),
            self.edge.edge_id,
        )


def _validate_traversal_limits(
    *,
    max_hops: int,
    max_edges_per_node: int,
    max_total_air_candidates: int,
) -> None:
    if isinstance(max_hops, bool) or not isinstance(max_hops, int) or not (1 <= max_hops <= 4):
        raise ValidationError("max_hops must be an integer between 1 and 4")
    if (
        isinstance(max_edges_per_node, bool)
        or not isinstance(max_edges_per_node, int)
        or max_edges_per_node < 1
    ):
        raise ValidationError("max_edges_per_node must be an integer >= 1")
    if (
        isinstance(max_total_air_candidates, bool)
        or not isinstance(max_total_air_candidates, int)
        or max_total_air_candidates < 1
    ):
        raise ValidationError("max_total_air_candidates must be an integer >= 1")


class AirTraverser:
    """Read-path-pure, cycle-safe, bounded BFS traverser over `air_edges`.

    Enforces:
    - PRAGMA query_only = ON connection verification (zero mutations).
    - Independent hard limits: max_hops (1..4), max_edges_per_node, max_total_air_candidates.
    - Bidirectional per-node SQL lookup with ORDER BY ... LIMIT max_edges_per_node.
    - 0% retired endpoint bleed-through (superseded Earth and soft-deleted Earth/Water
      filtered directly in SQL on both endpoints).
    - Weakest-link multi-hop trust propagation and BFS-time pruning for verified_only=True.
    - Seed-order-independent deduplication and global candidate cap after each completed hop.
    """

    def _is_node_suppressed(
        self,
        conn: sqlite3.Connection,
        *,
        dimension: str,
        node_id: str,
    ) -> bool:
        col = "earth_id" if dimension == "earth" else "water_id"
        row = conn.execute(
            f"SELECT 1 FROM memory_suppressions WHERE {col} = ? AND is_active = 1 LIMIT 1",
            (node_id,),
        ).fetchone()
        return row is not None

    def _query_node_edges(
        self,
        conn: sqlite3.Connection,
        *,
        dimension: str,
        node_id: str,
        allowed_statuses: tuple[str, ...],
        max_edges_per_node: int,
        include_suppressed: bool = False,
    ) -> list[tuple[AirEdgeRecord, bool, bool, bool]]:
        placeholders = ", ".join("?" for _ in allowed_statuses)
        if dimension == "earth":
            endpoint_clause = "(ae.src_earth_id = ? OR ae.dst_earth_id = ?)"
        else:
            endpoint_clause = "(ae.src_water_id = ? OR ae.dst_water_id = ?)"

        suppression_filter = ""
        if not include_suppressed:
            suppression_filter = """
              AND NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.air_edge_id = ae.edge_id AND ms.is_active = 1
              )
              AND (ae.src_earth_id IS NULL OR NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.earth_id = ae.src_earth_id AND ms.is_active = 1
              ))
              AND (ae.src_water_id IS NULL OR NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.water_id = ae.src_water_id AND ms.is_active = 1
              ))
              AND (ae.dst_earth_id IS NULL OR NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.earth_id = ae.dst_earth_id AND ms.is_active = 1
              ))
              AND (ae.dst_water_id IS NULL OR NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.water_id = ae.dst_water_id AND ms.is_active = 1
              ))
            """

        params: list[Any] = [
            node_id,
            node_id,
            *allowed_statuses,
            max_edges_per_node,
        ]
        rows = conn.execute(
            f"""
            SELECT
                ae.*,
                EXISTS (
                    SELECT 1 FROM memory_suppressions AS ms
                    WHERE ms.air_edge_id = ae.edge_id AND ms.is_active = 1
                ) AS is_edge_suppressed,
                (
                    (ae.src_earth_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM memory_suppressions AS ms
                        WHERE ms.earth_id = ae.src_earth_id AND ms.is_active = 1
                    ))
                    OR (ae.src_water_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM memory_suppressions AS ms
                        WHERE ms.water_id = ae.src_water_id AND ms.is_active = 1
                    ))
                ) AS is_src_suppressed,
                (
                    (ae.dst_earth_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM memory_suppressions AS ms
                        WHERE ms.earth_id = ae.dst_earth_id AND ms.is_active = 1
                    ))
                    OR (ae.dst_water_id IS NOT NULL AND EXISTS (
                        SELECT 1 FROM memory_suppressions AS ms
                        WHERE ms.water_id = ae.dst_water_id AND ms.is_active = 1
                    ))
                ) AS is_dst_suppressed
            FROM air_edges AS ae
            LEFT JOIN earth AS se ON se.memory_id = ae.src_earth_id
            LEFT JOIN water AS sw ON sw.event_id = ae.src_water_id
            LEFT JOIN earth AS de ON de.memory_id = ae.dst_earth_id
            LEFT JOIN water AS dw ON dw.event_id = ae.dst_water_id
            WHERE {endpoint_clause}
              AND ae.is_deleted = 0
              AND ae.verification_status IN ({placeholders})
              AND (ae.src_earth_id IS NULL OR (se.superseded_by IS NULL AND se.is_deleted = 0))
              AND (ae.src_water_id IS NULL OR (sw.is_deleted = 0))
              AND (ae.dst_earth_id IS NULL OR (de.superseded_by IS NULL AND de.is_deleted = 0))
              AND (ae.dst_water_id IS NULL OR (dw.is_deleted = 0))
              {suppression_filter}
            ORDER BY
                CASE ae.verification_status
                    WHEN 'verified' THEN 0
                    WHEN 'unverified' THEN 1
                    WHEN 'disputed' THEN 2
                    ELSE 3
                END ASC,
                ae.confidence DESC,
                ae.created_at DESC,
                ae.edge_id ASC
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [
            (
                _row_to_air_edge(r),
                bool(r["is_edge_suppressed"]),
                bool(r["is_src_suppressed"]),
                bool(r["is_dst_suppressed"]),
            )
            for r in rows
        ]

    def traverse(
        self,
        conn: sqlite3.Connection,
        *,
        seeds: Sequence[AirSeed],
        max_hops: int = 2,
        max_edges_per_node: int = 10,
        max_total_air_candidates: int = 30,
        verified_only: bool = False,
        include_disputed_air: bool = False,
        include_suppressed: bool = False,
    ) -> tuple[AirTraversalCandidate, ...]:
        """Run bounded deterministic BFS over `air_edges` starting from active Fire seeds.

        Hard BFS Wall Invariant (v1.3.0):
        - When include_suppressed=False: suppressed Air edges and edges touching any
          suppressed endpoint are filtered out directly in SQL (0% bleed-through).
        - When include_suppressed=True (authorized auditors only): direct hop-1 edges
          touching seeds are surfaced with is_suppressed=True for audit visibility,
          but suppressed edges and suppressed nodes NEVER expand into next_frontier_map
          so suppressed intermediate nodes remain a hard BFS wall.
        """
        query_only = conn.execute("PRAGMA query_only;").fetchone()[0]
        if int(query_only) != 1:
            raise ValidationError(
                "AirTraverser requires a read-only SQLite connection (PRAGMA query_only = ON)"
            )

        _validate_traversal_limits(
            max_hops=max_hops,
            max_edges_per_node=max_edges_per_node,
            max_total_air_candidates=max_total_air_candidates,
        )

        if not seeds:
            return ()

        # Determine SQL-level allowed statuses (pruning rejected always, disputed by default,
        # and unverified during BFS expansion when verified_only=True).
        if verified_only:
            allowed_statuses: tuple[str, ...] = (VerificationStatus.VERIFIED.value,)
        elif include_disputed_air:
            allowed_statuses = (
                VerificationStatus.VERIFIED.value,
                VerificationStatus.UNVERIFIED.value,
                VerificationStatus.DISPUTED.value,
            )
        else:
            allowed_statuses = (
                VerificationStatus.VERIFIED.value,
                VerificationStatus.UNVERIFIED.value,
            )

        # Deduplicate seeds preserving Fire retrieval order (Earth seeds first, then Water seeds).
        visited_nodes: set[tuple[str, str]] = set()
        ordered_seeds: list[tuple[str, str, VerificationStatus, bool]] = []
        for dim_pass in ("earth", "water"):
            for seed in seeds:
                if seed.dimension != dim_pass:
                    continue
                key = (seed.dimension, seed.record_id)
                if key not in visited_nodes:
                    visited_nodes.add(key)
                    node_sup = self._is_node_suppressed(
                        conn, dimension=seed.dimension, node_id=seed.record_id
                    )
                    # HARD BFS WALL: suppressed nodes NEVER expand as BFS seeds or bridges,
                    # even when include_suppressed=True (audit visibility only).
                    if node_sup:
                        continue
                    ordered_seeds.append(
                        (seed.dimension, seed.record_id, VerificationStatus.VERIFIED, False)
                    )

        best_candidates: dict[str, AirTraversalCandidate] = {}
        visited_edges: set[str] = set()
        current_frontier: list[tuple[str, str, VerificationStatus, bool]] = ordered_seeds

        for hop in range(1, max_hops + 1):
            if not current_frontier:
                break

            next_frontier_map: dict[tuple[str, str], VerificationStatus] = {}

            # Complete the entire bounded hop before applying the global cap so
            # seed permutation cannot change which edges are collected or ranked.
            for node_dim, node_id, path_status, node_is_suppressed in current_frontier:
                # Audit visibility only: suppressed seeds may surface direct hop-1 edges
                # when include_suppressed=True, but NEVER expand beyond hop 1.
                if hop > 1 and node_is_suppressed:
                    continue

                edge_tuples = self._query_node_edges(
                    conn,
                    dimension=node_dim,
                    node_id=node_id,
                    allowed_statuses=allowed_statuses,
                    max_edges_per_node=max_edges_per_node,
                    include_suppressed=(include_suppressed and hop == 1),
                )
                for edge, is_edge_sup, is_src_sup, is_dst_sup in edge_tuples:
                    eff_status = _weakest_status(path_status, edge.verification_status)
                    if verified_only and eff_status is not VerificationStatus.VERIFIED:
                        continue

                    src_dim = "earth" if edge.src_earth_id is not None else "water"
                    src_id = edge.src_earth_id if edge.src_earth_id is not None else edge.src_water_id
                    dst_dim = "earth" if edge.dst_earth_id is not None else "water"
                    dst_id = edge.dst_earth_id if edge.dst_earth_id is not None else edge.dst_water_id
                    assert src_id is not None and dst_id is not None

                    any_suppressed = is_edge_sup or is_src_sup or is_dst_sup
                    candidate = AirTraversalCandidate(
                        edge=edge,
                        hop_distance=hop,
                        effective_path_status=eff_status,
                        src_dimension=src_dim,
                        src_id=src_id,
                        dst_dimension=dst_dim,
                        dst_id=dst_id,
                        is_suppressed=any_suppressed,
                    )

                    visited_edges.add(edge.edge_id)
                    existing = best_candidates.get(edge.edge_id)
                    if existing is None or candidate.rank_key < existing.rank_key:
                        best_candidates[edge.edge_id] = candidate

                    # Determine neighbor endpoint for next BFS hop (bidirectional)
                    if (src_dim, src_id) == (node_dim, node_id):
                        neighbor = (dst_dim, dst_id)
                        neighbor_sup = is_dst_sup
                    else:
                        neighbor = (src_dim, src_id)
                        neighbor_sup = is_src_sup

                    # HARD BFS WALL: suppressed edges or suppressed nodes NEVER bridge to next hop
                    if node_is_suppressed or is_edge_sup or neighbor_sup:
                        continue

                    if neighbor not in visited_nodes:
                        next_frontier_map[neighbor] = _stronger_status(
                            next_frontier_map.get(neighbor), eff_status
                        )

            # Halt further hop expansion once global candidate cap is satisfied
            if len(best_candidates) >= max_total_air_candidates:
                break

            if not next_frontier_map:
                break

            # Mark discovered frontier nodes visited and sort deterministically by
            # (hop_distance, dimension, node_id) for the next hop.
            for n_key in next_frontier_map:
                visited_nodes.add(n_key)
            current_frontier = [
                (n_dim, n_id, next_frontier_map[(n_dim, n_id)], False)
                for n_dim, n_id in sorted(
                    next_frontier_map.keys(), key=lambda pair: (pair[0], pair[1])
                )
            ]

        ranked = sorted(best_candidates.values(), key=lambda c: c.rank_key)
        return tuple(ranked[:max_total_air_candidates])
