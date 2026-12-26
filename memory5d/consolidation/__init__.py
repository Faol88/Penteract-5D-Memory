"""Fifth Dimension deterministic consolidation, noise regulation, and reconciliation."""

from memory5d.consolidation.void_pass import (
    PlannedGovernanceProposal,
    VoidPassConfig,
    VoidPassEngine,
    VoidPassReport,
    compute_void_dedup_hash,
    count_independent_sources,
)

__all__ = [
    "PlannedGovernanceProposal",
    "VoidPassConfig",
    "VoidPassEngine",
    "VoidPassReport",
    "compute_void_dedup_hash",
    "count_independent_sources",
]
