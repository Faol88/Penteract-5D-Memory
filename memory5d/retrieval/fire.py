"""Fire Context Assembler — deterministic FTS5 retrieval and O(K) strict token budgeting."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
import re
import sqlite3
import uuid

from memory5d.exceptions import ValidationError
from memory5d.models import ActorRole, VerificationStatus
from memory5d.retrieval.air import AirSeed, AirTraversalCandidate, AirTraverser
from memory5d.retrieval.tokenizer import (
    CharApproxTokenizer,
    Tokenizer,
    WhitespaceTokenizer,
)
from memory5d.storage.database import utc_now_iso

EARTH_SECTION_HEADER = "[EARTH — VERIFIED ANCHORS]"
WATER_SECTION_HEADER = "[WATER — OPERATIONAL LOGS & UNVERIFIED CLAIMS]"
AIR_SECTION_HEADER = "[AIR — ASSOCIATIVE RELATIONSHIPS]"

_TOKEN_RE = re.compile(r"\w+", flags=re.UNICODE)
_MAX_FTS_TERMS = 64


def sanitize_fts5_query(raw_query: str) -> str | None:
    """Safely convert arbitrary user/agent text into a valid SQLite FTS5 MATCH query.

    Extracts alphanumeric/Unicode word tokens, strips punctuation and FTS5 syntax
    characters (quotes, colons, hyphens, asterisks, parens), quotes every term so
    reserved keywords (AND, OR, NOT, NEAR) are searched literally, and joins unique
    terms with OR so BM25 naturally ranks multi-term matches highest.

    Returns None when no searchable tokens exist (e.g. empty or punctuation-only input).
    """
    if not isinstance(raw_query, str):
        raise ValidationError("query must be a string")

    raw_tokens = _TOKEN_RE.findall(raw_query)
    if not raw_tokens:
        return None

    deduped: list[str] = []
    seen: set[str] = set()
    for tok in raw_tokens:
        key = tok.lower()
        if key not in seen:
            seen.add(key)
            escaped = tok.replace('"', '""')
            deduped.append(f'"{escaped}"')
            if len(deduped) >= _MAX_FTS_TERMS:
                break

    return " OR ".join(deduped)


@dataclass(frozen=True, slots=True)
class FireBudgetConfig:
    """Configurable Fire working-context token budget with strict overall cap."""

    max_tokens: int = 2500
    earth_ratio: float = 0.50
    water_ratio: float = 0.50
    air_ratio: float = 0.0
    allow_spillover: bool = True

    def __post_init__(self) -> None:
        if isinstance(self.max_tokens, bool) or not isinstance(self.max_tokens, int):
            raise ValidationError("max_tokens must be an integer > 0")
        if self.max_tokens <= 0:
            raise ValidationError("max_tokens must be > 0")

        for name, val in (
            ("earth_ratio", self.earth_ratio),
            ("water_ratio", self.water_ratio),
            ("air_ratio", self.air_ratio),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                raise ValidationError(f"{name} must be a float in [0.0, 1.0]")
            fval = float(val)
            if math.isnan(fval) or math.isinf(fval) or fval < 0.0 or fval > 1.0:
                raise ValidationError(f"{name} must be in [0.0, 1.0]")

        total_ratio = self.earth_ratio + self.water_ratio + self.air_ratio
        if total_ratio > 1.0 + 1e-9:
            raise ValidationError(
                f"earth_ratio + water_ratio + air_ratio must be <= 1.0, got {total_ratio}"
            )
        if self.earth_ratio + self.water_ratio <= 0.0:
            raise ValidationError("earth_ratio + water_ratio must be > 0.0 in Core v1")


@dataclass(frozen=True, slots=True)
class FireItem:
    """Single selected memory item included in an ephemeral FireContext."""

    memory_id: str
    source_dimension: str  # 'earth', 'water', or 'air'
    retrieval_rank: int
    relevance_score: float
    content: str
    verification_status: VerificationStatus
    token_count: int
    topic_key: str | None = None
    category: str | None = None
    version: int | None = None
    logical_memory_id: str | None = None
    operational_tags: tuple[str, ...] = ()
    source_agent: str | None = None
    timestamp: str = ""
    truncated: bool = False


@dataclass(frozen=True, slots=True)
class FireContext:
    """Ephemeral working context assembled by Fire under a strict token budget."""

    query_id: str
    query: str
    agent_role: ActorRole
    earth_items: tuple[FireItem, ...]
    water_items: tuple[FireItem, ...]
    token_budget: int
    tokens_used: int
    tokenizer_id: str
    rendered_text: str
    timestamp: str
    telemetry_committed: bool = False
    air_items: tuple[FireItem, ...] = ()

    @property
    def all_items(self) -> tuple[FireItem, ...]:
        """All selected items in deterministic retrieval_rank order."""
        return self.earth_items + self.water_items + self.air_items


@dataclass(slots=True)
class _Candidate:
    memory_id: str
    source_dimension: str
    relevance_score: float
    content: str
    verification_status: VerificationStatus
    prefix: str
    full_line: str
    line_tokens: int
    topic_key: str | None = None
    category: str | None = None
    version: int | None = None
    logical_memory_id: str | None = None
    operational_tags: tuple[str, ...] = ()
    source_agent: str | None = None
    timestamp: str = ""


def _format_earth_prefix(
    *,
    version: int,
    topic_key: str | None,
    category: str,
    is_suppressed: bool = False,
) -> str:
    sup_part = "[SUPPRESSED] " if is_suppressed else ""
    topic_part = f"topic={topic_key} | " if topic_key else ""
    return f"- {sup_part}[v{version} | {topic_part}{category} | verified] "


def _format_water_prefix(
    *,
    verification_status: str,
    operational_tags: tuple[str, ...],
    source_agent: str,
    is_suppressed: bool = False,
) -> str:
    sup_part = "[SUPPRESSED] " if is_suppressed else ""
    tags_part = f"tags={','.join(operational_tags)} | " if operational_tags else ""
    return f"- {sup_part}[{verification_status} | {tags_part}agent={source_agent}] "


def _format_air_prefix(
    *,
    effective_path_status: str,
    src_id: str,
    edge_type: str,
    dst_id: str,
    confidence: float,
    is_suppressed: bool = False,
) -> str:
    sup_part = "[SUPPRESSED] " if is_suppressed else ""
    return (
        f"- {sup_part}[{effective_path_status} | {src_id} --{edge_type}--> {dst_id} "
        f"| conf={confidence:.2f}] "
    )


def _render_single_section(header: str, lines: list[str]) -> str:
    if not lines:
        return ""
    return f"{header}\n" + "\n".join(lines)


def _render_sections(
    earth_lines: list[str],
    water_lines: list[str],
    air_lines: list[str] | None = None,
) -> str:
    sections: list[str] = []
    if earth_lines:
        sections.append(_render_single_section(EARTH_SECTION_HEADER, earth_lines))
    if water_lines:
        sections.append(_render_single_section(WATER_SECTION_HEADER, water_lines))
    if air_lines:
        sections.append(_render_single_section(AIR_SECTION_HEADER, air_lines))
    return "\n\n".join(sections)


def _bm25_to_relevance(bm25_value: float) -> float:
    """Convert SQLite FTS5 bm25() (lower/more-negative is better) to higher-is-better score."""
    return round(max(0.0, -float(bm25_value)), 6)


def _chars_to_tokens(char_count: int, chars_per_token: int) -> int:
    if char_count <= 0:
        return 0
    return (char_count + chars_per_token - 1) // chars_per_token


def _estimate_section_demand(
    header: str,
    candidates: list[_Candidate],
    tokenizer: Tokenizer,
) -> int:
    """O(K) demand calculation without joining candidate strings."""
    if not candidates:
        return 0
    if isinstance(tokenizer, WhitespaceTokenizer):
        return tokenizer.count_tokens(header) + sum(c.line_tokens for c in candidates)
    if isinstance(tokenizer, CharApproxTokenizer):
        total_chars = len(header) + sum(1 + len(c.full_line) for c in candidates)
        return _chars_to_tokens(total_chars, tokenizer.chars_per_token)
    return tokenizer.count_tokens(header) + sum(c.line_tokens for c in candidates)


class FireAssembler:
    """Read-path-pure Fire working-context assembler using native SQLite FTS5."""

    def __init__(
        self,
        *,
        default_budget: FireBudgetConfig | None = None,
        default_tokenizer: Tokenizer | None = None,
        air_traverser: AirTraverser | None = None,
    ) -> None:
        self.default_budget = default_budget or FireBudgetConfig()
        self.default_tokenizer: Tokenizer = default_tokenizer or WhitespaceTokenizer()
        self.air_traverser = air_traverser or AirTraverser()

    def _fetch_earth_candidates(
        self,
        conn: sqlite3.Connection,
        fts_query: str,
        limit: int,
        tokenizer: Tokenizer,
        *,
        include_suppressed: bool = False,
    ) -> list[_Candidate]:
        sup_filter = (
            ""
            if include_suppressed
            else """
              AND NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.earth_id = e.memory_id AND ms.is_active = 1
              )
            """
        )
        rows = conn.execute(
            f"""
            SELECT
                e.memory_id,
                e.logical_memory_id,
                e.topic_key,
                e.content,
                e.category,
                e.verification_status,
                e.version,
                e.created_at,
                bm25(earth_fts) AS bm25_score,
                EXISTS (
                    SELECT 1 FROM memory_suppressions AS ms
                    WHERE ms.earth_id = e.memory_id AND ms.is_active = 1
                ) AS is_suppressed
            FROM earth_fts
            JOIN earth AS e ON e.memory_id = earth_fts.memory_id
            WHERE earth_fts MATCH ?
              AND e.superseded_by IS NULL
              AND e.is_deleted = 0
              {sup_filter}
            ORDER BY bm25(earth_fts) ASC, e.version DESC, e.created_at DESC, e.memory_id ASC
            LIMIT ?
            """,
            (fts_query, limit),
        ).fetchall()

        candidates: list[_Candidate] = []
        for row in rows:
            version = int(row["version"])
            topic_key = row["topic_key"]
            category = row["category"]
            content = row["content"]
            prefix = _format_earth_prefix(
                version=version,
                topic_key=topic_key,
                category=category,
                is_suppressed=bool(row["is_suppressed"]),
            )
            full_line = f"{prefix}{content}"
            candidates.append(
                _Candidate(
                    memory_id=row["memory_id"],
                    source_dimension="earth",
                    relevance_score=_bm25_to_relevance(row["bm25_score"]),
                    content=content,
                    verification_status=VerificationStatus(row["verification_status"]),
                    prefix=prefix,
                    full_line=full_line,
                    line_tokens=tokenizer.count_tokens(full_line),
                    topic_key=topic_key,
                    category=category,
                    version=version,
                    logical_memory_id=row["logical_memory_id"],
                    timestamp=row["created_at"],
                )
            )
        return candidates

    def _fetch_water_candidates(
        self,
        conn: sqlite3.Connection,
        fts_query: str,
        limit: int,
        tokenizer: Tokenizer,
        *,
        include_suppressed: bool = False,
    ) -> list[_Candidate]:
        sup_filter = (
            ""
            if include_suppressed
            else """
              AND NOT EXISTS (
                  SELECT 1 FROM memory_suppressions AS ms
                  WHERE ms.water_id = w.event_id AND ms.is_active = 1
              )
            """
        )
        rows = conn.execute(
            f"""
            SELECT
                w.event_id,
                w.content,
                w.verification_status,
                w.operational_tags,
                w.source_agent,
                w.task_category,
                w.timestamp,
                bm25(water_fts) AS bm25_score,
                EXISTS (
                    SELECT 1 FROM memory_suppressions AS ms
                    WHERE ms.water_id = w.event_id AND ms.is_active = 1
                ) AS is_suppressed
            FROM water_fts
            JOIN water AS w ON w.event_id = water_fts.event_id
            WHERE water_fts MATCH ?
              AND w.is_deleted = 0
              {sup_filter}
            ORDER BY bm25(water_fts) ASC, w.timestamp DESC, w.event_id ASC
            LIMIT ?
            """,
            (fts_query, limit),
        ).fetchall()

        candidates: list[_Candidate] = []
        for row in rows:
            tags = tuple(json.loads(row["operational_tags"]))
            status = VerificationStatus(row["verification_status"])
            source_agent = row["source_agent"]
            content = row["content"]
            prefix = _format_water_prefix(
                verification_status=status.value,
                operational_tags=tags,
                source_agent=source_agent,
                is_suppressed=bool(row["is_suppressed"]),
            )
            full_line = f"{prefix}{content}"
            candidates.append(
                _Candidate(
                    memory_id=row["event_id"],
                    source_dimension="water",
                    relevance_score=_bm25_to_relevance(row["bm25_score"]),
                    content=content,
                    verification_status=status,
                    prefix=prefix,
                    full_line=full_line,
                    line_tokens=tokenizer.count_tokens(full_line),
                    category=row["task_category"],
                    operational_tags=tags,
                    source_agent=source_agent,
                    timestamp=row["timestamp"],
                )
            )
        return candidates

    def _fill_slice_whitespace(
        self,
        *,
        candidates: list[_Candidate],
        header: str,
        slice_cap: int,
        max_tokens: int,
        other_tokens: int,
        tokenizer: WhitespaceTokenizer,
    ) -> tuple[list[tuple[_Candidate, str, int, bool]], list[str], int]:
        """Exact O(K) packing for WhitespaceTokenizer (zero repeated joins/splits)."""
        selected: list[tuple[_Candidate, str, int, bool]] = []
        slice_lines: list[str] = []
        if slice_cap <= 0 or not candidates:
            return selected, slice_lines, 0

        header_tokens = tokenizer.count_tokens(header)
        slice_tokens = 0
        effective_cap = min(slice_cap, max_tokens - other_tokens)

        for cand in candidates:
            overhead = header_tokens if not slice_lines else 0
            projected = slice_tokens + overhead + cand.line_tokens
            if projected <= effective_cap:
                slice_lines.append(cand.full_line)
                slice_tokens = projected
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            prefix_tokens = tokenizer.count_tokens(cand.prefix)
            allowed_content_tokens = effective_cap - slice_tokens - overhead - prefix_tokens
            if allowed_content_tokens >= 1:
                truncated = tokenizer.truncate(cand.content, allowed_content_tokens)
                if truncated:
                    final_line = f"{cand.prefix}{truncated}"
                    final_line_tokens = prefix_tokens + tokenizer.count_tokens(truncated)
                    if slice_tokens + overhead + final_line_tokens <= effective_cap:
                        slice_lines.append(final_line)
                        slice_tokens += overhead + final_line_tokens
                        selected.append((cand, truncated, final_line_tokens, True))
            break

        return selected, slice_lines, slice_tokens

    def _fill_slice_char_approx(
        self,
        *,
        candidates: list[_Candidate],
        header: str,
        slice_cap: int,
        max_tokens: int,
        other_chars: int,
        tokenizer: CharApproxTokenizer,
    ) -> tuple[list[tuple[_Candidate, str, int, bool]], list[str], int]:
        """Exact O(K) packing for CharApproxTokenizer accounting for newlines and section join."""
        selected: list[tuple[_Candidate, str, int, bool]] = []
        slice_lines: list[str] = []
        if slice_cap <= 0 or not candidates:
            return selected, slice_lines, 0

        cpt = tokenizer.chars_per_token
        header_chars = len(header)
        sep_between = 2 if other_chars > 0 else 0
        slice_chars = 0

        for cand in candidates:
            add_chars = (
                header_chars + 1 + len(cand.full_line)
                if not slice_lines
                else 1 + len(cand.full_line)
            )
            new_slice_chars = slice_chars + add_chars
            new_total_chars = new_slice_chars + sep_between + other_chars
            if (
                _chars_to_tokens(new_slice_chars, cpt) <= slice_cap
                and _chars_to_tokens(new_total_chars, cpt) <= max_tokens
            ):
                slice_lines.append(cand.full_line)
                slice_chars = new_slice_chars
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            # Compute exact maximum remaining character budget for the single boundary item
            line_overhead = (
                header_chars + 1 + len(cand.prefix)
                if not slice_lines
                else 1 + len(cand.prefix)
            )
            avail_slice_chars = (slice_cap * cpt) - (slice_chars + line_overhead)
            avail_total_chars = (max_tokens * cpt) - (
                slice_chars + line_overhead + sep_between + other_chars
            )
            avail_content_chars = min(avail_slice_chars, avail_total_chars)
            allowed_content_tokens = avail_content_chars // cpt
            if allowed_content_tokens >= 1:
                truncated = tokenizer.truncate(cand.content, allowed_content_tokens)
                if truncated:
                    final_line = f"{cand.prefix}{truncated}"
                    add_trunc = (
                        header_chars + 1 + len(final_line)
                        if not slice_lines
                        else 1 + len(final_line)
                    )
                    new_sc = slice_chars + add_trunc
                    new_tc = new_sc + sep_between + other_chars
                    if (
                        _chars_to_tokens(new_sc, cpt) <= slice_cap
                        and _chars_to_tokens(new_tc, cpt) <= max_tokens
                    ):
                        slice_lines.append(final_line)
                        slice_chars = new_sc
                        selected.append(
                            (cand, truncated, tokenizer.count_tokens(final_line), True)
                        )
            break

        return selected, slice_lines, slice_chars

    def _fill_slice_generic(
        self,
        *,
        candidates: list[_Candidate],
        header: str,
        slice_cap: int,
        max_tokens: int,
        other_lines: list[str],
        is_earth: bool,
        tokenizer: Tokenizer,
    ) -> tuple[list[tuple[_Candidate, str, int, bool]], list[str]]:
        """Incremental O(K) packing with boundary binary search for arbitrary custom Tokenizers."""
        selected: list[tuple[_Candidate, str, int, bool]] = []
        slice_lines: list[str] = []
        if slice_cap <= 0 or not candidates:
            return selected, slice_lines

        header_tokens = tokenizer.count_tokens(header)
        other_header = WATER_SECTION_HEADER if is_earth else EARTH_SECTION_HEADER
        other_tokens = (
            tokenizer.count_tokens(_render_single_section(other_header, other_lines))
            if other_lines
            else 0
        )
        est_slice_tokens = 0

        def _exact_fits(test_line: str) -> bool:
            cand_slice = slice_lines + [test_line]
            if tokenizer.count_tokens(_render_single_section(header, cand_slice)) > slice_cap:
                return False
            rendered = (
                _render_sections(cand_slice, other_lines)
                if is_earth
                else _render_sections(other_lines, cand_slice)
            )
            return tokenizer.count_tokens(rendered) <= max_tokens

        for cand in candidates:
            overhead = header_tokens if not slice_lines else 0
            # Conservative separator buffer (+1 per line, +2 between sections) for O(1) fast accept
            conservative_slice = est_slice_tokens + overhead + cand.line_tokens + 1
            conservative_total = conservative_slice + other_tokens + (2 if other_lines else 0)
            if conservative_slice <= slice_cap and conservative_total <= max_tokens:
                slice_lines.append(cand.full_line)
                est_slice_tokens += overhead + cand.line_tokens + 1
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            if _exact_fits(cand.full_line):
                slice_lines.append(cand.full_line)
                est_slice_tokens = tokenizer.count_tokens(
                    _render_single_section(header, slice_lines)
                )
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            # Boundary item: binary-search maximum fitting content once
            full_content_tokens = tokenizer.count_tokens(cand.content)
            lo = 1
            hi = full_content_tokens - 1
            best_content: str | None = None
            while lo <= hi:
                mid = (lo + hi) // 2
                truncated_content = tokenizer.truncate(cand.content, mid)
                if not truncated_content:
                    lo = mid + 1
                    continue
                if _exact_fits(f"{cand.prefix}{truncated_content}"):
                    best_content = truncated_content
                    lo = mid + 1
                else:
                    hi = mid - 1

            if best_content is not None:
                final_line = f"{cand.prefix}{best_content}"
                slice_lines.append(final_line)
                selected.append(
                    (cand, best_content, tokenizer.count_tokens(final_line), True)
                )
            break

        return selected, slice_lines

    def _build_air_candidates(
        self,
        air_traversal_candidates: tuple[AirTraversalCandidate, ...],
        tokenizer: Tokenizer,
    ) -> list[_Candidate]:
        candidates: list[_Candidate] = []
        for tc in air_traversal_candidates:
            prefix = _format_air_prefix(
                effective_path_status=tc.effective_path_status.value,
                src_id=tc.src_id,
                edge_type=tc.edge.edge_type.value,
                dst_id=tc.dst_id,
                confidence=tc.edge.confidence,
                is_suppressed=tc.is_suppressed,
            )
            content = tc.edge.rationale
            full_line = f"{prefix}{content}"
            candidates.append(
                _Candidate(
                    memory_id=tc.edge.edge_id,
                    source_dimension="air",
                    relevance_score=round(tc.edge.confidence, 6),
                    content=content,
                    verification_status=tc.effective_path_status,
                    prefix=prefix,
                    full_line=full_line,
                    line_tokens=tokenizer.count_tokens(full_line),
                    category=tc.edge.edge_type.value,
                    timestamp=tc.edge.created_at,
                )
            )
        return candidates

    def _fill_air_slice_generic(
        self,
        *,
        candidates: list[_Candidate],
        slice_cap: int,
        max_tokens: int,
        earth_lines: list[str],
        water_lines: list[str],
        tokenizer: Tokenizer,
    ) -> tuple[list[tuple[_Candidate, str, int, bool]], list[str]]:
        """Incremental O(K) Air slice packing for arbitrary custom Tokenizers."""
        selected: list[tuple[_Candidate, str, int, bool]] = []
        slice_lines: list[str] = []
        if slice_cap <= 0 or not candidates:
            return selected, slice_lines

        header_tokens = tokenizer.count_tokens(AIR_SECTION_HEADER)
        existing_rendered = _render_sections(earth_lines, water_lines)
        other_tokens = tokenizer.count_tokens(existing_rendered) if existing_rendered else 0
        est_slice_tokens = 0

        def _exact_fits(test_line: str) -> bool:
            cand_slice = slice_lines + [test_line]
            if (
                tokenizer.count_tokens(
                    _render_single_section(AIR_SECTION_HEADER, cand_slice)
                )
                > slice_cap
            ):
                return False
            rendered = _render_sections(earth_lines, water_lines, cand_slice)
            return tokenizer.count_tokens(rendered) <= max_tokens

        for cand in candidates:
            overhead = header_tokens if not slice_lines else 0
            conservative_slice = est_slice_tokens + overhead + cand.line_tokens + 1
            conservative_total = (
                conservative_slice + other_tokens + (2 if existing_rendered else 0)
            )
            if conservative_slice <= slice_cap and conservative_total <= max_tokens:
                slice_lines.append(cand.full_line)
                est_slice_tokens += overhead + cand.line_tokens + 1
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            if _exact_fits(cand.full_line):
                slice_lines.append(cand.full_line)
                est_slice_tokens = tokenizer.count_tokens(
                    _render_single_section(AIR_SECTION_HEADER, slice_lines)
                )
                selected.append((cand, cand.content, cand.line_tokens, False))
                continue

            full_content_tokens = tokenizer.count_tokens(cand.content)
            lo = 1
            hi = full_content_tokens - 1
            best_content: str | None = None
            while lo <= hi:
                mid = (lo + hi) // 2
                truncated_content = tokenizer.truncate(cand.content, mid)
                if not truncated_content:
                    lo = mid + 1
                    continue
                if _exact_fits(f"{cand.prefix}{truncated_content}"):
                    best_content = truncated_content
                    lo = mid + 1
                else:
                    hi = mid - 1

            if best_content is not None:
                final_line = f"{cand.prefix}{best_content}"
                slice_lines.append(final_line)
                selected.append(
                    (cand, best_content, tokenizer.count_tokens(final_line), True)
                )
            break

        return selected, slice_lines

    def assemble(
        self,
        conn: sqlite3.Connection,
        *,
        query: str,
        agent_role: ActorRole,
        budget: FireBudgetConfig | None = None,
        tokenizer: Tokenizer | None = None,
        earth_candidate_limit: int = 50,
        water_candidate_limit: int = 50,
        verified_only_air: bool = False,
        include_disputed_air: bool = False,
        include_suppressed: bool = False,
        max_air_hops: int = 2,
        max_edges_per_node: int = 10,
        max_total_air_candidates: int = 30,
    ) -> FireContext:
        """Assemble an ephemeral FireContext strictly on a query_only SQLite connection."""
        # Verify Read-Path Purity invariant at the SQLite connection level.
        query_only = conn.execute("PRAGMA query_only;").fetchone()[0]
        if int(query_only) != 1:
            raise ValidationError(
                "FireAssembler requires a read-only SQLite connection (PRAGMA query_only = ON)"
            )

        active_budget = budget or self.default_budget
        active_tokenizer = tokenizer or self.default_tokenizer
        if earth_candidate_limit <= 0 or water_candidate_limit <= 0:
            raise ValidationError("candidate limits must be > 0")

        fts_query = sanitize_fts5_query(query)
        query_id = f"qry_{uuid.uuid4().hex}"
        now = utc_now_iso()

        if fts_query is None:
            return FireContext(
                query_id=query_id,
                query=query,
                agent_role=agent_role,
                earth_items=(),
                water_items=(),
                air_items=(),
                token_budget=active_budget.max_tokens,
                tokens_used=0,
                tokenizer_id=active_tokenizer.tokenizer_id,
                rendered_text="",
                timestamp=now,
                telemetry_committed=False,
            )

        if include_suppressed:
            earth_cands = self._fetch_earth_candidates(
                conn,
                fts_query,
                earth_candidate_limit,
                active_tokenizer,
                include_suppressed=True,
            )
            water_cands = self._fetch_water_candidates(
                conn,
                fts_query,
                water_candidate_limit,
                active_tokenizer,
                include_suppressed=True,
            )
        else:
            earth_cands = self._fetch_earth_candidates(
                conn,
                fts_query,
                earth_candidate_limit,
                active_tokenizer,
            )
            water_cands = self._fetch_water_candidates(
                conn,
                fts_query,
                water_candidate_limit,
                active_tokenizer,
            )

        max_tokens = active_budget.max_tokens
        earth_base = int(max_tokens * active_budget.earth_ratio)
        water_base = int(max_tokens * active_budget.water_ratio)
        air_enabled = active_budget.air_ratio > 0.0
        air_base = int(max_tokens * active_budget.air_ratio) if air_enabled else 0
        ew_max_tokens = max(0, max_tokens - air_base) if air_enabled else max_tokens

        # Compute O(K) unconstrained demand without joining candidate strings.
        earth_demand = _estimate_section_demand(
            EARTH_SECTION_HEADER, earth_cands, active_tokenizer
        )
        water_demand = _estimate_section_demand(
            WATER_SECTION_HEADER, water_cands, active_tokenizer
        )

        if active_budget.allow_spillover:
            if earth_demand <= earth_base and water_demand > water_base:
                earth_cap = earth_demand
                water_cap = ew_max_tokens
                fill_water_first = False
            elif water_demand <= water_base and earth_demand > earth_base:
                water_cap = water_demand
                earth_cap = ew_max_tokens
                fill_water_first = True
            else:
                earth_cap = earth_base
                water_cap = water_base
                fill_water_first = False
        else:
            earth_cap = earth_base
            water_cap = water_base
            fill_water_first = False

        if isinstance(active_tokenizer, WhitespaceTokenizer):
            if fill_water_first:
                water_selected, water_lines, water_used = self._fill_slice_whitespace(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_tokens=0,
                    tokenizer=active_tokenizer,
                )
                earth_selected, earth_lines, earth_used = self._fill_slice_whitespace(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_tokens=water_used,
                    tokenizer=active_tokenizer,
                )
            else:
                earth_selected, earth_lines, earth_used = self._fill_slice_whitespace(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_tokens=0,
                    tokenizer=active_tokenizer,
                )
                water_selected, water_lines, water_used = self._fill_slice_whitespace(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_tokens=earth_used,
                    tokenizer=active_tokenizer,
                )
        elif isinstance(active_tokenizer, CharApproxTokenizer):
            if fill_water_first:
                water_selected, water_lines, water_chars = self._fill_slice_char_approx(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_chars=0,
                    tokenizer=active_tokenizer,
                )
                earth_selected, earth_lines, _ = self._fill_slice_char_approx(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_chars=water_chars,
                    tokenizer=active_tokenizer,
                )
            else:
                earth_selected, earth_lines, earth_chars = self._fill_slice_char_approx(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_chars=0,
                    tokenizer=active_tokenizer,
                )
                water_selected, water_lines, _ = self._fill_slice_char_approx(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_chars=earth_chars,
                    tokenizer=active_tokenizer,
                )
        else:
            if fill_water_first:
                water_selected, water_lines = self._fill_slice_generic(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_lines=[],
                    is_earth=False,
                    tokenizer=active_tokenizer,
                )
                earth_selected, earth_lines = self._fill_slice_generic(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_lines=water_lines,
                    is_earth=True,
                    tokenizer=active_tokenizer,
                )
            else:
                earth_selected, earth_lines = self._fill_slice_generic(
                    candidates=earth_cands,
                    header=EARTH_SECTION_HEADER,
                    slice_cap=earth_cap,
                    max_tokens=ew_max_tokens,
                    other_lines=[],
                    is_earth=True,
                    tokenizer=active_tokenizer,
                )
                water_selected, water_lines = self._fill_slice_generic(
                    candidates=water_cands,
                    header=WATER_SECTION_HEADER,
                    slice_cap=water_cap,
                    max_tokens=ew_max_tokens,
                    other_lines=earth_lines,
                    is_earth=False,
                    tokenizer=active_tokenizer,
                )

        # Air associative slice (skipped completely when air_ratio == 0.0 for exact v1.1.1 parity).
        air_selected: list[tuple[_Candidate, str, int, bool]] = []
        air_lines: list[str] = []
        if air_enabled:
            # Deterministic seed order: active Earth seeds by Fire rank, then active Water seeds.
            seeds: list[AirSeed] = [
                AirSeed("earth", cand.memory_id) for cand, _, _, _ in earth_selected
            ] + [
                AirSeed("water", cand.memory_id) for cand, _, _, _ in water_selected
            ]
            if seeds:
                air_traversal = self.air_traverser.traverse(
                    conn,
                    seeds=seeds,
                    max_hops=max_air_hops,
                    max_edges_per_node=max_edges_per_node,
                    max_total_air_candidates=max_total_air_candidates,
                    verified_only=verified_only_air,
                    include_disputed_air=include_disputed_air,
                    include_suppressed=include_suppressed,
                )
                air_cands = self._build_air_candidates(air_traversal, active_tokenizer)
                air_cap = max_tokens if active_budget.allow_spillover else air_base
                if isinstance(active_tokenizer, WhitespaceTokenizer):
                    ew_tokens = earth_used + water_used
                    air_selected, air_lines, _ = self._fill_slice_whitespace(
                        candidates=air_cands,
                        header=AIR_SECTION_HEADER,
                        slice_cap=air_cap,
                        max_tokens=max_tokens,
                        other_tokens=ew_tokens,
                        tokenizer=active_tokenizer,
                    )
                elif isinstance(active_tokenizer, CharApproxTokenizer):
                    ew_rendered = _render_sections(earth_lines, water_lines)
                    air_selected, air_lines, _ = self._fill_slice_char_approx(
                        candidates=air_cands,
                        header=AIR_SECTION_HEADER,
                        slice_cap=air_cap,
                        max_tokens=max_tokens,
                        other_chars=len(ew_rendered),
                        tokenizer=active_tokenizer,
                    )
                else:
                    air_selected, air_lines = self._fill_air_slice_generic(
                        candidates=air_cands,
                        slice_cap=air_cap,
                        max_tokens=max_tokens,
                        earth_lines=earth_lines,
                        water_lines=water_lines,
                        tokenizer=active_tokenizer,
                    )

        rendered_text = _render_sections(earth_lines, water_lines, air_lines)
        tokens_used = active_tokenizer.count_tokens(rendered_text)

        # Safety guard for any non-additive custom tokenizer: never exceed max_tokens.
        while tokens_used > max_tokens and (air_selected or water_selected or earth_selected):
            if air_selected:
                air_selected.pop()
                air_lines.pop()
            elif water_selected:
                water_selected.pop()
                water_lines.pop()
            else:
                earth_selected.pop()
                earth_lines.pop()
            rendered_text = _render_sections(earth_lines, water_lines, air_lines)
            tokens_used = active_tokenizer.count_tokens(rendered_text)

        # Build ranked FireItem tuples (unique 1..N retrieval_rank per query_id).
        rank = 1
        earth_items: list[FireItem] = []
        for cand, used_content, item_tokens, is_truncated in earth_selected:
            earth_items.append(
                FireItem(
                    memory_id=cand.memory_id,
                    source_dimension="earth",
                    retrieval_rank=rank,
                    relevance_score=cand.relevance_score,
                    content=used_content,
                    verification_status=cand.verification_status,
                    token_count=item_tokens,
                    topic_key=cand.topic_key,
                    category=cand.category,
                    version=cand.version,
                    logical_memory_id=cand.logical_memory_id,
                    timestamp=cand.timestamp,
                    truncated=is_truncated,
                )
            )
            rank += 1

        water_items: list[FireItem] = []
        for cand, used_content, item_tokens, is_truncated in water_selected:
            water_items.append(
                FireItem(
                    memory_id=cand.memory_id,
                    source_dimension="water",
                    retrieval_rank=rank,
                    relevance_score=cand.relevance_score,
                    content=used_content,
                    verification_status=cand.verification_status,
                    token_count=item_tokens,
                    category=cand.category,
                    operational_tags=cand.operational_tags,
                    source_agent=cand.source_agent,
                    timestamp=cand.timestamp,
                    truncated=is_truncated,
                )
            )
            rank += 1

        air_items: list[FireItem] = []
        for cand, used_content, item_tokens, is_truncated in air_selected:
            air_items.append(
                FireItem(
                    memory_id=cand.memory_id,
                    source_dimension="air",
                    retrieval_rank=rank,
                    relevance_score=cand.relevance_score,
                    content=used_content,
                    verification_status=cand.verification_status,
                    token_count=item_tokens,
                    category=cand.category,
                    timestamp=cand.timestamp,
                    truncated=is_truncated,
                )
            )
            rank += 1

        return FireContext(
            query_id=query_id,
            query=query,
            agent_role=agent_role,
            earth_items=tuple(earth_items),
            water_items=tuple(water_items),
            air_items=tuple(air_items),
            token_budget=max_tokens,
            tokens_used=tokens_used,
            tokenizer_id=active_tokenizer.tokenizer_id,
            rendered_text=rendered_text,
            timestamp=now,
            telemetry_committed=False,
        )
