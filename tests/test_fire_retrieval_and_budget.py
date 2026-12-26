"""Milestone 2 tests: Fire Context Assembler, FTS5 retrieval, token budgets, and purity."""

from __future__ import annotations

from pathlib import Path
import sqlite3

import pytest

from memory5d import (
    ActorRole,
    CharApproxTokenizer,
    EARTH_SECTION_HEADER,
    FireAssembler,
    FireBudgetConfig,
    MemoryRouter,
    OperationalTag,
    Tokenizer,
    ValidationError,
    VerificationStatus,
    WATER_SECTION_HEADER,
    WhitespaceTokenizer,
    sanitize_fts5_query,
)
from memory5d.storage.database import open_connection


def test_tokenizers_protocol_and_truncation_invariants() -> None:
    ws = WhitespaceTokenizer()
    ch = CharApproxTokenizer()

    assert isinstance(ws, Tokenizer)
    assert isinstance(ch, Tokenizer)
    assert ws.tokenizer_id == "whitespace-v1"
    assert ch.tokenizer_id == "char4-v1"

    sample = "alpha beta gamma delta epsilon zeta eta theta"
    assert ws.count_tokens(sample) == 8
    trunc_ws = ws.truncate(sample, 3)
    assert trunc_ws == "alpha beta gamma"
    assert ws.count_tokens(trunc_ws) <= 3
    assert ws.truncate(sample, 0) == ""

    assert ch.count_tokens("12345678") == 2
    assert ch.count_tokens("123456789") == 3
    trunc_ch = ch.truncate(sample, 4)
    assert ch.count_tokens(trunc_ch) <= 4
    assert ch.truncate(sample, 0) == ""


def test_outdated_fact_suppression_zero_bleed_through(router: MemoryRouter) -> None:
    v1 = router.promote_to_earth(
        request_id="req-fire-outdated-v1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="prefs.lang",
        content="Preferred systems language is Python legacy runtime.",
        category="preferences",
        reason="Initial preference",
    )
    v2 = router.supersede_earth(
        request_id="req-fire-outdated-v2",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        supersedes_memory_id=v1.result_id,
        topic_key="prefs.lang",
        content="Preferred systems language is Rust zero-overhead compiler.",
        category="preferences",
        reason="Migrated preference to Rust",
    )

    ctx = router.assemble_fire_context(
        query="prefs.lang Python Rust language",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )

    returned_ids = [item.memory_id for item in ctx.earth_items]
    assert returned_ids == [v2.result_id]
    assert v1.result_id not in returned_ids
    assert "Rust" in ctx.rendered_text
    assert "Python" not in ctx.rendered_text
    assert EARTH_SECTION_HEADER in ctx.rendered_text


def test_soft_deleted_earth_never_appears_in_fire(router: MemoryRouter) -> None:
    active = router.promote_to_earth(
        request_id="req-fire-sd-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="ops.active_rule",
        content="Active deployment checklist for cobalt pipeline.",
        category="ops",
        reason="Verified active rule",
    )
    deleted = router.promote_to_earth(
        request_id="req-fire-sd-2",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="ops.retired_rule",
        content="Retired deployment checklist for cobalt pipeline.",
        category="ops",
        reason="Verified before retirement",
    )
    router.soft_delete_earth(
        request_id="req-fire-sd-3",
        actor_id="human-1",
        actor_role=ActorRole.HUMAN,
        memory_id=deleted.result_id,
        reason="Soft-delete retired checklist",
    )

    ctx = router.assemble_fire_context(
        query="cobalt deployment checklist",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )

    earth_ids = [item.memory_id for item in ctx.earth_items]
    assert earth_ids == [active.result_id]
    assert deleted.result_id not in earth_ids
    assert "Retired deployment checklist" not in ctx.rendered_text


def test_contamination_separation_earth_vs_unverified_water(
    router: MemoryRouter,
) -> None:
    earth_res = router.promote_to_earth(
        request_id="req-fire-sep-e1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="storage.engine",
        content="Canonical storage engine uses SQLite WAL with FULL sync.",
        category="storage",
        reason="Verified core invariant",
    )
    water_res = router.ingest_water(
        request_id="req-fire-sep-w1",
        content="Unverified agent claim: SQLite WAL can disable sync for speed.",
        source_agent="research-1",
        actor_role=ActorRole.RESEARCH,
        topic_key="storage.engine",
        operational_tags=[OperationalTag.UNTESTED, OperationalTag.WORKAROUND],
    )

    ctx = router.assemble_fire_context(
        query="SQLite WAL sync storage",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )

    assert [i.memory_id for i in ctx.earth_items] == [earth_res.result_id]
    assert all(
        i.verification_status is VerificationStatus.VERIFIED for i in ctx.earth_items
    )

    assert [i.memory_id for i in ctx.water_items] == [water_res.result_id]
    assert ctx.water_items[0].verification_status is VerificationStatus.UNVERIFIED
    assert set(ctx.water_items[0].operational_tags) == {"untested", "workaround"}

    # Rendered text clearly separates verified Earth anchors from unverified Water logs
    earth_pos = ctx.rendered_text.index(EARTH_SECTION_HEADER)
    water_pos = ctx.rendered_text.index(WATER_SECTION_HEADER)
    assert earth_pos < water_pos
    earth_section = ctx.rendered_text[earth_pos:water_pos]
    water_section = ctx.rendered_text[water_pos:]
    assert "Canonical storage engine" in earth_section
    assert "Unverified agent claim" not in earth_section
    assert "Unverified agent claim" in water_section
    assert "[unverified |" in water_section


@pytest.mark.parametrize(
    "tokenizer",
    [WhitespaceTokenizer(), CharApproxTokenizer()],
)
def test_strict_token_cap_slicing_and_spillover(
    router: MemoryRouter,
    tokenizer: Tokenizer,
) -> None:
    # Populate large Earth and Water records sharing keyword "telemetry"
    for i in range(4):
        filler = " ".join(f"earthword{i}_{k}" for k in range(45))
        router.promote_to_earth(
            request_id=f"req-budget-e-{tokenizer.tokenizer_id}-{i}",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            topic_key=f"budget.earth.{tokenizer.tokenizer_id}.{i}",
            content=f"Verified telemetry anchor {i}: {filler}",
            category="telemetry",
            reason="Seed budget test",
        )
        wfiller = " ".join(f"waterword{i}_{k}" for k in range(45))
        router.ingest_water(
            request_id=f"req-budget-w-{tokenizer.tokenizer_id}-{i}",
            content=f"Operational telemetry observation {i}: {wfiller}",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            operational_tags=[OperationalTag.CRITICAL],
        )

    tight_budget = FireBudgetConfig(
        max_tokens=120,
        earth_ratio=0.50,
        water_ratio=0.50,
        air_ratio=0.0,
        allow_spillover=True,
    )
    ctx = router.assemble_fire_context(
        query="telemetry",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
        budget=tight_budget,
        tokenizer=tokenizer,
    )

    assert ctx.token_budget == 120
    assert ctx.tokenizer_id == tokenizer.tokenizer_id
    assert ctx.tokens_used <= 120
    assert tokenizer.count_tokens(ctx.rendered_text) == ctx.tokens_used
    assert len(ctx.earth_items) >= 1
    assert len(ctx.water_items) >= 1


def test_budget_spillover_vs_no_spillover_when_one_dimension_empty(
    router: MemoryRouter,
) -> None:
    ws = WhitespaceTokenizer()
    # Populate ONLY Water records for unique term "onlywatertoken" (0 Earth matches)
    for i in range(4):
        body = " ".join(f"obs{i}_{k}" for k in range(30))
        router.ingest_water(
            request_id=f"req-spill-w-{i}",
            content=f"onlywatertoken log {i} {body}",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
            operational_tags=[OperationalTag.OPTIMAL],
        )

    no_spill = router.assemble_fire_context(
        query="onlywatertoken",
        budget=FireBudgetConfig(
            max_tokens=120,
            earth_ratio=0.50,
            water_ratio=0.50,
            allow_spillover=False,
        ),
        tokenizer=ws,
    )
    with_spill = router.assemble_fire_context(
        query="onlywatertoken",
        budget=FireBudgetConfig(
            max_tokens=120,
            earth_ratio=0.50,
            water_ratio=0.50,
            allow_spillover=True,
        ),
        tokenizer=ws,
    )

    assert no_spill.earth_items == ()
    assert with_spill.earth_items == ()
    # Without spillover, Water stays strictly within its 50% slice (<= 60 tokens)
    assert no_spill.tokens_used <= 60
    # With spillover, Water expands into unused Earth budget (> 60 tokens, <= 120)
    assert 60 < with_spill.tokens_used <= 120
    assert len(with_spill.water_items) > len(no_spill.water_items)

    # Now test reverse spillover: ONLY Earth records for unique term "onlyearthtoken"
    for i in range(4):
        body = " ".join(f"anc{i}_{k}" for k in range(30))
        router.promote_to_earth(
            request_id=f"req-spill-e-{i}",
            actor_id="qc-1",
            actor_role=ActorRole.QC_AGENT,
            topic_key=f"spill.earth.{i}",
            content=f"onlyearthtoken anchor {i} {body}",
            category="spill",
            reason="Spillover test",
        )

    earth_no_spill = router.assemble_fire_context(
        query="onlyearthtoken",
        budget=FireBudgetConfig(
            max_tokens=120,
            earth_ratio=0.50,
            water_ratio=0.50,
            allow_spillover=False,
        ),
        tokenizer=ws,
    )
    earth_with_spill = router.assemble_fire_context(
        query="onlyearthtoken",
        budget=FireBudgetConfig(
            max_tokens=120,
            earth_ratio=0.50,
            water_ratio=0.50,
            allow_spillover=True,
        ),
        tokenizer=ws,
    )
    assert earth_no_spill.tokens_used <= 60
    assert 60 < earth_with_spill.tokens_used <= 120


@pytest.mark.parametrize(
    "raw_query",
    [
        "",
        "    ",
        '"""unclosed quote "and" more',
        "prefs:lang:rust-v2",
        "foo* *bar* **",
        "AND OR NOT NEAR",
        "(alpha + beta) - gamma / delta!",
        "*** --- ::: ;;; !!!",
        "don't crash on SQLite's fts5:syntax",
    ],
)
def test_fts5_query_sanitization_never_crashes(
    router: MemoryRouter, raw_query: str
) -> None:
    router.promote_to_earth(
        request_id=f"req-san-{abs(hash(raw_query)) % 1000000}",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="fts5.sanitization",
        content="SQLite FTS5 handles prefs lang rust alpha beta safely.",
        category="search",
        reason="Seed for sanitization check",
    )

    ctx = router.assemble_fire_context(
        query=raw_query,
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )
    assert ctx.tokens_used <= ctx.token_budget
    assert ctx.query == raw_query


def test_sanitize_fts5_query_unit_behavior() -> None:
    assert sanitize_fts5_query("") is None
    assert sanitize_fts5_query("   *** --- ") is None
    assert sanitize_fts5_query("prefs.lang") == '"prefs" OR "lang"'
    assert sanitize_fts5_query("OR NOT *") == '"OR" OR "NOT"'


def test_relational_logging_and_read_path_purity(
    router: MemoryRouter, db_path: Path
) -> None:
    e1 = router.promote_to_earth(
        request_id="req-purity-e1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="purity.anchor",
        content="Read-path purity guarantees zero Earth or Water mutations.",
        category="invariant",
        reason="Seed purity test",
    )
    w1 = router.ingest_water(
        request_id="req-purity-w1",
        content="Observed read-path purity check passing in WAL mode.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
        operational_tags=[OperationalTag.OPTIMAL],
    )

    conn = open_connection(db_path, read_only=True)
    try:
        earth_before = [
            tuple(r)
            for r in conn.execute(
                "SELECT memory_id, content_hash, updated_at, is_deleted, superseded_by FROM earth ORDER BY memory_id"
            ).fetchall()
        ]
        water_before = [
            tuple(r)
            for r in conn.execute(
                "SELECT event_id, content_hash, timestamp, is_deleted, verification_status FROM water ORDER BY event_id"
            ).fetchall()
        ]
    finally:
        conn.close()

    ctx = router.assemble_fire_context(
        query="purity WAL mutations",
        actor_id="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )

    conn = open_connection(db_path, read_only=True)
    try:
        earth_after = [
            tuple(r)
            for r in conn.execute(
                "SELECT memory_id, content_hash, updated_at, is_deleted, superseded_by FROM earth ORDER BY memory_id"
            ).fetchall()
        ]
        water_after = [
            tuple(r)
            for r in conn.execute(
                "SELECT event_id, content_hash, timestamp, is_deleted, verification_status FROM water ORDER BY event_id"
            ).fetchall()
        ]
        # Read-Path Purity: zero changes to earth or water
        assert earth_after == earth_before
        assert water_after == water_before

        # Relational telemetry header in fire_retrieval_log
        log_row = conn.execute(
            "SELECT * FROM fire_retrieval_log WHERE query_id = ?",
            (ctx.query_id,),
        ).fetchone()
        assert log_row is not None
        assert log_row["agent_role"] == ActorRole.DEVELOPER.value
        assert int(log_row["token_budget"]) == ctx.token_budget
        assert int(log_row["tokens_used"]) == ctx.tokens_used
        assert log_row["tokenizer_id"] == ctx.tokenizer_id

        # Relational items in fire_retrieval_items match returned FireContext exactly
        item_rows = conn.execute(
            """
            SELECT memory_id, retrieval_rank, relevance_score, source_dimension
            FROM fire_retrieval_items
            WHERE query_id = ?
            ORDER BY retrieval_rank ASC
            """,
            (ctx.query_id,),
        ).fetchall()
        assert len(item_rows) == len(ctx.all_items) == 2
        assert item_rows[0]["memory_id"] == e1.result_id
        assert item_rows[0]["source_dimension"] == "earth"
        assert int(item_rows[0]["retrieval_rank"]) == 1
        assert item_rows[1]["memory_id"] == w1.result_id
        assert item_rows[1]["source_dimension"] == "water"
        assert int(item_rows[1]["retrieval_rank"]) == 2
    finally:
        conn.close()

    # FireAssembler explicitly rejects non-read-only connections
    rw_conn = open_connection(db_path, read_only=False)
    try:
        assembler = FireAssembler()
        with pytest.raises(ValidationError, match="query_only"):
            assembler.assemble(
                rw_conn,
                query="purity",
                agent_role=ActorRole.DEVELOPER,
            )
    finally:
        rw_conn.close()
