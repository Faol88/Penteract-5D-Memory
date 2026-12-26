"""Penteract v1.1 tests: forward-only Database Migration Layer (1.0.0 -> 1.1.0) & hardening."""

from __future__ import annotations

import hashlib
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import textwrap

import pytest

from memory5d import (
    ActorRole,
    CURRENT_SCHEMA_VERSION,
    MemoryConfig,
    MemoryRouter,
    Migration,
    MigrationError,
    MigrationIntegrityError,
    PostCommitMigrationIntegrityError,
    StorageError,
    UnsupportedSchemaVersionError,
    get_migration_history,
    get_schema_version,
    migrate_database,
    verify_live_schema,
)
from memory5d.storage.database import (
    check_integrity,
    initialize_database,
    open_connection,
)
from memory5d.storage.migrations import (
    BASELINE_1_0_0_MIGRATION,
    FROZEN_V1_0_0_SCHEMA_SHA256,
    MIGRATION_1_0_0_TO_1_1_0,
    MIGRATION_1_1_0_TO_1_2_0,
    MIGRATION_1_2_0_TO_1_3_0,
    MIGRATION_1_3_0_TO_1_3_1,
    _normalize_ddl,
    compute_baseline_checksum,
    compute_migration_checksum,
    parse_semver,
    verify_applied_checksums,
)

FIXTURE_V1_0_0_PATH = Path(__file__).parent / "fixtures" / "schema_v1_0_0.sql"


def _load_frozen_v1_0_0_schema() -> str:
    """Load the static offline copy of the frozen Core v1.0.0 schema.sql."""
    return FIXTURE_V1_0_0_PATH.read_text(encoding="utf-8")


def _build_populated_v1_0_0_db(db_path: Path) -> dict[str, list[tuple[object, ...]]]:
    """Create a genuine Core v1.0.0 database populated across all 9 canonical tables."""
    schema_v1 = _load_frozen_v1_0_0_schema()
    conn = open_connection(db_path, read_only=False)
    try:
        conn.executescript(schema_v1)
        conn.execute("PRAGMA foreign_keys = ON;")

        now = "2026-12-15T12:00:00.000Z"
        conn.execute("BEGIN IMMEDIATE;")

        conn.execute(
            """
            INSERT INTO provenance (
                provenance_id, source_type, origin, agent_id,
                verification_method, verified_at, created_at
            ) VALUES
                ('prov_e1', 'qc_promotion', 'governance', 'qc-1', 'qc_review', ?, ?),
                ('prov_e2', 'qc_supersession', 'governance', 'human-1', 'human_review', ?, ?),
                ('prov_e3', 'qc_promotion', 'governance', 'qc-1', 'qc_review', ?, ?),
                ('prov_w1', 'agent_observation', 'runtime', 'dev-1', NULL, NULL, ?)
            """,
            (now, now, now, now, now, now, now),
        )

        conn.execute(
            """
            INSERT INTO approvals (
                approval_id, actor_id, decision, target_table, target_id, reason, timestamp
            ) VALUES
                ('appr_e1', 'qc-1', 'approved', 'earth', 'mem_v1', 'Initial truth v1', ?),
                ('appr_e2', 'human-1', 'approved', 'earth', 'mem_v2', 'Superseded to v2', ?),
                ('appr_e3', 'qc-1', 'approved', 'earth', 'mem_del', 'Retired draft', ?),
                ('appr_sd', 'human-1', 'approved', 'earth', 'mem_del', 'Soft deleted draft', ?)
            """,
            (now, now, now, now),
        )

        conn.execute(
            """
            INSERT INTO earth (
                memory_id, logical_memory_id, topic_key, content, content_hash,
                category, trust_level, confidence, verification_status, version,
                is_deleted, provenance_id, approval_id, created_at, updated_at, superseded_by
            ) VALUES
                ('mem_v1', 'lmem_lang', 'prefs.lang', 'Legacy language is Python.', 'hash_v1',
                 'prefs', 'verified', 1.0, 'verified', 1, 0, 'prov_e1', 'appr_e1', ?, ?, NULL),
                ('mem_v2', 'lmem_lang', 'prefs.lang', 'Active language is Rust durable runtime.', 'hash_v2',
                 'prefs', 'verified', 1.0, 'verified', 2, 0, 'prov_e2', 'appr_e2', ?, ?, NULL),
                ('mem_del', 'lmem_ret', 'prefs.retired', 'Retired Python draft language.', 'hash_del',
                 'prefs', 'verified', 1.0, 'verified', 1, 1, 'prov_e3', 'appr_e3', ?, ?, NULL)
            """,
            (now, now, now, now, now, now),
        )
        conn.execute(
            "UPDATE earth SET superseded_by = 'mem_v2', updated_at = ? WHERE memory_id = 'mem_v1'",
            (now,),
        )

        conn.execute(
            """
            INSERT INTO water (
                event_id, content, content_hash, verification_status,
                operational_tags, source_agent, task_category, qc_outcome,
                retry_count, session_id, status, provenance_id, is_deleted, timestamp
            ) VALUES (
                'wat_1', 'Unverified claim about Rust build caching workaround.', 'hash_w1',
                'unverified', '["workaround"]', 'dev-1', 'build', NULL,
                1, 'sess-1', 'active', 'prov_w1', 0, ?
            )
            """,
            (now,),
        )

        conn.execute(
            """
            INSERT INTO write_requests (
                request_id, operation_type, actor_id, payload_hash,
                result_table, result_id, response_payload_json, committed_at
            ) VALUES (
                'req-v1-seed', 'promote_to_earth', 'human-1', 'payloadhash_v1',
                'earth', 'mem_v2', '{}', ?
            )
            """,
            (now,),
        )

        conn.execute(
            """
            INSERT INTO audit_events (
                audit_id, actor_id, event_type, target_id, details_json, timestamp
            ) VALUES (
                'aud_v1', 'human-1', 'earth_superseded', 'mem_v2', '{"version":2}', ?
            )
            """,
            (now,),
        )

        conn.execute(
            """
            INSERT INTO fire_retrieval_log (
                query_id, agent_role, token_budget, tokens_used, tokenizer_id, timestamp
            ) VALUES ('qry_v1', 'developer', 2000, 24, 'whitespace-v1', ?)
            """,
            (now,),
        )
        conn.execute(
            """
            INSERT INTO fire_retrieval_items (
                query_id, memory_id, retrieval_rank, relevance_score, source_dimension
            ) VALUES ('qry_v1', 'mem_v2', 1, 1.5, 'earth')
            """
        )

        conn.execute("COMMIT;")

        original_tables = (
            "provenance",
            "approvals",
            "earth",
            "water",
            "write_requests",
            "fire_retrieval_log",
            "fire_retrieval_items",
            "audit_events",
            "system_meta",
        )
        snapshot: dict[str, list[tuple[object, ...]]] = {}
        for tbl in original_tables:
            rows = conn.execute(f"SELECT * FROM {tbl} ORDER BY rowid ASC").fetchall()
            snapshot[tbl] = [tuple(r) for r in rows]
        return snapshot
    finally:
        conn.close()


def _normalize_sql(sql: str | None) -> str:
    if not sql:
        return ""
    return re.sub(r"\s+", " ", sql).strip()


def _schema_signature(db_path: Path) -> dict[str, object]:
    """Extract normalized sqlite_master definitions and PRAGMA table_info for parity checks."""
    conn = open_connection(db_path, read_only=True)
    try:
        master_rows = conn.execute(
            """
            SELECT type, name, tbl_name, sql
            FROM sqlite_master
            WHERE sql IS NOT NULL
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '%_fts_%'
            ORDER BY type ASC, name ASC
            """
        ).fetchall()
        objects = [
            (str(r["type"]), str(r["name"]), str(r["tbl_name"]), _normalize_sql(r["sql"]))
            for r in master_rows
        ]
        table_names = [
            str(r["name"])
            for r in master_rows
            if r["type"] == "table" and not str(r["name"]).endswith("_fts")
        ]
        columns: dict[str, list[tuple[object, ...]]] = {}
        for tbl in table_names:
            cols = conn.execute(f"PRAGMA table_info({tbl});").fetchall()
            columns[tbl] = [tuple(c) for c in cols]

        schema_ver = conn.execute(
            "SELECT value FROM system_meta WHERE key = 'schema_version'"
        ).fetchone()[0]
        mig_rows = [
            (str(r["version"]), str(r["description"]), str(r["checksum"]), str(r["status"]))
            for r in conn.execute(
                "SELECT version, description, checksum, status FROM schema_migrations ORDER BY version ASC"
            ).fetchall()
        ]
        return {
            "objects": objects,
            "columns": columns,
            "schema_version": str(schema_ver),
            "migrations": mig_rows,
        }
    finally:
        conn.close()


# =============================================================================
# Item 10: Static offline v1.0.0 fixture & Git baseline byte-for-byte parity
# =============================================================================
def test_v1_0_0_static_fixture_matches_git_baseline_when_git_present() -> None:
    assert FIXTURE_V1_0_0_PATH.exists()
    raw = FIXTURE_V1_0_0_PATH.read_bytes()
    norm = raw.decode("utf-8").replace("\r\n", "\n").strip()
    assert hashlib.sha256(norm.encode("utf-8")).hexdigest() == FROZEN_V1_0_0_SCHEMA_SHA256

    repo_root = Path(__file__).resolve().parent.parent
    if (repo_root / ".git").exists():
        has_baseline_tag = (
            subprocess.run(
                ["git", "rev-parse", "--verify", "--quiet", "v1.0.0-core-baseline"],
                cwd=str(repo_root),
                capture_output=True,
                check=False,
            ).returncode
            == 0
        )
        if not has_baseline_tag:
            return
        baseline_blob = subprocess.run(
            ["git", "show", "v1.0.0-core-baseline:memory5d/storage/schema.sql"],
            cwd=str(repo_root),
            capture_output=True,
            check=True,
        ).stdout
        # Working-tree file must match LF baseline byte-for-byte (enforced by .gitattributes)
        assert raw == baseline_blob
        # Committed HEAD blob (when present) must also match baseline byte-for-byte
        head_proc = subprocess.run(
            ["git", "show", "HEAD:tests/fixtures/schema_v1_0_0.sql"],
            cwd=str(repo_root),
            capture_output=True,
            check=False,
        )
        if head_proc.returncode == 0:
            assert head_proc.stdout == baseline_blob


# =============================================================================
# Core 1.0.0 -> 1.1.0 migration, backup, FTS5, triggers & fresh-vs-migrated parity
# =============================================================================
def test_real_v1_0_0_fixture_migration_preserves_data_fts_and_backup(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "legacy_v1_0_0.db"
    pre_snapshot = _build_populated_v1_0_0_db(db_path)

    assert get_schema_version(db_path) == "1.0.0"
    assert get_migration_history(db_path) == []

    report = migrate_database(db_path)
    assert report.from_version == "1.0.0"
    assert report.to_version == CURRENT_SCHEMA_VERSION
    assert report.applied_versions == ("1.1.0", "1.2.0", "1.3.0", "1.3.1")
    assert report.already_up_to_date is False
    assert report.backup_path is not None
    assert report.backup_path.exists()
    assert f"{db_path.name}.pre_v{CURRENT_SCHEMA_VERSION}_" in report.backup_path.name
    assert report.backup_path.name.endswith(".bak")

    # Pre-migration backup opens cleanly standalone at 1.0.0 and passes integrity_check
    bak_conn = open_connection(report.backup_path, read_only=True)
    try:
        is_ok, msgs = check_integrity(bak_conn)
        assert is_ok is True
        assert msgs == ["ok"]
        bak_ver = bak_conn.execute(
            "SELECT value FROM system_meta WHERE key = 'schema_version'"
        ).fetchone()[0]
        assert bak_ver == "1.0.0"
    finally:
        bak_conn.close()

    # Verify 100% of original rows preserved verbatim across all 8 data tables
    conn = open_connection(db_path, read_only=True)
    try:
        for tbl in (
            "provenance",
            "approvals",
            "earth",
            "water",
            "write_requests",
            "fire_retrieval_log",
            "fire_retrieval_items",
            "audit_events",
        ):
            post_rows = [
                tuple(r)
                for r in conn.execute(f"SELECT * FROM {tbl} ORDER BY rowid ASC").fetchall()
            ]
            assert post_rows == pre_snapshot[tbl], f"Data mismatch in {tbl}"
    finally:
        conn.close()

    assert get_schema_version(db_path) == CURRENT_SCHEMA_VERSION
    history = get_migration_history(db_path)
    assert [h.version for h in history] == ["1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.3.1"]
    assert history[0].checksum == BASELINE_1_0_0_MIGRATION.checksum
    assert history[1].checksum == MIGRATION_1_0_0_TO_1_1_0.checksum
    assert history[2].checksum == MIGRATION_1_1_0_TO_1_2_0.checksum
    assert history[3].checksum == MIGRATION_1_2_0_TO_1_3_0.checksum
    assert history[4].checksum == MIGRATION_1_3_0_TO_1_3_1.checksum
    assert all(h.status == "applied" for h in history)

    # Verify FTS5 search and Fire context assembly work seamlessly post-migration
    with MemoryRouter(MemoryConfig(db_path=db_path)) as router:
        ctx = router.assemble_fire_context(
            query="prefs.lang Python Rust language caching",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        assert [i.memory_id for i in ctx.earth_items] == ["mem_v2"]
        assert "Python" not in ctx.rendered_text
        assert [i.memory_id for i in ctx.water_items] == ["wat_1"]

    # Verify both original immutability triggers and new schema_migrations triggers fire
    rw = open_connection(db_path, read_only=False)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            rw.execute("DELETE FROM earth WHERE memory_id = 'mem_v2'")
        with pytest.raises(sqlite3.IntegrityError):
            rw.execute("UPDATE earth SET content = 'tampered' WHERE memory_id = 'mem_v2'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            rw.execute("UPDATE schema_migrations SET description = 'tampered' WHERE version = '1.1.0'")
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            rw.execute("DELETE FROM schema_migrations WHERE version = '1.1.0'")
    finally:
        rw.close()


def test_fresh_vs_migrated_schema_exact_parity(tmp_path: Path) -> None:
    fresh_db = tmp_path / "fresh_v1_1_0.db"
    migrated_db = tmp_path / "migrated_v1_1_0.db"

    with MemoryRouter(MemoryConfig(db_path=fresh_db)):
        pass

    _build_populated_v1_0_0_db(migrated_db)
    with MemoryRouter(MemoryConfig(db_path=migrated_db)) as router:
        assert router.last_migration_report is not None
        assert router.last_migration_report.from_version == "1.0.0"
        assert router.last_migration_report.to_version == CURRENT_SCHEMA_VERSION
        assert router.last_migration_report.already_up_to_date is False

    assert _schema_signature(fresh_db) == _schema_signature(migrated_db)


# =============================================================================
# Item 1: Ledger completeness (missing table, missing rows, description, status, unknown)
# =============================================================================
def _mutate_schema_migrations_raw(db_path: Path, sql_statements: list[str]) -> None:
    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        for stmt in sql_statements:
            conn.execute(stmt)
        conn.execute("COMMIT;")
    finally:
        conn.close()


def test_ledger_completeness_rejects_missing_table_on_1_1_0(tmp_path: Path) -> None:
    db_path = tmp_path / "missing_ledger_table.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(db_path, ["DROP TABLE schema_migrations;"])

    with pytest.raises(MigrationIntegrityError, match="schema_migrations ledger is missing"):
        migrate_database(db_path)
    with pytest.raises(MigrationIntegrityError, match="schema_migrations ledger is missing"):
        MemoryRouter(MemoryConfig(db_path=db_path))


def test_ledger_completeness_rejects_missing_baseline_and_1_1_0_rows(
    tmp_path: Path,
) -> None:
    # Missing 1.0.0 baseline row
    db_no_base = tmp_path / "missing_1_0_0_row.db"
    with MemoryRouter(MemoryConfig(db_path=db_no_base)):
        pass
    _mutate_schema_migrations_raw(
        db_no_base,
        [
            "DROP TRIGGER trg_schema_migrations_no_delete;",
            "DELETE FROM schema_migrations WHERE version = '1.0.0';",
        ],
    )
    with pytest.raises(MigrationIntegrityError, match="missing required version.*1.0.0"):
        MemoryRouter(MemoryConfig(db_path=db_no_base))

    # Missing 1.1.0 migration row
    db_no_110 = tmp_path / "missing_1_1_0_row.db"
    with MemoryRouter(MemoryConfig(db_path=db_no_110)):
        pass
    _mutate_schema_migrations_raw(
        db_no_110,
        [
            "DROP TRIGGER trg_schema_migrations_no_delete;",
            "DELETE FROM schema_migrations WHERE version = '1.1.0';",
        ],
    )
    with pytest.raises(MigrationIntegrityError, match="missing required version.*1.1.0"):
        MemoryRouter(MemoryConfig(db_path=db_no_110))


def test_ledger_completeness_rejects_altered_description_invalid_status_and_unknown_version(
    tmp_path: Path,
) -> None:
    # Altered description
    db_desc = tmp_path / "altered_desc.db"
    with MemoryRouter(MemoryConfig(db_path=db_desc)):
        pass
    _mutate_schema_migrations_raw(
        db_desc,
        [
            "DROP TRIGGER trg_schema_migrations_no_update;",
            "UPDATE schema_migrations SET description = 'Tampered description' WHERE version = '1.1.0';",
        ],
    )
    with pytest.raises(MigrationIntegrityError, match="description mismatch"):
        MemoryRouter(MemoryConfig(db_path=db_desc))

    # Unknown extra version
    db_extra = tmp_path / "unknown_ver.db"
    with MemoryRouter(MemoryConfig(db_path=db_extra)):
        pass
    _mutate_schema_migrations_raw(
        db_extra,
        [
            """
            INSERT INTO schema_migrations (
                version, description, checksum, applied_at, execution_ms, status
            ) VALUES ('1.0.5', 'Rogue migration', 'abc', '2026-12-16T00:00:00Z', 0, 'applied')
            """,
        ],
    )
    with pytest.raises(MigrationIntegrityError, match="Unknown applied migration version"):
        MemoryRouter(MemoryConfig(db_path=db_extra))

    # Invalid status (simulate bypassed table without CHECK constraint)
    db_status = tmp_path / "invalid_status.db"
    with MemoryRouter(MemoryConfig(db_path=db_status)):
        pass
    _mutate_schema_migrations_raw(
        db_status,
        [
            "DROP TABLE schema_migrations;",
            """
            CREATE TABLE schema_migrations (
                version TEXT PRIMARY KEY,
                description TEXT NOT NULL,
                checksum TEXT NOT NULL,
                applied_at TEXT NOT NULL,
                execution_ms INTEGER NOT NULL,
                status TEXT NOT NULL
            )
            """,
            f"""
            INSERT INTO schema_migrations VALUES
                ('1.0.0', '{BASELINE_1_0_0_MIGRATION.description}', '{BASELINE_1_0_0_MIGRATION.checksum}', '2026-12-16T00:00:00Z', 0, 'applied'),
                ('1.1.0', '{MIGRATION_1_0_0_TO_1_1_0.description}', '{MIGRATION_1_0_0_TO_1_1_0.checksum}', '2026-12-16T00:00:00Z', 0, 'pending')
            """,
        ],
    )
    with pytest.raises(MigrationIntegrityError, match="Invalid migration status"):
        MemoryRouter(MemoryConfig(db_path=db_status))


# =============================================================================
# Item 2 & Item 3: Canonical baseline checksum & Python step callable in checksum
# =============================================================================
def test_canonical_baseline_checksum_determinism_and_sensitivity() -> None:
    c1 = compute_baseline_checksum()
    c2 = compute_baseline_checksum()
    assert c1 == c2 == BASELINE_1_0_0_MIGRATION.checksum
    assert len(c1) == 64

    # Altering frozen schema SHA-256 or baseline description changes checksum
    assert compute_baseline_checksum(schema_sha256="0" * 64) != c1
    assert compute_baseline_checksum(description="Modified baseline") != c1


def test_python_step_callable_included_in_migration_checksum() -> None:
    def step_v1(conn: sqlite3.Connection) -> None:
        conn.execute("SELECT 1;")

    def step_v2(conn: sqlite3.Connection) -> None:
        conn.execute("SELECT 2;")

    m_no_step = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
    )
    m_step_1 = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
        step=step_v1,
    )
    m_step_1_repeat = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
        step=step_v1,
    )
    m_step_2 = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
        step=step_v2,
    )
    m_sig_a = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
        step=step_v1,
        step_signature="v1.2.0:backfill:a",
    )
    m_sig_b = Migration(
        version="1.2.0",
        from_version="1.1.0",
        description="Data step test",
        sql="SELECT 1;",
        step=step_v1,
        step_signature="v1.2.0:backfill:b",
    )

    assert m_step_1.checksum == m_step_1_repeat.checksum
    assert m_no_step.checksum != m_step_1.checksum
    assert m_step_1.checksum != m_step_2.checksum
    assert m_sig_a.checksum != m_sig_b.checksum


# =============================================================================
# Item 4: Backup & concurrency watermark safety + bounded retry + multiprocess
# =============================================================================
def test_backup_watermark_retry_captures_concurrent_write_window(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "watermark_retry_v1_0_0.db"
    backup_dir = tmp_path / "baks"
    _build_populated_v1_0_0_db(db_path)

    hook_calls = 0

    def _inject_single_concurrent_write(_bak_path: Path) -> None:
        nonlocal hook_calls
        hook_calls += 1
        if hook_calls == 1:
            # Commit a concurrent write from another connection right between backup and BEGIN EXCLUSIVE
            other = open_connection(db_path, read_only=False)
            try:
                now = "2026-12-16T01:00:00.000Z"
                other.execute("BEGIN IMMEDIATE;")
                other.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id, created_at
                    ) VALUES ('prov_race', 'concurrent', 'writer', 'dev-race', ?)
                    """,
                    (now,),
                )
                other.execute(
                    """
                    INSERT INTO water (
                        event_id, content, content_hash, verification_status,
                        operational_tags, source_agent, provenance_id, is_deleted, timestamp
                    ) VALUES (
                        'wat_race_commit', 'Committed right between backup and exclusive lock.',
                        'hash_race', 'unverified', '[]', 'dev-race', 'prov_race', 0, ?
                    )
                    """,
                    (now,),
                )
                other.execute("COMMIT;")
            finally:
                other.close()

    report = migrate_database(
        db_path,
        backup_dir=backup_dir,
        max_backup_attempts=3,
        _after_backup_hook=_inject_single_concurrent_write,
    )

    assert hook_calls == 2  # Attempt 1 detected data_version drift, retried, Attempt 2 succeeded
    assert report.to_version == CURRENT_SCHEMA_VERSION
    assert report.backup_path is not None and report.backup_path.exists()

    # Stale attempt-1 backup was cleaned up; only the consistent final backup remains
    baks = list(backup_dir.glob("*.bak"))
    assert len(baks) == 1
    assert baks[0] == report.backup_path

    # Resulting backup MUST contain the concurrent write committed before BEGIN EXCLUSIVE!
    bak_conn = open_connection(report.backup_path, read_only=True)
    try:
        assert (
            bak_conn.execute(
                "SELECT COUNT(*) FROM water WHERE event_id = 'wat_race_commit'"
            ).fetchone()[0]
            == 1
        )
    finally:
        bak_conn.close()


def test_backup_watermark_exhausted_aborts_without_stale_backup(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "watermark_exhausted.db"
    backup_dir = tmp_path / "baks"
    _build_populated_v1_0_0_db(db_path)

    counter = 0

    def _always_write(_bak_path: Path) -> None:
        nonlocal counter
        counter += 1
        other = open_connection(db_path, read_only=False)
        try:
            other.execute("BEGIN IMMEDIATE;")
            other.execute(
                """
                INSERT INTO audit_events (
                    audit_id, actor_id, event_type, target_id, details_json, timestamp
                ) VALUES (?, 'dev-race', 'race_ping', NULL, '{}', '2026-12-16T01:00:00Z')
                """,
                (f"aud_race_{counter}",),
            )
            other.execute("COMMIT;")
        finally:
            other.close()

    with pytest.raises(MigrationError, match="Concurrent writes invalidated"):
        migrate_database(
            db_path,
            backup_dir=backup_dir,
            max_backup_attempts=3,
            _after_backup_hook=_always_write,
        )

    assert counter == 3
    assert get_schema_version(db_path) == "1.0.0"
    assert list(backup_dir.glob("*.bak")) == []


def test_multiprocess_concurrent_writer_during_migration_consistency(
    tmp_path: Path,
) -> None:
    """Spawn a real child process committing writes while migrate_database() runs."""
    db_path = tmp_path / "mp_migration_race.db"
    backup_dir = tmp_path / "mp_baks"
    _build_populated_v1_0_0_db(db_path)

    writer_script = tmp_path / "mp_race_writer.py"
    writer_script.write_text(
        textwrap.dedent(
            """
            from pathlib import Path
            import sys
            import time
            from memory5d.storage.database import open_connection

            db_path = Path(sys.argv[1])
            conn = open_connection(db_path, busy_timeout_ms=5000, read_only=False)
            try:
                for i in range(5):
                    conn.execute("BEGIN IMMEDIATE;")
                    conn.execute(
                        "INSERT INTO audit_events (audit_id, actor_id, event_type, target_id, details_json, timestamp) "
                        "VALUES (?, 'mp-writer', 'mp_event', NULL, '{}', '2026-12-16T01:00:00Z')",
                        (f"aud_mp_{i}",),
                    )
                    conn.execute("COMMIT;")
                    time.sleep(0.01)
            finally:
                conn.close()
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )

    proc = subprocess.Popen(
        [sys.executable, str(writer_script), str(db_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        try:
            report = migrate_database(
                db_path,
                backup_dir=backup_dir,
                max_backup_attempts=10,
            )
            migrated = True
        except MigrationError:
            migrated = False
            report = None
        stdout, stderr = proc.communicate(timeout=30)
        assert proc.returncode == 0, stderr or stdout
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    # DB must always pass integrity_check & foreign_key_check
    conn = open_connection(db_path, read_only=True)
    try:
        ok, msgs = check_integrity(conn)
        assert ok is True and msgs == ["ok"]
        assert conn.execute("PRAGMA foreign_key_check;").fetchall() == []
        if migrated and report is not None and report.backup_path is not None:
            bak = open_connection(report.backup_path, read_only=True)
            try:
                bok, _ = check_integrity(bak)
                assert bok is True
                assert bak.execute("PRAGMA foreign_key_check;").fetchall() == []
            finally:
                bak.close()
    finally:
        conn.close()


# =============================================================================
# Item 5: Pre-COMMIT rollback vs. Post-COMMIT failure semantics
# =============================================================================
def test_mid_migration_failure_rolls_back_atomically_and_preserves_backup(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "rollback_v1_0_0.db"
    _build_populated_v1_0_0_db(db_path)
    backup_dir = tmp_path / "migration_backups"

    def _boom(conn: sqlite3.Connection) -> None:
        conn.execute("CREATE TABLE temp_partial_step (id INTEGER PRIMARY KEY);")
        raise RuntimeError("simulated mid-migration crash after partial DDL")

    failing_migration = Migration(
        version="1.1.0",
        from_version="1.0.0",
        description="Failing test migration",
        sql="CREATE TABLE temp_before_step (id INTEGER PRIMARY KEY);",
        step=_boom,
    )

    with pytest.raises(MigrationError, match="simulated mid-migration crash"):
        migrate_database(
            db_path,
            migrations=(failing_migration,),
            target_version="1.1.0",
            backup_dir=backup_dir,
        )

    assert get_schema_version(db_path) == "1.0.0"
    conn = open_connection(db_path, read_only=True)
    try:
        is_ok, msgs = check_integrity(conn)
        assert is_ok is True
        assert msgs == ["ok"]
        assert conn.execute("PRAGMA foreign_key_check;").fetchall() == []
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        assert "temp_before_step" not in tables
        assert "temp_partial_step" not in tables
        assert "schema_migrations" not in tables
    finally:
        conn.close()

    backups = list(backup_dir.glob("*.bak"))
    assert len(backups) == 1
    bconn = open_connection(backups[0], read_only=True)
    try:
        ok, _ = check_integrity(bconn)
        assert ok is True
    finally:
        bconn.close()

    # Genuine migration succeeds cleanly after recovery
    ok_report = migrate_database(db_path, backup_dir=backup_dir)
    assert ok_report.to_version == CURRENT_SCHEMA_VERSION
    assert get_schema_version(db_path) == CURRENT_SCHEMA_VERSION


def test_post_commit_verification_failure_raises_post_commit_error_with_backup(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "post_commit_fail.db"
    backup_dir = tmp_path / "post_commit_baks"
    _build_populated_v1_0_0_db(db_path)

    def _simulate_post_commit_failure(_conn: sqlite3.Connection) -> None:
        raise MigrationIntegrityError("simulated post-COMMIT verification failure")

    with pytest.raises(PostCommitMigrationIntegrityError) as exc_info:
        migrate_database(
            db_path,
            backup_dir=backup_dir,
            _post_commit_hook=_simulate_post_commit_failure,
        )

    err = exc_info.value
    assert err.committed is True
    assert err.backup_path is not None
    assert err.backup_path.exists()
    msg = str(err)
    assert "ALREADY COMMITTED" in msg
    assert "manual recovery" in msg.lower()
    assert "rolled back" not in msg.lower()

    # Pre-migration backup is intact and still at 1.0.0 for manual recovery
    bconn = open_connection(err.backup_path, read_only=True)
    try:
        ok, _ = check_integrity(bconn)
        assert ok is True
        assert (
            bconn.execute("SELECT value FROM system_meta WHERE key = 'schema_version'").fetchone()[0]
            == "1.0.0"
        )
    finally:
        bconn.close()


# =============================================================================
# Item 6: True read-only connections (mode=ro, uri=True)
# =============================================================================
def test_true_readonly_mode_ro_rejects_dml_ddl_pragmas_and_never_migrates(
    tmp_path: Path,
) -> None:
    # Non-existent DB fails closed without creating a file on disk
    missing_db = tmp_path / "does_not_exist.db"
    with pytest.raises(StorageError):
        open_connection(missing_db, read_only=True)
    assert not missing_db.exists()

    # Existing 1.0.0 DB opened read-only rejects DML, DDL, persistent PRAGMAs, and never migrates
    db_path = tmp_path / "readonly_v1_0_0.db"
    _build_populated_v1_0_0_db(db_path)

    ro = open_connection(db_path, read_only=True)
    try:
        assert int(ro.execute("PRAGMA query_only;").fetchone()[0]) == 1
        assert int(ro.execute("PRAGMA foreign_keys;").fetchone()[0]) == 1
        assert (
            ro.execute("SELECT value FROM system_meta WHERE key = 'schema_version'").fetchone()[0]
            == "1.0.0"
        )
        # Reject DML
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("INSERT INTO system_meta VALUES ('k', 'v', '2026-01-01T00:00:00Z');")
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("UPDATE system_meta SET value = 'hacked' WHERE key = 'schema_version';")
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("DELETE FROM system_meta WHERE key = 'schema_version';")
        # Reject DDL
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("CREATE TABLE ro_illegal (id INTEGER);")
        # Reject persistent PRAGMA mutation
        with pytest.raises(sqlite3.OperationalError):
            ro.execute("PRAGMA journal_mode = DELETE;")
    finally:
        ro.close()

    # Never triggered migration or backup
    assert get_schema_version(db_path) == "1.0.0"
    assert list(tmp_path.glob("*.bak")) == []


# =============================================================================
# Item 7: Startup integrity consistency on existing 1.1.0 DB (FK check on open)
# =============================================================================
def test_startup_rejects_existing_1_1_0_db_with_fk_violation(tmp_path: Path) -> None:
    db_path = tmp_path / "startup_fk_corrupt_1_1_0.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    raw = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        raw.execute("PRAGMA foreign_keys = OFF;")
        raw.execute(
            """
            INSERT INTO water (
                event_id, content, content_hash, verification_status,
                operational_tags, source_agent, provenance_id, is_deleted, timestamp
            ) VALUES (
                'wat_orphan_110', 'orphan', 'h', 'unverified', '[]', 'dev-1',
                'prov_missing_110', 0, '2026-12-16T01:00:00Z'
            )
            """
        )
    finally:
        raw.close()

    with pytest.raises(MigrationIntegrityError, match="Startup.*foreign_key_check"):
        MemoryRouter(MemoryConfig(db_path=db_path))


# =============================================================================
# Item 8: Atomic fresh initialization safety (zero partial tables on mid-init crash)
# =============================================================================
def test_atomic_fresh_init_rolls_back_zero_partial_tables(tmp_path: Path) -> None:
    db_path = tmp_path / "atomic_fresh_init.db"
    conn = open_connection(db_path, read_only=False)
    try:
        def _crash_mid_init(_c: sqlite3.Connection) -> None:
            raise RuntimeError("simulated mid-fresh-init failure before COMMIT")

        with pytest.raises(RuntimeError, match="simulated mid-fresh-init failure"):
            initialize_database(conn, _before_fresh_commit_hook=_crash_mid_init)

        # Must have ZERO partial tables, indexes, or triggers left behind!
        objects = conn.execute(
            "SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ).fetchall()
        assert objects == []
    finally:
        conn.close()

    # Subsequent clean open initializes completely to 1.1.0
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass
    assert get_schema_version(db_path) == CURRENT_SCHEMA_VERSION


# =============================================================================
# Existing tamper, downgrade, idempotency, auto_migrate=False & pre-flight tests
# =============================================================================
def test_checksum_tamper_detection_blocks_startup(tmp_path: Path) -> None:
    db_path = tmp_path / "tampered_checksum.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(
        db_path,
        [
            "DROP TRIGGER trg_schema_migrations_no_update;",
            "UPDATE schema_migrations SET checksum = 'deadbeef_tampered' WHERE version = '1.1.0';",
            """
            CREATE TRIGGER trg_schema_migrations_no_update
            BEFORE UPDATE ON schema_migrations
            BEGIN
                SELECT RAISE(ABORT, 'schema_migrations is an append-only ledger and cannot be updated');
            END;
            """,
        ],
    )

    with pytest.raises(MigrationIntegrityError, match="checksum mismatch"):
        migrate_database(db_path)

    with pytest.raises(MigrationIntegrityError, match="checksum mismatch"):
        MemoryRouter(MemoryConfig(db_path=db_path))

    clean_db = tmp_path / "clean_v1_1_0.db"
    with MemoryRouter(MemoryConfig(db_path=clean_db)):
        pass

    altered_mig = Migration(
        version="1.1.0",
        from_version="1.0.0",
        description="Altered description changes checksum",
        sql=MIGRATION_1_0_0_TO_1_1_0.sql,
    )
    with pytest.raises(MigrationIntegrityError, match="checksum mismatch"):
        migrate_database(clean_db, migrations=(altered_mig, MIGRATION_1_1_0_TO_1_2_0, MIGRATION_1_2_0_TO_1_3_0, MIGRATION_1_3_0_TO_1_3_1))


def test_downgrade_protection_rejects_newer_schema_without_modifying_db(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "future_v1_9_0.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    conn = open_connection(db_path, read_only=False)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        conn.execute(
            "UPDATE system_meta SET value = '1.9.0' WHERE key = 'schema_version';"
        )
        conn.execute("COMMIT;")
    finally:
        conn.close()

    with pytest.raises(UnsupportedSchemaVersionError):
        migrate_database(db_path)

    with pytest.raises(UnsupportedSchemaVersionError):
        MemoryRouter(MemoryConfig(db_path=db_path))

    assert get_schema_version(db_path) == "1.9.0"
    assert list(tmp_path.glob("*.bak")) == []


def test_idempotent_rerun_auto_migrate_false_and_readonly_safety(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "idempotent_v1_0_0.db"
    _build_populated_v1_0_0_db(db_path)

    # auto_migrate=False raises MigrationError without altering DB or creating backup
    with pytest.raises(MigrationError, match="auto_migrate=False"):
        MemoryRouter(MemoryConfig(db_path=db_path, auto_migrate=False))
    assert get_schema_version(db_path) == "1.0.0"
    assert list(tmp_path.glob("*.bak")) == []

    # First migrate_database() upgrades 1.0.0 -> 1.1.0 -> 1.2.0 with 1 backup
    first = migrate_database(db_path)
    assert first.already_up_to_date is False
    assert first.applied_versions == ("1.1.0", "1.2.0", "1.3.0", "1.3.1")
    assert len(list(tmp_path.glob("*.bak"))) == 1

    # Second migrate_database() is a clean idempotent no-op (no extra backup)
    second = migrate_database(db_path)
    assert second.already_up_to_date is True
    assert second.applied_versions == ()
    assert second.backup_path is None
    assert len(list(tmp_path.glob("*.bak"))) == 1


def test_schema_migrations_ledger_append_only_triggers_on_fresh_db(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "fresh_ledger_triggers.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    conn = open_connection(db_path, read_only=False)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute(
                "UPDATE schema_migrations SET status = 'applied' WHERE version = '1.1.0';"
            )
        with pytest.raises(sqlite3.IntegrityError, match="append-only"):
            conn.execute("DELETE FROM schema_migrations WHERE version = '1.0.0';")
    finally:
        conn.close()


def test_preflight_fk_violation_aborts_before_backup(tmp_path: Path) -> None:
    db_path = tmp_path / "corrupt_fk_v1_0_0.db"
    _build_populated_v1_0_0_db(db_path)

    raw = sqlite3.connect(str(db_path), isolation_level=None)
    try:
        raw.execute("PRAGMA foreign_keys = OFF;")
        raw.execute(
            """
            INSERT INTO water (
                event_id, content, content_hash, verification_status,
                operational_tags, source_agent, provenance_id, is_deleted, timestamp
            ) VALUES (
                'wat_orphan', 'orphan', 'h', 'unverified', '[]', 'dev-1',
                'prov_nonexistent', 0, '2026-12-15T12:00:00.000Z'
            )
            """
        )
    finally:
        raw.close()

    with pytest.raises(MigrationIntegrityError, match="Pre-flight.*foreign_key_check"):
        migrate_database(db_path)

    assert get_schema_version(db_path) == "1.0.0"
    assert list(tmp_path.glob("*.bak")) == []


# =============================================================================
# Final Hardening Item 1: Live Schema Verification (verify_live_schema)
# =============================================================================
@pytest.mark.parametrize(
    "trigger_name",
    ["trg_earth_no_delete", "trg_schema_migrations_no_update"],
)
def test_live_schema_verification_rejects_dropped_immutability_triggers(
    tmp_path: Path,
    trigger_name: str,
) -> None:
    """Dropping an immutability trigger on a 1.1.0 DB must be caught even if ledger is intact."""
    db_path = tmp_path / f"dropped_{trigger_name}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(db_path, [f"DROP TRIGGER {trigger_name};"])

    # Ledger itself is completely intact; verify_live_schema() must catch the missing trigger
    ro = open_connection(db_path, read_only=True)
    try:
        assert len(verify_applied_checksums(ro, current_version=CURRENT_SCHEMA_VERSION)) == 5
        with pytest.raises(MigrationIntegrityError, match=trigger_name):
            verify_live_schema(ro, expected_version=CURRENT_SCHEMA_VERSION)
    finally:
        ro.close()

    with pytest.raises(MigrationIntegrityError, match=trigger_name):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match=trigger_name):
        migrate_database(db_path)


def test_live_schema_verification_rejects_tampered_trigger_definition(
    tmp_path: Path,
) -> None:
    """Replacing an immutability trigger with a weakened body must be caught."""
    db_path = tmp_path / "tampered_trigger_body.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(
        db_path,
        [
            "DROP TRIGGER trg_earth_no_delete;",
            """
            CREATE TRIGGER trg_earth_no_delete
            BEFORE DELETE ON earth
            BEGIN
                SELECT 1;
            END;
            """,
        ],
    )

    with pytest.raises(MigrationIntegrityError, match="trg_earth_no_delete"):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match="trg_earth_no_delete"):
        migrate_database(db_path)


def test_live_schema_verification_rejects_dropped_table_or_index(
    tmp_path: Path,
) -> None:
    """Dropping a required core table or index must be caught with intact ledger."""
    db_missing_table = tmp_path / "dropped_audit_events.db"
    with MemoryRouter(MemoryConfig(db_path=db_missing_table)):
        pass
    _mutate_schema_migrations_raw(db_missing_table, ["DROP TABLE audit_events;"])

    with pytest.raises(MigrationIntegrityError, match="audit_events"):
        MemoryRouter(MemoryConfig(db_path=db_missing_table))
    with pytest.raises(MigrationIntegrityError, match="audit_events"):
        migrate_database(db_missing_table)

    db_missing_index = tmp_path / "dropped_index.db"
    with MemoryRouter(MemoryConfig(db_path=db_missing_index)):
        pass
    _mutate_schema_migrations_raw(db_missing_index, ["DROP INDEX idx_earth_topic_key;"])

    with pytest.raises(MigrationIntegrityError, match="idx_earth_topic_key"):
        MemoryRouter(MemoryConfig(db_path=db_missing_index))
    with pytest.raises(MigrationIntegrityError, match="idx_earth_topic_key"):
        migrate_database(db_missing_index)


def test_live_schema_post_commit_tamper_raises_post_commit_error(
    tmp_path: Path,
) -> None:
    """Trigger dropped after COMMIT is caught by post-commit verify_live_schema()."""
    db_path = tmp_path / "post_commit_trigger_drop.db"
    backup_dir = tmp_path / "post_commit_trigger_baks"
    _build_populated_v1_0_0_db(db_path)

    def _drop_trigger_post_commit(conn: sqlite3.Connection) -> None:
        conn.execute("DROP TRIGGER trg_earth_no_delete;")

    with pytest.raises(PostCommitMigrationIntegrityError, match="trg_earth_no_delete") as exc_info:
        migrate_database(
            db_path,
            backup_dir=backup_dir,
            _post_commit_hook=_drop_trigger_post_commit,
        )

    assert exc_info.value.committed is True
    assert exc_info.value.backup_path is not None
    assert exc_info.value.backup_path.exists()


# =============================================================================
# Final Hardening Item 3: Strict Semantic Version Parsing (parse_semver)
# =============================================================================
@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("0.0.0", (0, 0, 0)),
        ("1.0.0", (1, 0, 0)),
        ("1.10.2", (1, 10, 2)),
        ("12.34.56", (12, 34, 56)),
    ],
)
def test_parse_semver_accepts_strict_valid_versions(
    raw: str, expected: tuple[int, int, int]
) -> None:
    assert parse_semver(raw) == expected


@pytest.mark.parametrize(
    "bad_version",
    [
        "01.0.0",
        "1.01.0",
        "1.0.01",
        "+1.0.0",
        "1.+0.0",
        "1.0.-1",
        "-1.0.0",
        " 1.0.0",
        "1.0.0 ",
        " 1.0.0 ",
        "1.0",
        "1.0.0.0",
        "v1.0.0",
        "1.0.0-alpha",
        "",
        123,
    ],
)
def test_parse_semver_rejects_malformed_versions(bad_version: object) -> None:
    with pytest.raises(MigrationError):
        parse_semver(bad_version)  # type: ignore[arg-type]


# =============================================================================
# Final Hardening Item 4: Consistent Exception Handling on BEGIN EXCLUSIVE
# =============================================================================
def test_begin_exclusive_lock_contention_raises_migration_error_and_cleans_backup(
    tmp_path: Path,
) -> None:
    """Held write lock during BEGIN EXCLUSIVE raises MigrationError with cause and zero orphan .bak."""
    db_path = tmp_path / "exclusive_lock_v1_0_0.db"
    backup_dir = tmp_path / "exclusive_lock_baks"
    _build_populated_v1_0_0_db(db_path)

    blocker = open_connection(db_path, busy_timeout_ms=5000, read_only=False)
    try:
        # Hold a RESERVED write lock so online mode=ro backup succeeds,
        # while BEGIN EXCLUSIVE inside migrate_database() fails with database is locked.
        blocker.execute("BEGIN IMMEDIATE;")

        with pytest.raises(MigrationError, match="EXCLUSIVE lock") as exc_info:
            migrate_database(
                db_path,
                backup_dir=backup_dir,
                busy_timeout_ms=100,
            )

        assert isinstance(exc_info.value.__cause__, sqlite3.OperationalError)
        assert list(backup_dir.glob("*.bak")) == []
        assert get_schema_version(db_path) == "1.0.0"
    finally:
        if blocker.in_transaction:
            blocker.execute("ROLLBACK;")
        blocker.close()

    # After lock release, migration succeeds cleanly
    report = migrate_database(db_path, backup_dir=backup_dir)
    assert report.to_version == CURRENT_SCHEMA_VERSION
    assert report.backup_path is not None and report.backup_path.exists()
    assert get_schema_version(db_path) == CURRENT_SCHEMA_VERSION


# =============================================================================
# Final Schema Integrity Audit: Complete Live Schema Verification
# (FTS5 identity, table column/DDL integrity, index columns/uniqueness/order/WHERE)
# =============================================================================
@pytest.mark.parametrize(
    ("fts_name", "ordinary_columns"),
    [
        ("earth_fts", "memory_id TEXT, topic_key TEXT, category TEXT, content TEXT"),
        ("water_fts", "event_id TEXT, task_category TEXT, operational_tags TEXT, content TEXT"),
    ],
)
def test_live_schema_rejects_ordinary_table_substituted_for_fts5(
    tmp_path: Path,
    fts_name: str,
    ordinary_columns: str,
) -> None:
    """Ordinary SQLite tables substituted for earth_fts/water_fts must be rejected."""
    # 1. Existing 1.1.0 startup & migrate_database() reject substitution
    db_path = tmp_path / f"fake_table_{fts_name}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(
        db_path,
        [
            f"DROP TABLE {fts_name};",
            f"CREATE TABLE {fts_name} ({ordinary_columns});",
        ],
    )

    with pytest.raises(MigrationIntegrityError, match=f"{fts_name}.*FTS5 virtual table"):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match=f"{fts_name}.*FTS5 virtual table"):
        migrate_database(db_path)

    # 2. Pre-COMMIT tampering inside migration rolls back cleanly to 1.0.0
    db_pre = tmp_path / f"pre_commit_fake_{fts_name}.db"
    _build_populated_v1_0_0_db(db_pre)

    def _substitute_fts_pre_commit(conn: sqlite3.Connection) -> None:
        conn.execute(f"DROP TABLE {fts_name};")
        conn.execute(f"CREATE TABLE {fts_name} ({ordinary_columns});")

    bad_mig = Migration(
        version="1.1.0",
        from_version="1.0.0",
        description=MIGRATION_1_0_0_TO_1_1_0.description,
        sql=MIGRATION_1_0_0_TO_1_1_0.sql,
        step=_substitute_fts_pre_commit,
    )
    with pytest.raises(MigrationIntegrityError, match=f"{fts_name}.*FTS5 virtual table"):
        migrate_database(db_pre, migrations=(bad_mig,), target_version="1.1.0")
    assert get_schema_version(db_pre) == "1.0.0"

    # 3. Post-COMMIT tampering raises PostCommitMigrationIntegrityError with intact backup
    db_post = tmp_path / f"post_commit_fake_{fts_name}.db"
    backup_dir = tmp_path / f"post_baks_{fts_name}"
    _build_populated_v1_0_0_db(db_post)

    def _substitute_fts_post_commit(conn: sqlite3.Connection) -> None:
        conn.execute(f"DROP TABLE {fts_name};")
        conn.execute(f"CREATE TABLE {fts_name} ({ordinary_columns});")

    with pytest.raises(
        PostCommitMigrationIntegrityError, match=f"{fts_name}.*FTS5 virtual table"
    ) as exc_info:
        migrate_database(
            db_post,
            backup_dir=backup_dir,
            _post_commit_hook=_substitute_fts_post_commit,
        )
    assert exc_info.value.committed is True
    assert exc_info.value.backup_path is not None and exc_info.value.backup_path.exists()


@pytest.mark.parametrize(
    ("case_id", "fts_name", "altered_ddl"),
    [
        (
            "earth_missing_unindexed",
            "earth_fts",
            "CREATE VIRTUAL TABLE earth_fts USING fts5(memory_id, topic_key, category, content);",
        ),
        (
            "water_missing_column",
            "water_fts",
            "CREATE VIRTUAL TABLE water_fts USING fts5(event_id UNINDEXED, task_category, content);",
        ),
        (
            "earth_altered_tokenizer_option",
            "earth_fts",
            "CREATE VIRTUAL TABLE earth_fts USING fts5(memory_id UNINDEXED, topic_key, category, content, tokenize = 'ascii');",
        ),
    ],
)
def test_live_schema_rejects_altered_fts5_virtual_table_columns_or_options(
    tmp_path: Path,
    case_id: str,
    fts_name: str,
    altered_ddl: str,
) -> None:
    """FTS5 virtual tables recreated with altered columns or options must be rejected."""
    db_path = tmp_path / f"altered_fts5_{case_id}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(
        db_path,
        [f"DROP TABLE {fts_name};", altered_ddl],
    )

    with pytest.raises(MigrationIntegrityError, match=fts_name):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match=fts_name):
        migrate_database(db_path)

    # Also verify post-commit catch
    db_post = tmp_path / f"post_altered_fts5_{case_id}.db"
    backup_dir = tmp_path / f"post_altered_baks_{case_id}"
    _build_populated_v1_0_0_db(db_post)

    def _alter_post_commit(conn: sqlite3.Connection) -> None:
        conn.execute(f"DROP TABLE {fts_name};")
        conn.execute(altered_ddl)

    with pytest.raises(PostCommitMigrationIntegrityError, match=fts_name) as exc_info:
        migrate_database(
            db_post,
            backup_dir=backup_dir,
            _post_commit_hook=_alter_post_commit,
        )
    assert exc_info.value.committed is True
    assert exc_info.value.backup_path is not None and exc_info.value.backup_path.exists()


@pytest.mark.parametrize(
    ("case_id", "table_name", "mutations"),
    [
        (
            "extra_column",
            "audit_events",
            ["ALTER TABLE audit_events ADD COLUMN rogue_extra TEXT;"],
        ),
        (
            "missing_column",
            "audit_events",
            [
                "DROP TABLE audit_events;",
                """
                CREATE TABLE audit_events (
                    audit_id     TEXT PRIMARY KEY,
                    actor_id     TEXT NOT NULL,
                    event_type   TEXT NOT NULL,
                    target_id    TEXT,
                    timestamp    TEXT NOT NULL
                );
                """,
                "CREATE INDEX idx_audit_events_type ON audit_events(event_type);",
                "CREATE INDEX idx_audit_events_target ON audit_events(target_id);",
                """
                CREATE TRIGGER trg_audit_events_no_update
                BEFORE UPDATE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be updated');
                END;
                """,
                """
                CREATE TRIGGER trg_audit_events_no_delete
                BEFORE DELETE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be deleted');
                END;
                """,
            ],
        ),
        (
            "altered_column_type_and_notnull",
            "audit_events",
            [
                "DROP TABLE audit_events;",
                """
                CREATE TABLE audit_events (
                    audit_id     TEXT PRIMARY KEY,
                    actor_id     TEXT NOT NULL,
                    event_type   TEXT NOT NULL,
                    target_id    TEXT,
                    details_json INTEGER,
                    timestamp    TEXT NOT NULL
                );
                """,
                "CREATE INDEX idx_audit_events_type ON audit_events(event_type);",
                "CREATE INDEX idx_audit_events_target ON audit_events(target_id);",
                """
                CREATE TRIGGER trg_audit_events_no_update
                BEFORE UPDATE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be updated');
                END;
                """,
                """
                CREATE TRIGGER trg_audit_events_no_delete
                BEFORE DELETE ON audit_events
                BEGIN
                    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be deleted');
                END;
                """,
            ],
        ),
    ],
)
def test_live_schema_rejects_altered_or_missing_table_columns(
    tmp_path: Path,
    case_id: str,
    table_name: str,
    mutations: list[str],
) -> None:
    """Tables with missing, extra, or altered column definitions must be rejected."""
    db_path = tmp_path / f"altered_table_{case_id}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(db_path, mutations)

    with pytest.raises(MigrationIntegrityError, match=table_name):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match=table_name):
        migrate_database(db_path)

    # Also verify post-commit catch
    db_post = tmp_path / f"post_altered_table_{case_id}.db"
    backup_dir = tmp_path / f"post_altered_table_baks_{case_id}"
    _build_populated_v1_0_0_db(db_post)

    def _alter_table_post_commit(conn: sqlite3.Connection) -> None:
        for stmt in mutations:
            conn.execute(stmt)

    with pytest.raises(PostCommitMigrationIntegrityError, match=table_name) as exc_info:
        migrate_database(
            db_post,
            backup_dir=backup_dir,
            _post_commit_hook=_alter_table_post_commit,
        )
    assert exc_info.value.committed is True
    assert exc_info.value.backup_path is not None and exc_info.value.backup_path.exists()


@pytest.mark.parametrize(
    ("case_id", "index_name", "recreate_sql"),
    [
        (
            "wrong_column",
            "idx_earth_topic_key",
            "CREATE INDEX idx_earth_topic_key ON earth(category);",
        ),
        (
            "wrong_uniqueness",
            "idx_earth_active_lookup",
            "CREATE UNIQUE INDEX idx_earth_active_lookup ON earth(topic_key, superseded_by, is_deleted);",
        ),
        (
            "wrong_sort_direction_desc",
            "idx_earth_topic_key",
            "CREATE INDEX idx_earth_topic_key ON earth(topic_key DESC);",
        ),
        (
            "wrong_column_ordering",
            "idx_earth_active_lookup",
            "CREATE INDEX idx_earth_active_lookup ON earth(is_deleted, superseded_by, topic_key);",
        ),
        (
            "altered_partial_where_clause",
            "idx_earth_topic_key",
            "CREATE INDEX idx_earth_topic_key ON earth(topic_key) WHERE topic_key IS NOT NULL;",
        ),
    ],
)
def test_live_schema_rejects_recreated_index_with_wrong_columns_uniqueness_ordering_or_where(
    tmp_path: Path,
    case_id: str,
    index_name: str,
    recreate_sql: str,
) -> None:
    """Indexes recreated with altered columns, uniqueness, ordering, or WHERE clauses must be rejected."""
    db_path = tmp_path / f"tampered_index_{case_id}.db"
    with MemoryRouter(MemoryConfig(db_path=db_path)):
        pass

    _mutate_schema_migrations_raw(
        db_path,
        [f"DROP INDEX {index_name};", recreate_sql],
    )

    with pytest.raises(MigrationIntegrityError, match=index_name):
        MemoryRouter(MemoryConfig(db_path=db_path))

    with pytest.raises(MigrationIntegrityError, match=index_name):
        migrate_database(db_path)

    # Also verify post-commit catch
    db_post = tmp_path / f"post_tampered_index_{case_id}.db"
    backup_dir = tmp_path / f"post_tampered_index_baks_{case_id}"
    _build_populated_v1_0_0_db(db_post)

    def _alter_index_post_commit(conn: sqlite3.Connection) -> None:
        conn.execute(f"DROP INDEX {index_name};")
        conn.execute(recreate_sql)

    with pytest.raises(PostCommitMigrationIntegrityError, match=index_name) as exc_info:
        migrate_database(
            db_post,
            backup_dir=backup_dir,
            _post_commit_hook=_alter_index_post_commit,
        )
    assert exc_info.value.committed is True
    assert exc_info.value.backup_path is not None and exc_info.value.backup_path.exists()


# =============================================================================
# Final Surgical Fix: Quote-Safe SQL Whitespace Normalization
# =============================================================================
def test_normalize_ddl_preserves_quoted_whitespace_and_collapses_unquoted() -> None:
    """_normalize_ddl collapses unquoted whitespace/comments while preserving quoted literals & identifiers."""
    a = _normalize_ddl("CREATE   TABLE   IF   NOT   EXISTS t (status TEXT CHECK (status != 'not  allowed'));")
    b = _normalize_ddl("CREATE TABLE t (status TEXT CHECK (status != 'not allowed'));")
    assert a != b
    assert "'not  allowed'" in a
    assert "'not allowed'" in b

    # Identical literal with different unquoted formatting/comments normalizes identically
    c1 = _normalize_ddl(
        """
        -- leading comment
        CREATE TABLE IF NOT EXISTS "my  table" (
            `col  1` TEXT CHECK (`col  1` != 'it''s  spaced -- not a comment /* nope */'),
            [col  2] TEXT DEFAULT 'IF NOT EXISTS  literal;' /* trailing block comment */
        );
        """
    )
    c2 = _normalize_ddl(
        'CREATE TABLE "my  table" ( '
        "`col  1` TEXT CHECK (`col  1` != 'it''s  spaced -- not a comment /* nope */'), "
        "[col  2] TEXT DEFAULT 'IF NOT EXISTS  literal;' )"
    )
    assert c1 == c2
    assert '"my  table"' in c1
    assert "`col  1`" in c1
    assert "[col  2]" in c1
    assert "'IF NOT EXISTS  literal;'" in c1

    # Escaped double-quotes and backticks preserve internal spaces verbatim
    d1 = _normalize_ddl('CREATE TABLE "a""  b" (`c``  d` TEXT);')
    d2 = _normalize_ddl('CREATE TABLE "a"" b" (`c`` d` TEXT);')
    assert d1 != d2


def test_live_schema_rejects_string_literal_whitespace_mutation_in_trigger_and_check(
    tmp_path: Path,
) -> None:
    """Altering only internal whitespace inside a trigger RAISE literal or table CHECK literal must be rejected."""
    # 1. Trigger RAISE(ABORT, '...') literal whitespace mutation on trg_schema_migrations_no_update
    db_trg = tmp_path / "trg_literal_space_tamper.db"
    with MemoryRouter(MemoryConfig(db_path=db_trg)):
        pass

    _mutate_schema_migrations_raw(
        db_trg,
        [
            "DROP TRIGGER trg_schema_migrations_no_update;",
            """
            CREATE TRIGGER trg_schema_migrations_no_update
            BEFORE UPDATE ON schema_migrations
            BEGIN
                SELECT RAISE(ABORT, 'schema_migrations  is an append-only ledger and cannot be updated');
            END;
            """,
        ],
    )

    with pytest.raises(MigrationIntegrityError, match="trg_schema_migrations_no_update"):
        MemoryRouter(MemoryConfig(db_path=db_trg))
    with pytest.raises(MigrationIntegrityError, match="trg_schema_migrations_no_update"):
        migrate_database(db_trg)

    # 2. Table CHECK literal whitespace mutation on approvals (PRAGMA table_info stays identical)
    db_chk = tmp_path / "table_check_literal_space_tamper.db"
    with MemoryRouter(MemoryConfig(db_path=db_chk)):
        pass

    _mutate_schema_migrations_raw(
        db_chk,
        [
            "DROP TABLE approvals;",
            """
            CREATE TABLE approvals (
                approval_id  TEXT PRIMARY KEY,
                actor_id     TEXT NOT NULL,
                decision     TEXT NOT NULL CHECK (decision IN ('approved ', 'rejected')),
                target_table TEXT NOT NULL,
                target_id    TEXT NOT NULL,
                reason       TEXT NOT NULL,
                timestamp    TEXT NOT NULL
            );
            """,
            "CREATE INDEX idx_approvals_target ON approvals(target_table, target_id);",
            """
            CREATE TRIGGER trg_approvals_no_update
            BEFORE UPDATE ON approvals
            BEGIN
                SELECT RAISE(ABORT, 'approvals is an append-only ledger and cannot be updated');
            END;
            """,
            """
            CREATE TRIGGER trg_approvals_no_delete
            BEFORE DELETE ON approvals
            BEGIN
                SELECT RAISE(ABORT, 'approvals is an append-only ledger and cannot be deleted');
            END;
            """,
        ],
    )

    with pytest.raises(MigrationIntegrityError, match="approvals"):
        MemoryRouter(MemoryConfig(db_path=db_chk))
    with pytest.raises(MigrationIntegrityError, match="approvals"):
        migrate_database(db_chk)
