"""SQLite connection factory, atomic schema initializer, integrity check, and safe WAL backup."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from importlib import resources
import os
from pathlib import Path
import sqlite3
import uuid

from memory5d.exceptions import (
    MigrationError,
    StorageError,
    UnsupportedSchemaVersionError,
)
from memory5d.storage.migrations import (
    CURRENT_SCHEMA_VERSION,
    MigrationReport,
    _run_fk_check,
    _run_health_checks,
    migrate_database,
    parse_semver,
    record_fresh_schema_migrations,
    split_sql_statements,
    verify_applied_checksums,
    verify_live_schema,
)


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp with millisecond precision."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def load_schema_sql() -> str:
    """Load the canonical Core v1.1 SQLite DDL from package resources."""
    schema_ref = resources.files("memory5d.storage").joinpath("schema.sql")
    return schema_ref.read_text(encoding="utf-8")


def apply_connection_pragmas(
    conn: sqlite3.Connection,
    *,
    busy_timeout_ms: int = 5000,
    read_only: bool = False,
) -> None:
    """Enforce mandatory PRAGMAs on every opened SQLite connection.

    - Write connections (read_only=False): set busy_timeout first, then WAL mode,
      synchronous=FULL, and foreign_keys=ON.
    - Read-only connections (read_only=True): apply ONLY non-mutating PRAGMAs
      (busy_timeout, foreign_keys=ON, query_only=ON) so true mode=ro connections
      never attempt persistent header/journal mutations.
    """
    cursor = conn.cursor()
    try:
        cursor.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)};")
        if read_only:
            cursor.execute("PRAGMA foreign_keys = ON;")
            cursor.execute("PRAGMA query_only = ON;")
        else:
            cursor.execute("PRAGMA journal_mode = WAL;")
            cursor.execute("PRAGMA synchronous = FULL;")
            cursor.execute("PRAGMA foreign_keys = ON;")
    finally:
        cursor.close()


def open_connection(
    db_path: Path | str,
    *,
    busy_timeout_ms: int = 5000,
    read_only: bool = False,
    check_same_thread: bool = True,
) -> sqlite3.Connection:
    """Open a SQLite connection with explicit transaction control and Core PRAGMAs.

    File-backed read-only connections use SQLite's genuine read-only URI mode
    (``mode=ro``, ``uri=True``) combined with ``PRAGMA query_only = ON``.
    """
    path_str = str(db_path)
    use_uri = False
    connect_target = path_str

    if path_str != ":memory:":
        path_obj = Path(path_str)
        if read_only:
            connect_target = f"{path_obj.resolve().as_uri()}?mode=ro"
            use_uri = True
        else:
            path_obj.parent.mkdir(parents=True, exist_ok=True)

    try:
        conn = sqlite3.connect(
            connect_target,
            timeout=max(busy_timeout_ms / 1000.0, 1.0),
            isolation_level=None,  # Explicit BEGIN IMMEDIATE / EXCLUSIVE / COMMIT / ROLLBACK
            check_same_thread=check_same_thread,
            uri=use_uri,
        )
        conn.row_factory = sqlite3.Row
        apply_connection_pragmas(
            conn,
            busy_timeout_ms=busy_timeout_ms,
            read_only=read_only,
        )
        return conn
    except sqlite3.Error as exc:
        raise StorageError(f"Failed to open SQLite database at {path_str!r}: {exc}") from exc


def check_integrity(conn: sqlite3.Connection) -> tuple[bool, list[str]]:
    """Run SQLite PRAGMA integrity_check and return (is_ok, messages)."""
    try:
        rows = conn.execute("PRAGMA integrity_check;").fetchall()
    except sqlite3.Error as exc:
        raise StorageError(f"PRAGMA integrity_check failed: {exc}") from exc

    messages = [str(row[0]) for row in rows]
    is_ok = len(messages) == 1 and messages[0].lower() == "ok"
    return is_ok, messages


def _get_existing_schema_version(conn: sqlite3.Connection) -> str | None:
    """Return system_meta.schema_version if initialized, or None for a brand-new DB."""
    try:
        tbl = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'system_meta';"
        ).fetchone()
        if tbl is None:
            return None
        row = conn.execute(
            "SELECT value FROM system_meta WHERE key = 'schema_version';"
        ).fetchone()
        if row is None or not str(row[0]).strip():
            raise MigrationError("system_meta table exists but schema_version is missing")
        return str(row[0]).strip()
    except MigrationError:
        raise
    except sqlite3.Error as exc:
        raise StorageError(f"Failed to inspect schema_version: {exc}") from exc


def _resolve_main_db_path(conn: sqlite3.Connection) -> Path | None:
    rows = conn.execute("PRAGMA database_list;").fetchall()
    for row in rows:
        if row[1] == "main" and row[2]:
            return Path(str(row[2]))
    return None


def initialize_database(
    conn: sqlite3.Connection,
    *,
    busy_timeout_ms: int = 5000,
    auto_migrate: bool = True,
    backup_dir: Path | str | None = None,
    _before_fresh_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
) -> MigrationReport:
    """Atomically initialize a fresh 1.1.0 DB or verify/migrate an existing DB safely.

    - Brand-new DB: executes canonical 1.1.0 schema statements, seeds
      ``schema_migrations``, and sets ``last_integrity_check`` inside ONE atomic
      ``BEGIN EXCLUSIVE ... COMMIT`` transaction (full ROLLBACK on any error,
      leaving zero partial tables).
    - Existing DB at 1.1.0: runs ``PRAGMA integrity_check``, ``PRAGMA foreign_key_check``,
      and complete ``schema_migrations`` ledger + checksum verification.
    - Existing DB newer than 1.1.0: fails fast with ``UnsupportedSchemaVersionError``.
    - Existing DB older than 1.1.0: raises ``MigrationError`` if ``auto_migrate=False``;
      otherwise runs the 6-step fail-safe ``migrate_database()`` protocol.
    """
    try:
        existing_version = _get_existing_schema_version(conn)
        target_tuple = parse_semver(CURRENT_SCHEMA_VERSION)

        if existing_version is None:
            apply_connection_pragmas(
                conn, busy_timeout_ms=busy_timeout_ms, read_only=False
            )
            schema_sql = load_schema_sql()
            statements = split_sql_statements(schema_sql)
            now = utc_now_iso()

            conn.execute("BEGIN EXCLUSIVE;")
            try:
                # Re-check inside EXCLUSIVE lock in case another process initialized first
                race_version = _get_existing_schema_version(conn)
                if race_version is None:
                    for stmt in statements:
                        conn.execute(stmt)
                    conn.execute(
                        """
                        INSERT INTO system_meta (key, value, updated_at)
                        VALUES ('last_integrity_check', ?, ?)
                        ON CONFLICT(key) DO UPDATE SET
                            value = excluded.value,
                            updated_at = excluded.updated_at
                        """,
                        (now, now),
                    )
                    record_fresh_schema_migrations(conn, now=now)
                    if _before_fresh_commit_hook is not None:
                        _before_fresh_commit_hook(conn)
                    _run_fk_check(conn, phase="Fresh init pre-commit")
                    verify_applied_checksums(
                        conn, current_version=CURRENT_SCHEMA_VERSION
                    )
                    verify_live_schema(conn, expected_version=CURRENT_SCHEMA_VERSION)
                    conn.execute("COMMIT;")
                else:
                    conn.execute("ROLLBACK;")
                    existing_version = race_version
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise

            if existing_version is None:
                apply_connection_pragmas(
                    conn, busy_timeout_ms=busy_timeout_ms, read_only=False
                )
                _run_health_checks(conn, phase="Fresh init post-commit")
                return MigrationReport(
                    from_version=CURRENT_SCHEMA_VERSION,
                    to_version=CURRENT_SCHEMA_VERSION,
                    applied_versions=(),
                    backup_path=None,
                    already_up_to_date=True,
                    execution_ms=0,
                )

        current_tuple = parse_semver(existing_version)
        if current_tuple > target_tuple:
            raise UnsupportedSchemaVersionError(
                f"Database schema_version {existing_version!r} is newer than supported "
                f"version {CURRENT_SCHEMA_VERSION!r}; silent downgrade is forbidden"
            )

        if current_tuple == target_tuple:
            _run_health_checks(conn, phase="Startup")
            verify_applied_checksums(conn, current_version=existing_version)
            verify_live_schema(conn, expected_version=existing_version)
            return MigrationReport(
                from_version=existing_version,
                to_version=existing_version,
                applied_versions=(),
                backup_path=None,
                already_up_to_date=True,
                execution_ms=0,
            )

        # Older schema version (e.g. 1.0.0 -> 1.1.0)
        if not auto_migrate:
            raise MigrationError(
                f"Database at schema_version {existing_version!r} requires migration "
                f"to {CURRENT_SCHEMA_VERSION!r}, but auto_migrate=False"
            )

        db_path = _resolve_main_db_path(conn)
        if db_path is None:
            raise MigrationError(
                "Automatic migration requires a file-backed SQLite database"
            )
        return migrate_database(
            db_path,
            backup_dir=backup_dir,
            busy_timeout_ms=busy_timeout_ms,
        )
    except (StorageError, MigrationError):
        raise
    except sqlite3.Error as exc:
        raise StorageError(f"Failed to initialize memory5d schema: {exc}") from exc


def backup_database(
    source_db_path: Path | str,
    dest_path: Path | str,
    *,
    busy_timeout_ms: int = 5000,
    pages_per_step: int = 64,
    sleep_between_steps: float = 0.01,
) -> Path:
    """Perform a safe WAL-aware online SQLite backup and verify standalone integrity.

    Uses sqlite3.Connection.backup() instead of raw file copying so active WAL
    writers can commit concurrently without corrupting the backup. Writes into a
    temporary sibling file first, verifies PRAGMA integrity_check, atomically
    replaces dest_path, and re-verifies the final standalone file.
    """
    src_path = Path(source_db_path)
    dst_path = Path(dest_path)
    if str(src_path) == ":memory:":
        raise StorageError("Cannot create file-path WAL backup from an in-memory database")
    if not src_path.exists():
        raise StorageError(f"Source database does not exist: {src_path}")

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    if src_path.resolve() == dst_path.resolve():
        raise StorageError("Backup destination must not be the same file as the source database")

    tmp_path = dst_path.with_name(f".{dst_path.name}.tmp.{uuid.uuid4().hex}")
    src_conn: sqlite3.Connection | None = None
    dst_conn: sqlite3.Connection | None = None

    try:
        # Open a true read-only WAL connection to source so concurrent writers are never blocked.
        src_conn = open_connection(
            src_path,
            busy_timeout_ms=busy_timeout_ms,
            read_only=True,
        )
        # Destination opens in default rollback journal mode so the resulting backup
        # is a self-contained single SQLite file with no WAL sidecar dependency.
        dst_conn = sqlite3.connect(
            str(tmp_path),
            timeout=max(busy_timeout_ms / 1000.0, 1.0),
            isolation_level=None,
        )
        dst_conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)};")
        src_conn.backup(
            dst_conn,
            pages=pages_per_step,
            sleep=sleep_between_steps,
        )
        # Switch backup header out of WAL mode so the resulting file is completely
        # standalone without requiring -wal/-shm sidecars.
        dst_conn.execute("PRAGMA journal_mode = DELETE;")
        is_ok, messages = check_integrity(dst_conn)
        if not is_ok:
            raise StorageError(f"Backup failed PRAGMA integrity_check: {messages}")

        dst_conn.close()
        dst_conn = None
        src_conn.close()
        src_conn = None

        os.replace(tmp_path, dst_path)

        # Standalone verification on the final destination path (true mode=ro).
        verify_conn = open_connection(
            dst_path,
            busy_timeout_ms=busy_timeout_ms,
            read_only=True,
        )
        try:
            is_ok, messages = check_integrity(verify_conn)
            if not is_ok:
                raise StorageError(
                    f"Standalone backup verification failed integrity_check: {messages}"
                )
        finally:
            verify_conn.close()

        return dst_path
    except StorageError:
        raise
    except (sqlite3.Error, OSError) as exc:
        raise StorageError(f"Online WAL backup failed: {exc}") from exc
    finally:
        if dst_conn is not None:
            dst_conn.close()
        if src_conn is not None:
            src_conn.close()
        for leftover in (
            tmp_path,
            Path(f"{tmp_path}-wal"),
            Path(f"{tmp_path}-shm"),
        ):
            if leftover.exists():
                try:
                    leftover.unlink()
                except OSError:
                    pass
