"""Serialized single-writer idempotent MemoryRouter and concurrent WAL readers."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import queue
import sqlite3
import threading
from typing import Any, TypeVar
import uuid

from memory5d.config import MemoryConfig
from memory5d.exceptions import (
    FirewallViolationError,
    IdempotencyConflictError,
    ImmutabilityError,
    Memory5DError,
    StorageError,
    ValidationError,
)
from memory5d.models import (
    ActorRole,
    AirEdgeRecord,
    AirEdgeType,
    AuditEvent,
    EarthRecord,
    GovernanceProposalRecord,
    MemorySuppressionRecord,
    OperationalTag,
    ProposalStatus,
    ProposalType,
    TelemetryMode,
    VerificationStatus,
    WaterRecord,
    WriteResult,
)
from memory5d.retrieval import (
    FireAssembler,
    FireBudgetConfig,
    FireContext,
    Tokenizer,
    sanitize_fts5_query,
)
from memory5d.security.access_control import (
    EARTH_WRITE_ROLES,
    assert_disputed_air_read_authority,
    assert_read_authority,
    assert_suppressed_read_authority,
)
from memory5d.security.firewall import (
    MemoryIntegrityFirewall,
    _normalize_verification_status,
    validate_air_dimension,
    validate_air_edge_type,
    validate_non_empty_str,
    validate_optional_str,
    validate_proposal_status,
    validate_proposal_type,
    validate_void_dimension,
)
from memory5d.storage.database import (
    backup_database as _backup_database,
    check_integrity as _check_integrity,
    initialize_database,
    open_connection,
    utc_now_iso,
)
from memory5d.storage.migrations import MigrationReport

T = TypeVar("T")
_STOP_SENTINEL = object()


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _compute_payload_hash(operation_type: str, payload: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"operation_type": operation_type, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return _sha256_text(canonical)


def _row_to_earth(row: sqlite3.Row) -> EarthRecord:
    return EarthRecord(
        memory_id=row["memory_id"],
        logical_memory_id=row["logical_memory_id"],
        topic_key=row["topic_key"],
        content=row["content"],
        content_hash=row["content_hash"],
        category=row["category"],
        trust_level=row["trust_level"],
        confidence=float(row["confidence"]),
        verification_status=VerificationStatus(row["verification_status"]),
        version=int(row["version"]),
        is_deleted=bool(row["is_deleted"]),
        provenance_id=row["provenance_id"],
        approval_id=row["approval_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        superseded_by=row["superseded_by"],
    )


def _row_to_water(row: sqlite3.Row) -> WaterRecord:
    raw_tags = json.loads(row["operational_tags"])
    return WaterRecord(
        event_id=row["event_id"],
        content=row["content"],
        content_hash=row["content_hash"],
        verification_status=VerificationStatus(row["verification_status"]),
        operational_tags=tuple(raw_tags),
        source_agent=row["source_agent"],
        task_category=row["task_category"],
        qc_outcome=row["qc_outcome"],
        retry_count=int(row["retry_count"]),
        session_id=row["session_id"],
        status=row["status"],
        provenance_id=row["provenance_id"],
        is_deleted=bool(row["is_deleted"]),
        timestamp=row["timestamp"],
    )


def _row_to_audit(row: sqlite3.Row) -> AuditEvent:
    return AuditEvent(
        audit_id=row["audit_id"],
        actor_id=row["actor_id"],
        event_type=row["event_type"],
        target_id=row["target_id"],
        details=json.loads(row["details_json"]),
        timestamp=row["timestamp"],
    )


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


def _row_to_suppression(row: sqlite3.Row) -> MemorySuppressionRecord:
    return MemorySuppressionRecord(
        suppression_id=row["suppression_id"],
        earth_id=row["earth_id"],
        water_id=row["water_id"],
        air_edge_id=row["air_edge_id"],
        is_active=bool(row["is_active"]),
        reason=row["reason"],
        actor_id=row["actor_id"],
        provenance_id=row["provenance_id"],
        approval_id=row["approval_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        lifted_at=row["lifted_at"],
        lifted_by=row["lifted_by"],
        lifted_approval_id=row["lifted_approval_id"],
        lifted_reason=row["lifted_reason"],
    )


def _row_to_proposal(row: sqlite3.Row) -> GovernanceProposalRecord:
    return GovernanceProposalRecord(
        proposal_id=row["proposal_id"],
        proposal_type=ProposalType(row["proposal_type"]),
        dedup_hash=row["dedup_hash"],
        topic_key=row["topic_key"],
        target_dimension=row["target_dimension"],
        target_id=row["target_id"],
        evidence_ids=tuple(json.loads(row["evidence_ids_json"])),
        proposed_payload=json.loads(row["proposed_payload_json"]),
        confidence=float(row["confidence"]),
        priority=int(row["priority"]),
        status=ProposalStatus(row["status"]),
        proposer_id=row["proposer_id"],
        proposer_role=ActorRole(row["proposer_role"]),
        provenance_id=row["provenance_id"],
        decision_approval_id=row["decision_approval_id"],
        decision_reason=row["decision_reason"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        decided_at=row["decided_at"],
    )


class MemoryRouter:
    """Single-writer serialized router with idempotent transactions and WAL readers.

    All mutations flow through a dedicated background writer thread owning the
    sole SQLite write connection. Callers receive acknowledgements ONLY after
    SQLite COMMIT completes. Read operations use separate read-only WAL
    connections with PRAGMA query_only = ON (strict Read-Path Purity).
    """

    def __init__(self, config: MemoryConfig) -> None:
        self.config = config
        self.firewall = MemoryIntegrityFirewall()
        self.fire_assembler = FireAssembler()
        self._write_queue: queue.Queue[Any] = queue.Queue(
            maxsize=config.write_queue_maxsize
        )
        self._submit_lock = threading.Lock()
        self._closed = False
        self._ready_event = threading.Event()
        self._startup_error: BaseException | None = None
        self.last_migration_report: MigrationReport | None = None

        # Thread-local pooled query_only read connections, tracked for clean close()
        self._read_local = threading.local()
        self._read_conns_lock = threading.Lock()
        self._read_conns: dict[int, tuple[sqlite3.Connection, threading.Lock]] = {}

        # Explicit Fire telemetry batch/deferred queue state
        self._telemetry_lock = threading.Lock()
        self._telemetry_buffer: list[FireContext] = []
        self._pending_telemetry_futures: list[tuple[Future[int], int]] = []

        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name="memory5d-writer",
            daemon=False,
        )
        self._writer_thread.start()
        self._ready_event.wait()
        if self._startup_error is not None:
            self._closed = True
            self._writer_thread.join(timeout=5.0)
            raise self._startup_error

    def __enter__(self) -> MemoryRouter:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def close(self, timeout: float = 10.0) -> None:
        """Flush buffered telemetry, drain pending writes, and close all connections cleanly."""
        with self._submit_lock:
            if self._closed:
                return
            with self._telemetry_lock:
                if self._telemetry_buffer:
                    batch = list(self._telemetry_buffer)
                    self._telemetry_buffer.clear()
                    fut: Future[int] = Future()
                    self._write_queue.put(
                        (self._make_telemetry_batch_job(batch), fut)
                    )
                    self._pending_telemetry_futures.append((fut, len(batch)))
                pending_futs = list(self._pending_telemetry_futures)
                self._pending_telemetry_futures.clear()

            self._closed = True
            self._write_queue.put(_STOP_SENTINEL)

        self._writer_thread.join(timeout=timeout)
        if self._writer_thread.is_alive():
            raise StorageError("MemoryRouter writer thread did not shut down within timeout")

        # Close all pooled thread-local read connections cleanly
        with self._read_conns_lock:
            entries = list(self._read_conns.values())
            self._read_conns.clear()
        for conn, conn_lock in entries:
            with conn_lock:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

        # Surface any telemetry commit error that occurred during final drain
        for fut, _ in pending_futs:
            if fut.done():
                fut.result()

    @property
    def is_closed(self) -> bool:
        return self._closed

    def _writer_loop(self) -> None:
        conn: sqlite3.Connection | None = None
        try:
            conn = open_connection(
                self.config.resolved_db_path,
                busy_timeout_ms=self.config.busy_timeout_ms,
                read_only=False,
                check_same_thread=True,
            )
            self.last_migration_report = initialize_database(
                conn,
                busy_timeout_ms=self.config.busy_timeout_ms,
                auto_migrate=self.config.auto_migrate,
                backup_dir=self.config.resolved_migration_backup_dir,
            )
        except BaseException as exc:
            self._startup_error = exc
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._ready_event.set()
            return

        self._ready_event.set()

        try:
            while True:
                item = self._write_queue.get()
                try:
                    if item is _STOP_SENTINEL:
                        return
                    fn, future = item
                    try:
                        result = fn(conn)
                    except BaseException as exc:
                        if conn.in_transaction:
                            try:
                                conn.execute("ROLLBACK;")
                            except sqlite3.Error:
                                pass
                        future.set_exception(exc)
                    else:
                        future.set_result(result)
                finally:
                    self._write_queue.task_done()
        finally:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            conn.close()

    def _enqueue_write_async(self, fn: Callable[[sqlite3.Connection], T]) -> Future[T]:
        future: Future[T] = Future()
        with self._submit_lock:
            if self._closed:
                raise StorageError("MemoryRouter is closed and cannot accept writes")
            try:
                self._write_queue.put(
                    (fn, future),
                    timeout=self.config.write_timeout_seconds,
                )
            except queue.Full as exc:
                raise StorageError("MemoryRouter write queue is full") from exc
        return future

    def _submit_write(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        future = self._enqueue_write_async(fn)
        return future.result(timeout=self.config.write_timeout_seconds)

    def _get_or_create_thread_read_conn(self) -> tuple[sqlite3.Connection, threading.Lock]:
        entry: tuple[sqlite3.Connection, threading.Lock] | None = getattr(
            self._read_local, "entry", None
        )
        tid = threading.get_ident()
        if entry is not None:
            with self._read_conns_lock:
                if not self._closed and self._read_conns.get(tid) is entry:
                    return entry

        if self._closed:
            raise StorageError("MemoryRouter is closed")

        # Opened once per thread with PRAGMA query_only = ON; check_same_thread=False
        # allows MemoryRouter.close() to release all thread-local handles cleanly on Windows.
        conn = open_connection(
            self.config.resolved_db_path,
            busy_timeout_ms=self.config.busy_timeout_ms,
            read_only=True,
            check_same_thread=False,
        )
        conn_lock = threading.Lock()
        new_entry = (conn, conn_lock)
        with self._read_conns_lock:
            if self._closed:
                conn.close()
                raise StorageError("MemoryRouter is closed")
            self._read_conns[tid] = new_entry
        self._read_local.entry = new_entry
        return new_entry

    @contextmanager
    def _read_connection(self) -> Iterator[sqlite3.Connection]:
        if self._closed:
            raise StorageError("MemoryRouter is closed")
        conn, conn_lock = self._get_or_create_thread_read_conn()
        with conn_lock:
            if self._closed:
                raise StorageError("MemoryRouter is closed")
            yield conn

    # ------------------------------------------------------------------
    # Internal transactional helpers (executed ONLY on the writer thread)
    # ------------------------------------------------------------------
    def _record_firewall_block(
        self,
        conn: sqlite3.Connection,
        *,
        actor_id: Any,
        actor_role: Any,
        operation_type: str,
        target_id: str | None,
        reason: str,
        request_id: Any,
    ) -> None:
        """Persist a firewall_block event in its own committed audit transaction."""
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
        safe_actor = (
            actor_id.strip()
            if isinstance(actor_id, str) and actor_id.strip()
            else "unknown"
        )
        details = {
            "actor_role": actor_role.value
            if isinstance(actor_role, ActorRole)
            else str(actor_role),
            "operation_type": operation_type,
            "reason": reason,
            "request_id": str(request_id) if request_id is not None else None,
        }
        conn.execute("BEGIN IMMEDIATE;")
        try:
            conn.execute(
                """
                INSERT INTO audit_events (
                    audit_id, actor_id, event_type, target_id, details_json, timestamp
                ) VALUES (?, ?, 'firewall_block', ?, ?, ?)
                """,
                (
                    f"aud_{uuid.uuid4().hex}",
                    safe_actor,
                    target_id,
                    json.dumps(details, sort_keys=True),
                    utc_now_iso(),
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise

    def _check_idempotency(
        self,
        conn: sqlite3.Connection,
        *,
        request_id: str,
        operation_type: str,
        payload_hash: str,
    ) -> WriteResult | None:
        """Check write_requests inside an active BEGIN IMMEDIATE transaction."""
        row = conn.execute(
            """
            SELECT operation_type, actor_id, payload_hash, result_table,
                   result_id, response_payload_json, committed_at
            FROM write_requests
            WHERE request_id = ?
            """,
            (request_id,),
        ).fetchone()
        if row is None:
            return None
        if row["operation_type"] == operation_type and row["payload_hash"] == payload_hash:
            details = json.loads(row["response_payload_json"])
            return WriteResult(
                request_id=request_id,
                operation_type=row["operation_type"],
                result_table=row["result_table"],
                result_id=row["result_id"],
                committed_at=row["committed_at"],
                idempotent_replay=True,
                details=details,
            )
        raise IdempotencyConflictError(
            f"request_id {request_id!r} was already committed with a different payload or operation "
            f"(existing operation={row['operation_type']!r}, requested={operation_type!r})"
        )

    def _insert_write_request(
        self,
        conn: sqlite3.Connection,
        *,
        request_id: str,
        operation_type: str,
        actor_id: str,
        payload_hash: str,
        result_table: str,
        result_id: str,
        details: dict[str, Any],
        committed_at: str,
    ) -> None:
        conn.execute(
            """
            INSERT INTO write_requests (
                request_id, operation_type, actor_id, payload_hash,
                result_table, result_id, response_payload_json, committed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                request_id,
                operation_type,
                actor_id,
                payload_hash,
                result_table,
                result_id,
                json.dumps(details, sort_keys=True),
                committed_at,
            ),
        )

    # ------------------------------------------------------------------
    # Public Write API (serialized through single writer thread)
    # ------------------------------------------------------------------
    def ingest_water(
        self,
        *,
        request_id: str,
        content: str,
        source_agent: str,
        actor_role: ActorRole | str = ActorRole.DEVELOPER,
        operational_tags: Sequence[str | OperationalTag] = (),
        task_category: str | None = None,
        qc_outcome: str | None = None,
        retry_count: int = 0,
        session_id: str | None = None,
        topic_key: str | None = None,
        source_type: str = "agent_observation",
        origin: str = "runtime",
        verification_status: VerificationStatus | str = VerificationStatus.UNVERIFIED,
    ) -> WriteResult:
        """Ingest an unverified operational record into Water atomically & idempotently."""
        operation_type = "ingest_water"

        def _execute(conn: sqlite3.Connection) -> WriteResult:
            try:
                clean_agent, resolved_role, clean_tags = (
                    self.firewall.authorize_water_ingest(
                        request_id=request_id,
                        content=content,
                        source_agent=source_agent,
                        actor_role=actor_role,
                        operational_tags=operational_tags,
                        verification_status=verification_status,
                        retry_count=retry_count,
                    )
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=source_agent,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=topic_key,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_source_type = validate_non_empty_str(source_type, "source_type")
            clean_origin = validate_non_empty_str(origin, "origin")
            clean_task_category = validate_optional_str(task_category, "task_category")
            clean_qc_outcome = validate_optional_str(qc_outcome, "qc_outcome")
            clean_session_id = validate_optional_str(session_id, "session_id")
            clean_topic_key = validate_optional_str(topic_key, "topic_key")

            content_hash = _sha256_text(content)
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_role": resolved_role.value,
                    "content": content,
                    "operational_tags": list(clean_tags),
                    "origin": clean_origin,
                    "qc_outcome": clean_qc_outcome,
                    "retry_count": retry_count,
                    "session_id": clean_session_id,
                    "source_agent": clean_agent,
                    "source_type": clean_source_type,
                    "task_category": clean_task_category,
                    "topic_key": clean_topic_key,
                    "verification_status": VerificationStatus.UNVERIFIED.value,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    conn.execute("ROLLBACK;")
                    return replay

                now = utc_now_iso()
                provenance_id = f"prov_{uuid.uuid4().hex}"
                event_id = f"wat_{uuid.uuid4().hex}"
                tags_json = json.dumps(list(clean_tags))

                conn.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id,
                        verification_method, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, NULL, NULL, ?)
                    """,
                    (provenance_id, clean_source_type, clean_origin, clean_agent, now),
                )

                conn.execute(
                    """
                    INSERT INTO water (
                        event_id, content, content_hash, verification_status,
                        operational_tags, source_agent, task_category, qc_outcome,
                        retry_count, session_id, status, provenance_id,
                        is_deleted, timestamp
                    ) VALUES (?, ?, ?, 'unverified', ?, ?, ?, ?, ?, ?, 'active', ?, 0, ?)
                    """,
                    (
                        event_id,
                        content,
                        content_hash,
                        tags_json,
                        clean_agent,
                        clean_task_category,
                        clean_qc_outcome,
                        retry_count,
                        clean_session_id,
                        provenance_id,
                        now,
                    ),
                )

                conflict = self.firewall.detect_active_earth_topic_conflict(
                    conn,
                    topic_key=clean_topic_key,
                    content_hash=content_hash,
                )
                conflict_audit_id: str | None = None
                if conflict is not None:
                    conflict_audit_id = f"aud_{uuid.uuid4().hex}"
                    conflict_details = {
                        **conflict,
                        "water_event_id": event_id,
                        "request_id": clean_request_id,
                    }
                    conn.execute(
                        """
                        INSERT INTO audit_events (
                            audit_id, actor_id, event_type, target_id,
                            details_json, timestamp
                        ) VALUES (?, ?, 'conflict_detected', ?, ?, ?)
                        """,
                        (
                            conflict_audit_id,
                            clean_agent,
                            conflict["earth_memory_id"],
                            json.dumps(conflict_details, sort_keys=True),
                            now,
                        ),
                    )

                details: dict[str, Any] = {
                    "conflict_audit_id": conflict_audit_id,
                    "conflict_detected": conflict is not None,
                    "conflicting_earth_memory_id": (
                        conflict["earth_memory_id"] if conflict is not None else None
                    ),
                    "content_hash": content_hash,
                    "operational_tags": list(clean_tags),
                    "provenance_id": provenance_id,
                    "topic_key": clean_topic_key,
                    "verification_status": VerificationStatus.UNVERIFIED.value,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_agent,
                    payload_hash=payload_hash,
                    result_table="water",
                    result_id=event_id,
                    details=details,
                    committed_at=now,
                )
                conn.execute("COMMIT;")
                return WriteResult(
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    result_table="water",
                    result_id=event_id,
                    committed_at=now,
                    idempotent_replay=False,
                    details=details,
                )
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(f"SQLite integrity error during ingest_water: {exc}") from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(f"SQLite error during ingest_water: {exc}") from exc

        return self._submit_write(_execute)

    def _write_earth_record(
        self,
        *,
        operation_type: str,
        require_supersession: bool,
        request_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        content: str,
        category: str,
        reason: str,
        topic_key: str | None = None,
        trust_level: str = "verified",
        confidence: float = 1.0,
        verification_status: VerificationStatus | str = VerificationStatus.VERIFIED,
        verification_method: str = "qc_review",
        source_type: str = "qc_promotion",
        origin: str = "governance",
        supersedes_memory_id: str | None = None,
        source_water_event_id: str | None = None,
    ) -> WriteResult:
        def _execute(conn: sqlite3.Connection) -> WriteResult:
            try:
                clean_actor, resolved_role, conf_val = (
                    self.firewall.authorize_earth_write(
                        request_id=request_id,
                        actor_id=actor_id,
                        actor_role=actor_role,
                        content=content,
                        category=category,
                        trust_level=trust_level,
                        confidence=confidence,
                        reason=reason,
                        verification_status=verification_status,
                    )
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=supersedes_memory_id or topic_key,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_category = validate_non_empty_str(category, "category")
            clean_trust_level = validate_non_empty_str(trust_level, "trust_level")
            clean_reason = validate_non_empty_str(reason, "reason")
            clean_verification_method = validate_non_empty_str(
                verification_method, "verification_method"
            )
            clean_source_type = validate_non_empty_str(source_type, "source_type")
            clean_origin = validate_non_empty_str(origin, "origin")
            clean_topic_key = validate_optional_str(topic_key, "topic_key")
            clean_supersedes_id = validate_optional_str(
                supersedes_memory_id, "supersedes_memory_id"
            )
            clean_source_water_id = validate_optional_str(
                source_water_event_id, "source_water_event_id"
            )

            content_hash = _sha256_text(content)
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "category": clean_category,
                    "confidence": conf_val,
                    "content": content,
                    "origin": clean_origin,
                    "reason": clean_reason,
                    "source_type": clean_source_type,
                    "source_water_event_id": clean_source_water_id,
                    "supersedes_memory_id": clean_supersedes_id,
                    "topic_key": clean_topic_key,
                    "trust_level": clean_trust_level,
                    "verification_method": clean_verification_method,
                    "verification_status": VerificationStatus.VERIFIED.value,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    conn.execute("ROLLBACK;")
                    return replay

                # Validate optional source Water record
                if clean_source_water_id is not None:
                    water_row = conn.execute(
                        "SELECT event_id, verification_status FROM water WHERE event_id = ?",
                        (clean_source_water_id,),
                    ).fetchone()
                    if water_row is None:
                        raise ValidationError(
                            f"source_water_event_id {clean_source_water_id!r} does not exist"
                        )
                    if water_row["verification_status"] == VerificationStatus.REJECTED.value:
                        raise FirewallViolationError(
                            f"Cannot promote rejected Water record {clean_source_water_id!r} to Earth"
                        )

                # Resolve supersession target & enforce single-active-topic_key atomically
                superseded_row: sqlite3.Row | None = None
                effective_topic_key = clean_topic_key

                if clean_supersedes_id is not None:
                    superseded_row = conn.execute(
                        """
                        SELECT memory_id, logical_memory_id, topic_key, version,
                               superseded_by, is_deleted
                        FROM earth
                        WHERE memory_id = ?
                        """,
                        (clean_supersedes_id,),
                    ).fetchone()
                    if superseded_row is None:
                        raise ValidationError(
                            f"Target Earth memory_id {clean_supersedes_id!r} does not exist"
                        )
                    if superseded_row["superseded_by"] is not None:
                        raise ImmutabilityError(
                            f"Earth record {clean_supersedes_id!r} is already superseded by "
                            f"{superseded_row['superseded_by']!r}"
                        )
                    if superseded_row["is_deleted"]:
                        raise ValidationError(
                            f"Cannot supersede soft-deleted Earth record {clean_supersedes_id!r}"
                        )
                    if effective_topic_key is None:
                        effective_topic_key = superseded_row["topic_key"]
                    if effective_topic_key is not None:
                        other_active = conn.execute(
                            """
                            SELECT memory_id FROM earth
                            WHERE topic_key = ?
                              AND superseded_by IS NULL
                              AND is_deleted = 0
                              AND memory_id != ?
                            """,
                            (effective_topic_key, clean_supersedes_id),
                        ).fetchone()
                        if other_active is not None:
                            raise ValidationError(
                                f"topic_key {effective_topic_key!r} is already active on "
                                f"Earth record {other_active['memory_id']!r}"
                            )
                elif effective_topic_key is not None:
                    superseded_row = conn.execute(
                        """
                        SELECT memory_id, logical_memory_id, topic_key, version,
                               superseded_by, is_deleted
                        FROM earth
                        WHERE topic_key = ?
                          AND superseded_by IS NULL
                          AND is_deleted = 0
                        ORDER BY version DESC
                        LIMIT 1
                        """,
                        (effective_topic_key,),
                    ).fetchone()

                if require_supersession and superseded_row is None:
                    raise ValidationError(
                        "supersede_earth requires an existing active Earth record "
                        "(via supersedes_memory_id or an active topic_key)"
                    )

                now = utc_now_iso()
                memory_id = f"mem_{uuid.uuid4().hex}"
                provenance_id = f"prov_{uuid.uuid4().hex}"
                approval_id = f"appr_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"

                if superseded_row is not None:
                    logical_memory_id = superseded_row["logical_memory_id"]
                    version = int(superseded_row["version"]) + 1
                    old_memory_id: str | None = superseded_row["memory_id"]
                    audit_event_type = "earth_superseded"
                else:
                    logical_memory_id = f"lmem_{uuid.uuid4().hex}"
                    version = 1
                    old_memory_id = None
                    audit_event_type = "earth_promoted"

                conn.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id,
                        verification_method, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        provenance_id,
                        clean_source_type,
                        clean_origin,
                        clean_actor,
                        clean_verification_method,
                        now,
                        now,
                    ),
                )

                conn.execute(
                    """
                    INSERT INTO approvals (
                        approval_id, actor_id, decision, target_table,
                        target_id, reason, timestamp
                    ) VALUES (?, ?, 'approved', 'earth', ?, ?, ?)
                    """,
                    (approval_id, clean_actor, memory_id, clean_reason, now),
                )

                conn.execute(
                    """
                    INSERT INTO earth (
                        memory_id, logical_memory_id, topic_key, content, content_hash,
                        category, trust_level, confidence, verification_status, version,
                        is_deleted, provenance_id, approval_id, created_at, updated_at,
                        superseded_by
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'verified', ?, 0, ?, ?, ?, ?, NULL)
                    """,
                    (
                        memory_id,
                        logical_memory_id,
                        effective_topic_key,
                        content,
                        content_hash,
                        clean_category,
                        clean_trust_level,
                        conf_val,
                        version,
                        provenance_id,
                        approval_id,
                        now,
                        now,
                    ),
                )

                if old_memory_id is not None:
                    conn.execute(
                        """
                        UPDATE earth
                        SET superseded_by = ?, updated_at = ?
                        WHERE memory_id = ?
                        """,
                        (memory_id, now, old_memory_id),
                    )

                audit_details: dict[str, Any] = {
                    "actor_role": resolved_role.value,
                    "approval_id": approval_id,
                    "logical_memory_id": logical_memory_id,
                    "provenance_id": provenance_id,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                    "source_water_event_id": clean_source_water_id,
                    "superseded_memory_id": old_memory_id,
                    "topic_key": effective_topic_key,
                    "version": version,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        audit_event_type,
                        memory_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details: dict[str, Any] = {
                    "approval_id": approval_id,
                    "audit_id": audit_id,
                    "content_hash": content_hash,
                    "logical_memory_id": logical_memory_id,
                    "provenance_id": provenance_id,
                    "superseded_memory_id": old_memory_id,
                    "topic_key": effective_topic_key,
                    "version": version,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="earth",
                    result_id=memory_id,
                    details=details,
                    committed_at=now,
                )
                conn.execute("COMMIT;")
                return WriteResult(
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    result_table="earth",
                    result_id=memory_id,
                    committed_at=now,
                    idempotent_replay=False,
                    details=details,
                )
            except FirewallViolationError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=clean_source_water_id or clean_supersedes_id or clean_topic_key,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(f"SQLite error during {operation_type}: {exc}") from exc

        return self._submit_write(_execute)

    def promote_to_earth(
        self,
        *,
        request_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        content: str,
        category: str,
        reason: str,
        topic_key: str | None = None,
        trust_level: str = "verified",
        confidence: float = 1.0,
        verification_status: VerificationStatus | str = VerificationStatus.VERIFIED,
        verification_method: str = "qc_review",
        source_type: str = "qc_promotion",
        origin: str = "governance",
        supersedes_memory_id: str | None = None,
        source_water_event_id: str | None = None,
    ) -> WriteResult:
        """Promote verified truth to Earth (qc_agent/human only). Supersedes if active topic_key exists."""
        return self._write_earth_record(
            operation_type="promote_to_earth",
            require_supersession=False,
            request_id=request_id,
            actor_id=actor_id,
            actor_role=actor_role,
            content=content,
            category=category,
            reason=reason,
            topic_key=topic_key,
            trust_level=trust_level,
            confidence=confidence,
            verification_status=verification_status,
            verification_method=verification_method,
            source_type=source_type,
            origin=origin,
            supersedes_memory_id=supersedes_memory_id,
            source_water_event_id=source_water_event_id,
        )

    def supersede_earth(
        self,
        *,
        request_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        content: str,
        category: str,
        reason: str,
        supersedes_memory_id: str | None = None,
        topic_key: str | None = None,
        trust_level: str = "verified",
        confidence: float = 1.0,
        verification_status: VerificationStatus | str = VerificationStatus.VERIFIED,
        verification_method: str = "qc_review",
        source_type: str = "qc_supersession",
        origin: str = "governance",
        source_water_event_id: str | None = None,
    ) -> WriteResult:
        """Explicitly supersede an existing active Earth anchor (qc_agent/human only)."""
        return self._write_earth_record(
            operation_type="supersede_earth",
            require_supersession=True,
            request_id=request_id,
            actor_id=actor_id,
            actor_role=actor_role,
            content=content,
            category=category,
            reason=reason,
            topic_key=topic_key,
            trust_level=trust_level,
            confidence=confidence,
            verification_status=verification_status,
            verification_method=verification_method,
            source_type=source_type,
            origin=origin,
            supersedes_memory_id=supersedes_memory_id,
            source_water_event_id=source_water_event_id,
        )

    def soft_delete_earth(
        self,
        *,
        request_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        memory_id: str,
        reason: str,
    ) -> WriteResult:
        """Soft-delete an Earth record (qc_agent/human only; never hard deletes)."""
        operation_type = "soft_delete_earth"

        def _execute(conn: sqlite3.Connection) -> WriteResult:
            try:
                clean_actor, resolved_role = (
                    self.firewall.authorize_earth_soft_delete(
                        request_id=request_id,
                        actor_id=actor_id,
                        actor_role=actor_role,
                        memory_id=memory_id,
                        reason=reason,
                    )
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=memory_id,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_memory_id = validate_non_empty_str(memory_id, "memory_id")
            clean_reason = validate_non_empty_str(reason, "reason")

            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "memory_id": clean_memory_id,
                    "reason": clean_reason,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    conn.execute("ROLLBACK;")
                    return replay

                row = conn.execute(
                    "SELECT memory_id, is_deleted FROM earth WHERE memory_id = ?",
                    (clean_memory_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Earth record {clean_memory_id!r} does not exist"
                    )
                if row["is_deleted"]:
                    raise ValidationError(
                        f"Earth record {clean_memory_id!r} is already soft-deleted"
                    )

                now = utc_now_iso()
                approval_id = f"appr_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"

                conn.execute(
                    """
                    INSERT INTO approvals (
                        approval_id, actor_id, decision, target_table,
                        target_id, reason, timestamp
                    ) VALUES (?, ?, 'approved', 'earth', ?, ?, ?)
                    """,
                    (approval_id, clean_actor, clean_memory_id, clean_reason, now),
                )

                conn.execute(
                    """
                    UPDATE earth
                    SET is_deleted = 1, updated_at = ?
                    WHERE memory_id = ?
                    """,
                    (now, clean_memory_id),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "approval_id": approval_id,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'earth_soft_deleted', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        clean_memory_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "approval_id": approval_id,
                    "audit_id": audit_id,
                    "is_deleted": True,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="earth",
                    result_id=clean_memory_id,
                    details=details,
                    committed_at=now,
                )
                conn.execute("COMMIT;")
                return WriteResult(
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    result_table="earth",
                    result_id=clean_memory_id,
                    committed_at=now,
                    idempotent_replay=False,
                    details=details,
                )
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(f"SQLite error during soft_delete_earth: {exc}") from exc

        return self._submit_write(_execute)

    # ------------------------------------------------------------------
    # Public Air Write API (v1.2.0 — serialized single-writer, fail-closed)
    # ------------------------------------------------------------------
    def _fetch_air_edge_row(
        self, conn: sqlite3.Connection, edge_id: str
    ) -> AirEdgeRecord:
        row = conn.execute(
            "SELECT * FROM air_edges WHERE edge_id = ?",
            (edge_id,),
        ).fetchone()
        if row is None:
            raise StorageError(
                f"Air edge {edge_id!r} missing during idempotent replay lookup"
            )
        return _row_to_air_edge(row)

    def create_air_edge(
        self,
        *,
        request_id: str,
        src_dimension: str,
        src_id: str,
        dst_dimension: str,
        dst_id: str,
        edge_type: AirEdgeType | str,
        rationale: str,
        actor_id: str,
        actor_role: ActorRole | str = ActorRole.DEVELOPER,
        confidence: float = 0.5,
        verification_status: VerificationStatus | str = VerificationStatus.UNVERIFIED,
        source_type: str = "agent_association",
        origin: str = "runtime",
        verification_method: str | None = None,
        reason: str | None = None,
    ) -> AirEdgeRecord:
        """Create a directed, typed Air edge atomically and idempotently.

        Enforces No Trust Inheritance: defaults strictly to 'unverified' even
        between two verified Earth records. Creating directly as 'verified' is
        restricted to qc_agent/human and writes a bound approvals row atomically.
        """
        operation_type = "create_air_edge"

        def _execute(conn: sqlite3.Connection) -> AirEdgeRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    resolved_edge_type,
                    resolved_status,
                    conf_val,
                    clean_src_dim,
                    clean_src_id,
                    clean_dst_dim,
                    clean_dst_id,
                    clean_rationale,
                ) = self.firewall.authorize_air_edge_create(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    src_dimension=src_dimension,
                    src_id=src_id,
                    dst_dimension=dst_dimension,
                    dst_id=dst_id,
                    edge_type=edge_type,
                    rationale=rationale,
                    confidence=confidence,
                    verification_status=verification_status,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=f"{src_dimension}:{src_id}->{dst_dimension}:{dst_id}",
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_source_type = validate_non_empty_str(source_type, "source_type")
            clean_origin = validate_non_empty_str(origin, "origin")
            clean_verification_method = validate_optional_str(
                verification_method, "verification_method"
            )
            if resolved_status is VerificationStatus.VERIFIED:
                effective_verification_method = (
                    clean_verification_method or "qc_review"
                )
                effective_reason = (
                    validate_non_empty_str(reason, "reason")
                    if reason is not None
                    else clean_rationale
                )
            else:
                effective_verification_method = clean_verification_method
                effective_reason = validate_optional_str(reason, "reason")

            src_earth_id = clean_src_id if clean_src_dim == "earth" else None
            src_water_id = clean_src_id if clean_src_dim == "water" else None
            dst_earth_id = clean_dst_id if clean_dst_dim == "earth" else None
            dst_water_id = clean_dst_id if clean_dst_dim == "water" else None

            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "confidence": conf_val,
                    "dst_dimension": clean_dst_dim,
                    "dst_id": clean_dst_id,
                    "edge_type": resolved_edge_type.value,
                    "origin": clean_origin,
                    "rationale": clean_rationale,
                    "reason": effective_reason,
                    "source_type": clean_source_type,
                    "src_dimension": clean_src_dim,
                    "src_id": clean_src_id,
                    "verification_method": effective_verification_method,
                    "verification_status": resolved_status.value,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    record = self._fetch_air_edge_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return record

                # Validate both endpoints exist fail-closed before INSERT
                if src_earth_id is not None:
                    src_row = conn.execute(
                        "SELECT memory_id FROM earth WHERE memory_id = ?",
                        (src_earth_id,),
                    ).fetchone()
                    if src_row is None:
                        raise ValidationError(
                            f"Source earth record {src_earth_id!r} does not exist"
                        )
                else:
                    src_row = conn.execute(
                        "SELECT event_id FROM water WHERE event_id = ?",
                        (src_water_id,),
                    ).fetchone()
                    if src_row is None:
                        raise ValidationError(
                            f"Source water record {src_water_id!r} does not exist"
                        )

                if dst_earth_id is not None:
                    dst_row = conn.execute(
                        "SELECT memory_id FROM earth WHERE memory_id = ?",
                        (dst_earth_id,),
                    ).fetchone()
                    if dst_row is None:
                        raise ValidationError(
                            f"Destination earth record {dst_earth_id!r} does not exist"
                        )
                else:
                    dst_row = conn.execute(
                        "SELECT event_id FROM water WHERE event_id = ?",
                        (dst_water_id,),
                    ).fetchone()
                    if dst_row is None:
                        raise ValidationError(
                            f"Destination water record {dst_water_id!r} does not exist"
                        )

                now = utc_now_iso()
                edge_id = f"air_{uuid.uuid4().hex}"
                provenance_id = f"prov_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"
                approval_id: str | None = None

                conn.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id,
                        verification_method, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        provenance_id,
                        clean_source_type,
                        clean_origin,
                        clean_actor,
                        effective_verification_method,
                        now if resolved_status is VerificationStatus.VERIFIED else None,
                        now,
                    ),
                )

                if resolved_status is VerificationStatus.VERIFIED:
                    approval_id = f"appr_{uuid.uuid4().hex}"
                    conn.execute(
                        """
                        INSERT INTO approvals (
                            approval_id, actor_id, decision, target_table,
                            target_id, reason, timestamp
                        ) VALUES (?, ?, 'approved', 'air_edges', ?, ?, ?)
                        """,
                        (
                            approval_id,
                            clean_actor,
                            edge_id,
                            effective_reason,
                            now,
                        ),
                    )

                conn.execute(
                    """
                    INSERT INTO air_edges (
                        edge_id, src_earth_id, src_water_id,
                        dst_earth_id, dst_water_id, edge_type,
                        rationale, confidence, verification_status,
                        provenance_id, approval_id, is_deleted,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                    """,
                    (
                        edge_id,
                        src_earth_id,
                        src_water_id,
                        dst_earth_id,
                        dst_water_id,
                        resolved_edge_type.value,
                        clean_rationale,
                        conf_val,
                        resolved_status.value,
                        provenance_id,
                        approval_id,
                        now,
                        now,
                    ),
                )

                audit_details: dict[str, Any] = {
                    "actor_role": resolved_role.value,
                    "approval_id": approval_id,
                    "confidence": conf_val,
                    "dst_dimension": clean_dst_dim,
                    "dst_id": clean_dst_id,
                    "edge_type": resolved_edge_type.value,
                    "provenance_id": provenance_id,
                    "request_id": clean_request_id,
                    "src_dimension": clean_src_dim,
                    "src_id": clean_src_id,
                    "verification_status": resolved_status.value,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'air_edge_created', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        edge_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "approval_id": approval_id,
                    "audit_id": audit_id,
                    "edge_type": resolved_edge_type.value,
                    "provenance_id": provenance_id,
                    "verification_status": resolved_status.value,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="air_edges",
                    result_id=edge_id,
                    details=details,
                    committed_at=now,
                )
                conn.execute("COMMIT;")
                return AirEdgeRecord(
                    edge_id=edge_id,
                    src_earth_id=src_earth_id,
                    src_water_id=src_water_id,
                    dst_earth_id=dst_earth_id,
                    dst_water_id=dst_water_id,
                    edge_type=resolved_edge_type,
                    rationale=clean_rationale,
                    confidence=conf_val,
                    verification_status=resolved_status,
                    provenance_id=provenance_id,
                    approval_id=approval_id,
                    is_deleted=False,
                    created_at=now,
                    updated_at=now,
                )
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                if "UNIQUE constraint failed" in str(exc):
                    raise ValidationError(
                        f"Duplicate active Air edge for {clean_src_dim}:{clean_src_id} "
                        f"--[{resolved_edge_type.value}]--> {clean_dst_dim}:{clean_dst_id}"
                    ) from exc
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def verify_air_edge(
        self,
        *,
        request_id: str,
        edge_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
        confidence: float | None = None,
    ) -> AirEdgeRecord:
        """Promote an existing Air edge to 'verified' (qc_agent/human only) with a bound approval."""
        operation_type = "verify_air_edge"

        def _execute(conn: sqlite3.Connection) -> AirEdgeRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_edge_id,
                    clean_reason,
                    conf_val,
                ) = self.firewall.authorize_air_edge_verify(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    edge_id=edge_id,
                    reason=reason,
                    confidence=confidence,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=edge_id if isinstance(edge_id, str) else None,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "confidence": conf_val,
                    "edge_id": clean_edge_id,
                    "reason": clean_reason,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    record = self._fetch_air_edge_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return record

                row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Air edge {clean_edge_id!r} does not exist"
                    )
                if row["is_deleted"]:
                    raise ValidationError(
                        f"Cannot verify soft-deleted Air edge {clean_edge_id!r}"
                    )
                if row["verification_status"] == VerificationStatus.VERIFIED.value:
                    raise ValidationError(
                        f"Air edge {clean_edge_id!r} is already verified"
                    )
                if row["approval_id"] is not None:
                    raise ImmutabilityError(
                        f"Air edge {clean_edge_id!r} already has a bound approval_id "
                        f"({row['approval_id']!r}) and cannot be re-bound"
                    )

                now = utc_now_iso()
                approval_id = f"appr_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"
                effective_confidence = (
                    conf_val if conf_val is not None else float(row["confidence"])
                )

                conn.execute(
                    """
                    INSERT INTO approvals (
                        approval_id, actor_id, decision, target_table,
                        target_id, reason, timestamp
                    ) VALUES (?, ?, 'approved', 'air_edges', ?, ?, ?)
                    """,
                    (
                        approval_id,
                        clean_actor,
                        clean_edge_id,
                        clean_reason,
                        now,
                    ),
                )

                conn.execute(
                    """
                    UPDATE air_edges
                    SET verification_status = 'verified',
                        approval_id = ?,
                        confidence = ?,
                        updated_at = ?
                    WHERE edge_id = ?
                    """,
                    (approval_id, effective_confidence, now, clean_edge_id),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "approval_id": approval_id,
                    "confidence": effective_confidence,
                    "previous_status": row["verification_status"],
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'air_edge_verified', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        clean_edge_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "approval_id": approval_id,
                    "audit_id": audit_id,
                    "verification_status": VerificationStatus.VERIFIED.value,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="air_edges",
                    result_id=clean_edge_id,
                    details=details,
                    committed_at=now,
                )
                updated_row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_air_edge(updated_row)
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def update_air_edge_status(
        self,
        *,
        request_id: str,
        edge_id: str,
        verification_status: VerificationStatus | str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
        confidence: float | None = None,
    ) -> AirEdgeRecord:
        """Transition an active Air edge to 'disputed' or 'rejected' (qc_agent/human only)."""
        operation_type = "update_air_edge_status"

        def _execute(conn: sqlite3.Connection) -> AirEdgeRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_edge_id,
                    resolved_status,
                    clean_reason,
                    conf_val,
                ) = self.firewall.authorize_air_edge_status_update(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    edge_id=edge_id,
                    verification_status=verification_status,
                    reason=reason,
                    confidence=confidence,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=edge_id if isinstance(edge_id, str) else None,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "confidence": conf_val,
                    "edge_id": clean_edge_id,
                    "reason": clean_reason,
                    "verification_status": resolved_status.value,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    record = self._fetch_air_edge_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return record

                row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Air edge {clean_edge_id!r} does not exist"
                    )
                if row["is_deleted"]:
                    raise ValidationError(
                        f"Cannot update status of soft-deleted Air edge {clean_edge_id!r}"
                    )

                now = utc_now_iso()
                audit_id = f"aud_{uuid.uuid4().hex}"
                effective_confidence = (
                    conf_val if conf_val is not None else float(row["confidence"])
                )

                conn.execute(
                    """
                    UPDATE air_edges
                    SET verification_status = ?,
                        confidence = ?,
                        updated_at = ?
                    WHERE edge_id = ?
                    """,
                    (
                        resolved_status.value,
                        effective_confidence,
                        now,
                        clean_edge_id,
                    ),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "confidence": effective_confidence,
                    "new_status": resolved_status.value,
                    "previous_status": row["verification_status"],
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'air_edge_status_updated', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        clean_edge_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "audit_id": audit_id,
                    "new_status": resolved_status.value,
                    "previous_status": row["verification_status"],
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="air_edges",
                    result_id=clean_edge_id,
                    details=details,
                    committed_at=now,
                )
                updated_row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_air_edge(updated_row)
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def soft_delete_air_edge(
        self,
        *,
        request_id: str,
        edge_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
    ) -> AirEdgeRecord:
        """Soft-delete an Air edge (is_deleted 0 -> 1 only; never hard deletes).

        Verified, disputed, and rejected Air edges strictly require qc_agent/human.
        Unverified Air edges may be soft-deleted by recognized WATER_WRITE_ROLES.
        """
        operation_type = "soft_delete_air_edge"

        def _execute(conn: sqlite3.Connection) -> AirEdgeRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_edge_id,
                    clean_reason,
                ) = self.firewall.authorize_air_edge_soft_delete(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    edge_id=edge_id,
                    reason=reason,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=edge_id if isinstance(edge_id, str) else None,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "edge_id": clean_edge_id,
                    "reason": clean_reason,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    record = self._fetch_air_edge_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return record

                row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Air edge {clean_edge_id!r} does not exist"
                    )

                existing_status = VerificationStatus(row["verification_status"])
                # Enforce EARTH_WRITE_ROLES for verified/disputed/rejected edges
                self.firewall.authorize_air_edge_soft_delete(
                    request_id=clean_request_id,
                    actor_id=clean_actor,
                    actor_role=resolved_role,
                    edge_id=clean_edge_id,
                    reason=clean_reason,
                    existing_status=existing_status,
                )

                if row["is_deleted"]:
                    raise ValidationError(
                        f"Air edge {clean_edge_id!r} is already soft-deleted"
                    )

                now = utc_now_iso()
                audit_id = f"aud_{uuid.uuid4().hex}"
                delete_approval_id: str | None = None

                if (
                    existing_status is VerificationStatus.VERIFIED
                    and resolved_role in EARTH_WRITE_ROLES
                ):
                    delete_approval_id = f"appr_{uuid.uuid4().hex}"
                    conn.execute(
                        """
                        INSERT INTO approvals (
                            approval_id, actor_id, decision, target_table,
                            target_id, reason, timestamp
                        ) VALUES (?, ?, 'approved', 'air_edges', ?, ?, ?)
                        """,
                        (
                            delete_approval_id,
                            clean_actor,
                            clean_edge_id,
                            clean_reason,
                            now,
                        ),
                    )

                conn.execute(
                    """
                    UPDATE air_edges
                    SET is_deleted = 1, updated_at = ?
                    WHERE edge_id = ?
                    """,
                    (now, clean_edge_id),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "delete_approval_id": delete_approval_id,
                    "previous_status": existing_status.value,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'air_edge_soft_deleted', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        clean_edge_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "audit_id": audit_id,
                    "delete_approval_id": delete_approval_id,
                    "is_deleted": True,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="air_edges",
                    result_id=clean_edge_id,
                    details=details,
                    committed_at=now,
                )
                updated_row = conn.execute(
                    "SELECT * FROM air_edges WHERE edge_id = ?",
                    (clean_edge_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_air_edge(updated_row)
            except FirewallViolationError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=clean_edge_id,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    # ------------------------------------------------------------------
    # Public Void (Fifth Dimension) Write API (v1.3.0)
    # ------------------------------------------------------------------
    def _fetch_suppression_row(
        self, conn: sqlite3.Connection, suppression_id: str
    ) -> MemorySuppressionRecord:
        row = conn.execute(
            "SELECT * FROM memory_suppressions WHERE suppression_id = ?",
            (suppression_id,),
        ).fetchone()
        if row is None:
            raise StorageError(
                f"Suppression {suppression_id!r} missing during idempotent replay lookup"
            )
        return _row_to_suppression(row)

    def _fetch_proposal_row(
        self, conn: sqlite3.Connection, proposal_id: str
    ) -> GovernanceProposalRecord:
        row = conn.execute(
            "SELECT * FROM governance_proposals WHERE proposal_id = ?",
            (proposal_id,),
        ).fetchone()
        if row is None:
            raise StorageError(
                f"Proposal {proposal_id!r} missing during idempotent replay lookup"
            )
        return _row_to_proposal(row)

    def _validate_void_target_active(
        self,
        conn: sqlite3.Connection,
        *,
        dimension: str,
        record_id: str,
    ) -> VerificationStatus | None:
        """Validate target exists and is active; returns Air edge status if dimension=='air'."""
        if dimension == "earth":
            row = conn.execute(
                "SELECT memory_id, superseded_by, is_deleted FROM earth WHERE memory_id = ?",
                (record_id,),
            ).fetchone()
            if row is None:
                raise ValidationError(f"Earth record {record_id!r} does not exist")
            if row["is_deleted"]:
                raise ValidationError(f"Earth record {record_id!r} is soft-deleted")
            if row["superseded_by"] is not None:
                raise ValidationError(
                    f"Earth record {record_id!r} is already superseded by {row['superseded_by']!r}"
                )
            return None
        if dimension == "water":
            row = conn.execute(
                "SELECT event_id, is_deleted FROM water WHERE event_id = ?",
                (record_id,),
            ).fetchone()
            if row is None:
                raise ValidationError(f"Water record {record_id!r} does not exist")
            if row["is_deleted"]:
                raise ValidationError(f"Water record {record_id!r} is soft-deleted")
            return None
        row = conn.execute(
            "SELECT edge_id, verification_status, is_deleted FROM air_edges WHERE edge_id = ?",
            (record_id,),
        ).fetchone()
        if row is None:
            raise ValidationError(f"Air edge {record_id!r} does not exist")
        if row["is_deleted"]:
            raise ValidationError(f"Air edge {record_id!r} is soft-deleted")
        return VerificationStatus(row["verification_status"])

    def _validate_evidence_ids_exist(
        self, conn: sqlite3.Connection, evidence_ids: Sequence[str]
    ) -> None:
        """Verify every cited evidence_id exists in earth, water, or air_edges."""
        for eid in evidence_ids:
            found = (
                conn.execute(
                    "SELECT 1 FROM earth WHERE memory_id = ? LIMIT 1", (eid,)
                ).fetchone()
                or conn.execute(
                    "SELECT 1 FROM water WHERE event_id = ? LIMIT 1", (eid,)
                ).fetchone()
                or conn.execute(
                    "SELECT 1 FROM air_edges WHERE edge_id = ? LIMIT 1", (eid,)
                ).fetchone()
            )
            if found is None:
                raise ValidationError(
                    f"Cited evidence_id {eid!r} does not exist in earth, water, or air_edges"
                )

    def suppress_memory(
        self,
        *,
        request_id: str,
        target_dimension: str,
        target_id: str,
        reason: str,
        actor_id: str,
        actor_role: ActorRole | str,
        source_type: str = "governance_suppression",
        origin: str = "governance",
    ) -> MemorySuppressionRecord:
        """Create a reversible suppression overlay without mutating the underlying record."""
        operation_type = "suppress_memory"

        def _execute(conn: sqlite3.Connection) -> MemorySuppressionRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_dim,
                    clean_target_id,
                    clean_reason,
                ) = self.firewall.authorize_memory_suppress(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    target_dimension=target_dimension,
                    target_id=target_id,
                    reason=reason,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=f"{target_dimension}:{target_id}",
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_source_type = validate_non_empty_str(source_type, "source_type")
            clean_origin = validate_non_empty_str(origin, "origin")

            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "origin": clean_origin,
                    "reason": clean_reason,
                    "source_type": clean_source_type,
                    "target_dimension": clean_dim,
                    "target_id": clean_target_id,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    rec = self._fetch_suppression_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return rec

                air_status = self._validate_void_target_active(
                    conn, dimension=clean_dim, record_id=clean_target_id
                )
                if clean_dim == "air" and air_status is VerificationStatus.VERIFIED:
                    self.firewall.authorize_memory_suppress(
                        request_id=clean_request_id,
                        actor_id=clean_actor,
                        actor_role=resolved_role,
                        target_dimension=clean_dim,
                        target_id=clean_target_id,
                        reason=clean_reason,
                        target_air_status=air_status,
                    )

                now = utc_now_iso()
                suppression_id = f"sup_{uuid.uuid4().hex}"
                provenance_id = f"prov_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"
                needs_approval = clean_dim == "earth" or (
                    clean_dim == "air" and air_status is VerificationStatus.VERIFIED
                )
                approval_id: str | None = (
                    f"appr_{uuid.uuid4().hex}" if needs_approval else None
                )

                conn.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id,
                        verification_method, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        provenance_id,
                        clean_source_type,
                        clean_origin,
                        clean_actor,
                        "qc_review" if needs_approval else None,
                        now if needs_approval else None,
                        now,
                    ),
                )

                if approval_id is not None:
                    conn.execute(
                        """
                        INSERT INTO approvals (
                            approval_id, actor_id, decision, target_table,
                            target_id, reason, timestamp
                        ) VALUES (?, ?, 'approved', 'memory_suppressions', ?, ?, ?)
                        """,
                        (approval_id, clean_actor, suppression_id, clean_reason, now),
                    )

                earth_id = clean_target_id if clean_dim == "earth" else None
                water_id = clean_target_id if clean_dim == "water" else None
                air_edge_id = clean_target_id if clean_dim == "air" else None

                conn.execute(
                    """
                    INSERT INTO memory_suppressions (
                        suppression_id, earth_id, water_id, air_edge_id, is_active,
                        reason, actor_id, provenance_id, approval_id,
                        created_at, updated_at, lifted_at, lifted_by,
                        lifted_approval_id, lifted_reason
                    ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL)
                    """,
                    (
                        suppression_id,
                        earth_id,
                        water_id,
                        air_edge_id,
                        clean_reason,
                        clean_actor,
                        provenance_id,
                        approval_id,
                        now,
                        now,
                    ),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "approval_id": approval_id,
                    "provenance_id": provenance_id,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                    "target_dimension": clean_dim,
                    "target_id": clean_target_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'memory_suppressed', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        suppression_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "approval_id": approval_id,
                    "audit_id": audit_id,
                    "target_dimension": clean_dim,
                    "target_id": clean_target_id,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="memory_suppressions",
                    result_id=suppression_id,
                    details=details,
                    committed_at=now,
                )
                row = conn.execute(
                    "SELECT * FROM memory_suppressions WHERE suppression_id = ?",
                    (suppression_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_suppression(row)
            except FirewallViolationError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=f"{clean_dim}:{clean_target_id}",
                    reason=str(exc),
                    request_id=request_id,
                )
                raise
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                if "UNIQUE constraint failed" in str(exc):
                    raise ValidationError(
                        f"Target {clean_dim}:{clean_target_id} already has an active suppression"
                    ) from exc
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def unsuppress_memory(
        self,
        *,
        request_id: str,
        suppression_id: str,
        reason: str,
        actor_id: str,
        actor_role: ActorRole | str,
    ) -> MemorySuppressionRecord:
        """Lift an active suppression (is_active 1 -> 0); preserves full suppression history."""
        operation_type = "unsuppress_memory"

        def _execute(conn: sqlite3.Connection) -> MemorySuppressionRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_sup_id,
                    clean_reason,
                ) = self.firewall.authorize_memory_unsuppress(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    suppression_id=suppression_id,
                    reason=reason,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=suppression_id if isinstance(suppression_id, str) else None,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "reason": clean_reason,
                    "suppression_id": clean_sup_id,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    rec = self._fetch_suppression_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return rec

                row = conn.execute(
                    "SELECT * FROM memory_suppressions WHERE suppression_id = ?",
                    (clean_sup_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Suppression {clean_sup_id!r} does not exist"
                    )

                if row["earth_id"] is not None:
                    target_dim = "earth"
                    air_status: VerificationStatus | None = None
                elif row["water_id"] is not None:
                    target_dim = "water"
                    air_status = None
                else:
                    target_dim = "air"
                    air_row = conn.execute(
                        "SELECT verification_status FROM air_edges WHERE edge_id = ?",
                        (row["air_edge_id"],),
                    ).fetchone()
                    air_status = (
                        VerificationStatus(air_row["verification_status"])
                        if air_row is not None
                        else None
                    )

                self.firewall.authorize_memory_unsuppress(
                    request_id=clean_request_id,
                    actor_id=clean_actor,
                    actor_role=resolved_role,
                    suppression_id=clean_sup_id,
                    reason=clean_reason,
                    target_dimension=target_dim,
                    target_air_status=air_status,
                )

                if not row["is_active"]:
                    raise ValidationError(
                        f"Suppression {clean_sup_id!r} is already lifted"
                    )

                now = utc_now_iso()
                audit_id = f"aud_{uuid.uuid4().hex}"
                needs_approval = target_dim == "earth" or (
                    target_dim == "air" and air_status is VerificationStatus.VERIFIED
                )
                lifted_approval_id: str | None = (
                    f"appr_{uuid.uuid4().hex}" if needs_approval else None
                )

                if lifted_approval_id is not None:
                    conn.execute(
                        """
                        INSERT INTO approvals (
                            approval_id, actor_id, decision, target_table,
                            target_id, reason, timestamp
                        ) VALUES (?, ?, 'approved', 'memory_suppressions', ?, ?, ?)
                        """,
                        (
                            lifted_approval_id,
                            clean_actor,
                            clean_sup_id,
                            clean_reason,
                            now,
                        ),
                    )

                conn.execute(
                    """
                    UPDATE memory_suppressions
                    SET is_active = 0,
                        lifted_at = ?,
                        lifted_by = ?,
                        lifted_approval_id = ?,
                        lifted_reason = ?,
                        updated_at = ?
                    WHERE suppression_id = ?
                    """,
                    (
                        now,
                        clean_actor,
                        lifted_approval_id,
                        clean_reason,
                        now,
                        clean_sup_id,
                    ),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "lifted_approval_id": lifted_approval_id,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                    "target_dimension": target_dim,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'memory_unsuppressed', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        clean_sup_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "audit_id": audit_id,
                    "is_active": False,
                    "lifted_approval_id": lifted_approval_id,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="memory_suppressions",
                    result_id=clean_sup_id,
                    details=details,
                    committed_at=now,
                )
                updated_row = conn.execute(
                    "SELECT * FROM memory_suppressions WHERE suppression_id = ?",
                    (clean_sup_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_suppression(updated_row)
            except FirewallViolationError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=clean_sup_id,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def submit_proposal(
        self,
        *,
        request_id: str,
        proposal_type: ProposalType | str,
        target_dimension: str,
        target_id: str,
        evidence_ids: Sequence[str],
        proposed_payload: dict[str, Any],
        actor_id: str,
        actor_role: ActorRole | str,
        confidence: float = 0.7,
        priority: int = 50,
        topic_key: str | None = None,
        source_type: str = "governance_proposal",
        origin: str = "runtime",
    ) -> GovernanceProposalRecord:
        """Queue a structured governance proposal without mutating Earth, Water, Air, or suppressions."""
        operation_type = "submit_proposal"

        def _execute(conn: sqlite3.Connection) -> GovernanceProposalRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    resolved_type,
                    clean_dim,
                    clean_target_id,
                    clean_evidence,
                    conf_val,
                    prio_val,
                ) = self.firewall.authorize_proposal_submit(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    proposal_type=proposal_type,
                    target_dimension=target_dimension,
                    target_id=target_id,
                    evidence_ids=evidence_ids,
                    confidence=confidence,
                    priority=priority,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=f"{target_dimension}:{target_id}",
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            if not isinstance(proposed_payload, dict):
                raise ValidationError("proposed_payload must be a JSON-serializable dict")

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            clean_topic_key = validate_optional_str(topic_key, "topic_key")
            clean_source_type = validate_non_empty_str(source_type, "source_type")
            clean_origin = validate_non_empty_str(origin, "origin")

            proposed_payload_json = json.dumps(
                proposed_payload, sort_keys=True, separators=(",", ":")
            )
            evidence_ids_json = json.dumps(list(clean_evidence))
            dedup_hash = _sha256_text(
                json.dumps(
                    {
                        "proposal_type": resolved_type.value,
                        "proposed_payload": proposed_payload,
                        "target_dimension": clean_dim,
                        "target_id": clean_target_id,
                        "topic_key": clean_topic_key,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
            )

            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "confidence": conf_val,
                    "dedup_hash": dedup_hash,
                    "evidence_ids": list(clean_evidence),
                    "origin": clean_origin,
                    "priority": prio_val,
                    "proposal_type": resolved_type.value,
                    "proposed_payload": proposed_payload,
                    "source_type": clean_source_type,
                    "target_dimension": clean_dim,
                    "target_id": clean_target_id,
                    "topic_key": clean_topic_key,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    rec = self._fetch_proposal_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return rec

                # Phase 1 target & evidence validation
                self._validate_void_target_active(
                    conn, dimension=clean_dim, record_id=clean_target_id
                )
                self._validate_evidence_ids_exist(conn, clean_evidence)

                now = utc_now_iso()
                proposal_id = f"prop_{uuid.uuid4().hex}"
                provenance_id = f"prov_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"

                conn.execute(
                    """
                    INSERT INTO provenance (
                        provenance_id, source_type, origin, agent_id,
                        verification_method, verified_at, created_at
                    ) VALUES (?, ?, ?, ?, NULL, NULL, ?)
                    """,
                    (
                        provenance_id,
                        clean_source_type,
                        clean_origin,
                        clean_actor,
                        now,
                    ),
                )

                conn.execute(
                    """
                    INSERT INTO governance_proposals (
                        proposal_id, proposal_type, dedup_hash, topic_key,
                        target_dimension, target_id, evidence_ids_json,
                        proposed_payload_json, confidence, priority, status,
                        proposer_id, proposer_role, provenance_id,
                        decision_approval_id, decision_reason,
                        created_at, updated_at, decided_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?, NULL, NULL, ?, ?, NULL)
                    """,
                    (
                        proposal_id,
                        resolved_type.value,
                        dedup_hash,
                        clean_topic_key,
                        clean_dim,
                        clean_target_id,
                        evidence_ids_json,
                        proposed_payload_json,
                        conf_val,
                        prio_val,
                        clean_actor,
                        resolved_role.value,
                        provenance_id,
                        now,
                        now,
                    ),
                )

                audit_details = {
                    "actor_role": resolved_role.value,
                    "dedup_hash": dedup_hash,
                    "priority": prio_val,
                    "proposal_type": resolved_type.value,
                    "provenance_id": provenance_id,
                    "request_id": clean_request_id,
                    "target_dimension": clean_dim,
                    "target_id": clean_target_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, 'governance_proposal_submitted', ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        proposal_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "audit_id": audit_id,
                    "dedup_hash": dedup_hash,
                    "proposal_type": resolved_type.value,
                    "status": ProposalStatus.PENDING.value,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="governance_proposals",
                    result_id=proposal_id,
                    details=details,
                    committed_at=now,
                )
                row = conn.execute(
                    "SELECT * FROM governance_proposals WHERE proposal_id = ?",
                    (proposal_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_proposal(row)
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                if "UNIQUE constraint failed" in str(exc):
                    raise ValidationError(
                        f"A pending proposal with identical dedup_hash already exists for "
                        f"{resolved_type.value}:{clean_dim}:{clean_target_id}"
                    ) from exc
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def _execute_approved_proposal_action(
        self,
        conn: sqlite3.Connection,
        *,
        proposal: GovernanceProposalRecord,
        actor_id: str,
        reason: str,
        now: str,
    ) -> dict[str, Any]:
        """Execute the governed action bound to an approved proposal inside BEGIN IMMEDIATE."""
        ptype = proposal.proposal_type
        dim = proposal.target_dimension
        tid = proposal.target_id
        payload = proposal.proposed_payload

        if ptype is ProposalType.VERIFY_AIR_EDGE:
            row = conn.execute(
                "SELECT verification_status, approval_id, is_deleted FROM air_edges WHERE edge_id = ?",
                (tid,),
            ).fetchone()
            if row is None or row["is_deleted"]:
                raise ValidationError(f"Air edge {tid!r} is no longer active")
            if row["verification_status"] == VerificationStatus.VERIFIED.value:
                raise ValidationError(f"Air edge {tid!r} is already verified")
            if row["approval_id"] is not None:
                raise ImmutabilityError(f"Air edge {tid!r} already has a bound approval_id")
            edge_appr_id = f"appr_{uuid.uuid4().hex}"
            conn.execute(
                """
                INSERT INTO approvals (
                    approval_id, actor_id, decision, target_table,
                    target_id, reason, timestamp
                ) VALUES (?, ?, 'approved', 'air_edges', ?, ?, ?)
                """,
                (edge_appr_id, actor_id, tid, reason, now),
            )
            conn.execute(
                """
                UPDATE air_edges
                SET verification_status = 'verified', approval_id = ?, updated_at = ?
                WHERE edge_id = ?
                """,
                (edge_appr_id, now, tid),
            )
            return {"action": "verify_air_edge", "edge_id": tid, "approval_id": edge_appr_id}

        if ptype is ProposalType.SUPPRESS_MEMORY:
            sup_id = f"sup_{uuid.uuid4().hex}"
            prov_id = f"prov_{uuid.uuid4().hex}"
            sup_appr_id = f"appr_{uuid.uuid4().hex}"
            sup_reason = str(payload.get("reason") or reason).strip() or reason
            conn.execute(
                """
                INSERT INTO provenance (
                    provenance_id, source_type, origin, agent_id,
                    verification_method, verified_at, created_at
                ) VALUES (?, 'proposal_execution', 'governance', ?, 'qc_review', ?, ?)
                """,
                (prov_id, actor_id, now, now),
            )
            conn.execute(
                """
                INSERT INTO approvals (
                    approval_id, actor_id, decision, target_table,
                    target_id, reason, timestamp
                ) VALUES (?, ?, 'approved', 'memory_suppressions', ?, ?, ?)
                """,
                (sup_appr_id, actor_id, sup_id, sup_reason, now),
            )
            conn.execute(
                """
                INSERT INTO memory_suppressions (
                    suppression_id, earth_id, water_id, air_edge_id, is_active,
                    reason, actor_id, provenance_id, approval_id,
                    created_at, updated_at, lifted_at, lifted_by,
                    lifted_approval_id, lifted_reason
                ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL)
                """,
                (
                    sup_id,
                    tid if dim == "earth" else None,
                    tid if dim == "water" else None,
                    tid if dim == "air" else None,
                    sup_reason,
                    actor_id,
                    prov_id,
                    sup_appr_id,
                    now,
                    now,
                ),
            )
            return {"action": "suppress_memory", "suppression_id": sup_id}

        if ptype is ProposalType.UNSUPPRESS_MEMORY:
            col = "earth_id" if dim == "earth" else ("water_id" if dim == "water" else "air_edge_id")
            sup_row = conn.execute(
                f"SELECT suppression_id FROM memory_suppressions WHERE {col} = ? AND is_active = 1",
                (tid,),
            ).fetchone()
            if sup_row is None:
                raise ValidationError(f"No active suppression found for {dim}:{tid}")
            sup_id = sup_row["suppression_id"]
            lift_appr_id = f"appr_{uuid.uuid4().hex}"
            conn.execute(
                """
                INSERT INTO approvals (
                    approval_id, actor_id, decision, target_table,
                    target_id, reason, timestamp
                ) VALUES (?, ?, 'approved', 'memory_suppressions', ?, ?, ?)
                """,
                (lift_appr_id, actor_id, sup_id, reason, now),
            )
            conn.execute(
                """
                UPDATE memory_suppressions
                SET is_active = 0, lifted_at = ?, lifted_by = ?,
                    lifted_approval_id = ?, lifted_reason = ?, updated_at = ?
                WHERE suppression_id = ?
                """,
                (now, actor_id, lift_appr_id, reason, now, sup_id),
            )
            return {"action": "unsuppress_memory", "suppression_id": sup_id}

        if ptype in (ProposalType.PROMOTE_TO_EARTH, ProposalType.SUPERSEDE_EARTH):
            content = validate_non_empty_str(
                payload.get("content"), "proposed_payload.content"
            )
            category = validate_non_empty_str(
                payload.get("category") or "general", "proposed_payload.category"
            )
            trust_level = validate_non_empty_str(
                payload.get("trust_level") or "verified", "proposed_payload.trust_level"
            )
            memory_id = f"mem_{uuid.uuid4().hex}"
            prov_id = f"prov_{uuid.uuid4().hex}"
            earth_appr_id = f"appr_{uuid.uuid4().hex}"
            content_hash = _sha256_text(content)

            if ptype is ProposalType.SUPERSEDE_EARTH:
                old_row = conn.execute(
                    "SELECT memory_id, logical_memory_id, topic_key, version FROM earth WHERE memory_id = ?",
                    (tid,),
                ).fetchone()
                assert old_row is not None
                logical_memory_id = old_row["logical_memory_id"]
                version = int(old_row["version"]) + 1
                eff_topic = proposal.topic_key or old_row["topic_key"]
                old_id: str | None = old_row["memory_id"]
            else:
                logical_memory_id = f"lmem_{uuid.uuid4().hex}"
                version = 1
                eff_topic = proposal.topic_key
                old_id = None

            conn.execute(
                """
                INSERT INTO provenance (
                    provenance_id, source_type, origin, agent_id,
                    verification_method, verified_at, created_at
                ) VALUES (?, 'proposal_promotion', 'governance', ?, 'qc_review', ?, ?)
                """,
                (prov_id, actor_id, now, now),
            )
            conn.execute(
                """
                INSERT INTO approvals (
                    approval_id, actor_id, decision, target_table,
                    target_id, reason, timestamp
                ) VALUES (?, ?, 'approved', 'earth', ?, ?, ?)
                """,
                (earth_appr_id, actor_id, memory_id, reason, now),
            )
            conn.execute(
                """
                INSERT INTO earth (
                    memory_id, logical_memory_id, topic_key, content, content_hash,
                    category, trust_level, confidence, verification_status, version,
                    is_deleted, provenance_id, approval_id, created_at, updated_at,
                    superseded_by
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'verified', ?, 0, ?, ?, ?, ?, NULL)
                """,
                (
                    memory_id,
                    logical_memory_id,
                    eff_topic,
                    content,
                    content_hash,
                    category,
                    trust_level,
                    proposal.confidence,
                    version,
                    prov_id,
                    earth_appr_id,
                    now,
                    now,
                ),
            )
            if old_id is not None:
                conn.execute(
                    "UPDATE earth SET superseded_by = ?, updated_at = ? WHERE memory_id = ?",
                    (memory_id, now, old_id),
                )
            return {"action": ptype.value, "memory_id": memory_id}

        if ptype is ProposalType.RETIRE_MEMORY:
            if dim == "earth":
                conn.execute(
                    "UPDATE earth SET is_deleted = 1, updated_at = ? WHERE memory_id = ?",
                    (now, tid),
                )
            elif dim == "water":
                conn.execute(
                    "UPDATE water SET is_deleted = 1 WHERE event_id = ?",
                    (tid,),
                )
            else:
                conn.execute(
                    "UPDATE air_edges SET is_deleted = 1, updated_at = ? WHERE edge_id = ?",
                    (now, tid),
                )
            return {"action": "retire_memory", "target_dimension": dim, "target_id": tid}

        # FLAG_CONTRADICTION
        conflict_aud_id = f"aud_{uuid.uuid4().hex}"
        conn.execute(
            """
            INSERT INTO audit_events (
                audit_id, actor_id, event_type, target_id, details_json, timestamp
            ) VALUES (?, ?, 'conflict_detected', ?, ?, ?)
            """,
            (
                conflict_aud_id,
                actor_id,
                tid,
                json.dumps(
                    {
                        "proposal_id": proposal.proposal_id,
                        "reason": reason,
                        "target_dimension": dim,
                    },
                    sort_keys=True,
                ),
                now,
            ),
        )
        return {"action": "flag_contradiction", "audit_id": conflict_aud_id}

    def _decide_proposal(
        self,
        *,
        operation_type: str,
        decision: str,
        request_id: str,
        proposal_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
    ) -> GovernanceProposalRecord:
        def _execute(conn: sqlite3.Connection) -> GovernanceProposalRecord:
            try:
                (
                    clean_actor,
                    resolved_role,
                    clean_prop_id,
                    clean_decision,
                    clean_reason,
                ) = self.firewall.authorize_proposal_decide(
                    request_id=request_id,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    proposal_id=proposal_id,
                    decision=decision,
                    reason=reason,
                )
            except FirewallViolationError as exc:
                self._record_firewall_block(
                    conn,
                    actor_id=actor_id,
                    actor_role=actor_role,
                    operation_type=operation_type,
                    target_id=proposal_id if isinstance(proposal_id, str) else None,
                    reason=str(exc),
                    request_id=request_id,
                )
                raise

            clean_request_id = validate_non_empty_str(request_id, "request_id")
            payload_hash = _compute_payload_hash(
                operation_type,
                {
                    "actor_id": clean_actor,
                    "actor_role": resolved_role.value,
                    "decision": clean_decision,
                    "proposal_id": clean_prop_id,
                    "reason": clean_reason,
                },
            )

            conn.execute("BEGIN IMMEDIATE;")
            try:
                replay = self._check_idempotency(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    payload_hash=payload_hash,
                )
                if replay is not None:
                    rec = self._fetch_proposal_row(conn, replay.result_id)
                    conn.execute("ROLLBACK;")
                    return rec

                row = conn.execute(
                    "SELECT * FROM governance_proposals WHERE proposal_id = ?",
                    (clean_prop_id,),
                ).fetchone()
                if row is None:
                    raise ValidationError(
                        f"Governance proposal {clean_prop_id!r} does not exist"
                    )
                proposal = _row_to_proposal(row)
                if proposal.status is not ProposalStatus.PENDING:
                    raise ImmutabilityError(
                        f"Governance proposal {clean_prop_id!r} is already terminal "
                        f"(status={proposal.status.value!r})"
                    )

                now = utc_now_iso()
                decision_approval_id = f"appr_{uuid.uuid4().hex}"
                audit_id = f"aud_{uuid.uuid4().hex}"
                action_result: dict[str, Any] = {}

                if clean_decision == "approved":
                    # Phase 2 dual-phase validation inside BEGIN IMMEDIATE
                    self._validate_void_target_active(
                        conn,
                        dimension=proposal.target_dimension,
                        record_id=proposal.target_id,
                    )
                    self._validate_evidence_ids_exist(conn, proposal.evidence_ids)
                    action_result = self._execute_approved_proposal_action(
                        conn,
                        proposal=proposal,
                        actor_id=clean_actor,
                        reason=clean_reason,
                        now=now,
                    )

                conn.execute(
                    """
                    INSERT INTO approvals (
                        approval_id, actor_id, decision, target_table,
                        target_id, reason, timestamp
                    ) VALUES (?, ?, ?, 'governance_proposals', ?, ?, ?)
                    """,
                    (
                        decision_approval_id,
                        clean_actor,
                        clean_decision,
                        clean_prop_id,
                        clean_reason,
                        now,
                    ),
                )

                conn.execute(
                    """
                    UPDATE governance_proposals
                    SET status = ?,
                        decision_approval_id = ?,
                        decision_reason = ?,
                        decided_at = ?,
                        updated_at = ?
                    WHERE proposal_id = ?
                    """,
                    (
                        clean_decision,
                        decision_approval_id,
                        clean_reason,
                        now,
                        now,
                        clean_prop_id,
                    ),
                )

                event_type = (
                    "governance_proposal_approved"
                    if clean_decision == "approved"
                    else "governance_proposal_rejected"
                )
                audit_details = {
                    "action_result": action_result,
                    "actor_role": resolved_role.value,
                    "decision": clean_decision,
                    "decision_approval_id": decision_approval_id,
                    "reason": clean_reason,
                    "request_id": clean_request_id,
                }
                conn.execute(
                    """
                    INSERT INTO audit_events (
                        audit_id, actor_id, event_type, target_id,
                        details_json, timestamp
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        audit_id,
                        clean_actor,
                        event_type,
                        clean_prop_id,
                        json.dumps(audit_details, sort_keys=True),
                        now,
                    ),
                )

                details = {
                    "action_result": action_result,
                    "audit_id": audit_id,
                    "decision_approval_id": decision_approval_id,
                    "status": clean_decision,
                }
                self._insert_write_request(
                    conn,
                    request_id=clean_request_id,
                    operation_type=operation_type,
                    actor_id=clean_actor,
                    payload_hash=payload_hash,
                    result_table="governance_proposals",
                    result_id=clean_prop_id,
                    details=details,
                    committed_at=now,
                )
                updated_row = conn.execute(
                    "SELECT * FROM governance_proposals WHERE proposal_id = ?",
                    (clean_prop_id,),
                ).fetchone()
                conn.execute("COMMIT;")
                return _row_to_proposal(updated_row)
            except Memory5DError:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
            except sqlite3.IntegrityError as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite integrity error during {operation_type}: {exc}"
                ) from exc
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"SQLite error during {operation_type}: {exc}"
                ) from exc

        return self._submit_write(_execute)

    def approve_proposal(
        self,
        *,
        request_id: str,
        proposal_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
    ) -> GovernanceProposalRecord:
        """Approve a pending governance proposal and execute its bound action atomically (qc_agent/human only)."""
        return self._decide_proposal(
            operation_type="approve_proposal",
            decision="approved",
            request_id=request_id,
            proposal_id=proposal_id,
            actor_id=actor_id,
            actor_role=actor_role,
            reason=reason,
        )

    def reject_proposal(
        self,
        *,
        request_id: str,
        proposal_id: str,
        actor_id: str,
        actor_role: ActorRole | str,
        reason: str,
    ) -> GovernanceProposalRecord:
        """Reject a pending governance proposal with a bound approval ledger entry (qc_agent/human only)."""
        return self._decide_proposal(
            operation_type="reject_proposal",
            decision="rejected",
            request_id=request_id,
            proposal_id=proposal_id,
            actor_id=actor_id,
            actor_role=actor_role,
            reason=reason,
        )

    # ------------------------------------------------------------------
    # Concurrent Read-Only API (Read-Path Purity: PRAGMA query_only = ON)
    # ------------------------------------------------------------------
    def get_earth(
        self,
        memory_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> EarthRecord | None:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM earth WHERE memory_id = ?",
                (memory_id,),
            ).fetchone()
            return _row_to_earth(row) if row is not None else None

    def get_active_earth_by_topic(
        self,
        topic_key: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> EarthRecord | None:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            row = conn.execute(
                """
                SELECT * FROM earth
                WHERE topic_key = ? AND superseded_by IS NULL AND is_deleted = 0
                ORDER BY version DESC
                LIMIT 1
                """,
                (topic_key,),
            ).fetchone()
            return _row_to_earth(row) if row is not None else None

    def list_active_earth(
        self,
        *,
        category: str | None = None,
        limit: int = 100,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[EarthRecord]:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            if category is not None:
                rows = conn.execute(
                    """
                    SELECT * FROM earth
                    WHERE superseded_by IS NULL AND is_deleted = 0 AND category = ?
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    (category, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM earth
                    WHERE superseded_by IS NULL AND is_deleted = 0
                    ORDER BY created_at DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
            return [_row_to_earth(r) for r in rows]

    def get_earth_lineage(
        self,
        logical_memory_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[EarthRecord]:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            rows = conn.execute(
                """
                SELECT * FROM earth
                WHERE logical_memory_id = ?
                ORDER BY version ASC
                """,
                (logical_memory_id,),
            ).fetchall()
            return [_row_to_earth(r) for r in rows]

    def get_water(
        self,
        event_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> WaterRecord | None:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM water WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return _row_to_water(row) if row is not None else None

    def list_water(
        self,
        *,
        session_id: str | None = None,
        include_deleted: bool = False,
        limit: int = 100,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[WaterRecord]:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            clauses: list[str] = []
            params: list[Any] = []
            if not include_deleted:
                clauses.append("is_deleted = 0")
            if session_id is not None:
                clauses.append("session_id = ?")
                params.append(session_id)
            where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = conn.execute(
                f"SELECT * FROM water {where_sql} ORDER BY timestamp DESC LIMIT ?",
                params,
            ).fetchall()
            return [_row_to_water(r) for r in rows]

    def get_air_edge_by_id(
        self,
        edge_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> AirEdgeRecord | None:
        """Direct read-only lookup of an Air edge by ID (mode=ro, query_only=ON)."""
        assert_read_authority(actor_id, actor_role)
        clean_edge_id = validate_non_empty_str(edge_id, "edge_id")
        with self._read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM air_edges WHERE edge_id = ?",
                (clean_edge_id,),
            ).fetchone()
            return _row_to_air_edge(row) if row is not None else None

    def list_air_edges_for_endpoint(
        self,
        dimension: str,
        record_id: str,
        *,
        edge_types: Sequence[AirEdgeType | str] | None = None,
        verification_statuses: Sequence[VerificationStatus | str] | None = None,
        include_deleted: bool = False,
        include_disputed: bool = False,
        limit: int = 50,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> tuple[AirEdgeRecord, ...]:
        """Direct read-only endpoint lookup for Air edges (NO BFS / NO traversal).

        - Uses pooled mode=ro / PRAGMA query_only = ON connections exclusively.
        - Deterministic ordering: created_at DESC, edge_id ASC with SQL LIMIT.
        - Fail-closed RBAC: include_disputed=True (or requesting 'disputed' status)
          is restricted strictly to qc_agent and human (AuthorizationError otherwise).
        """
        clean_actor, resolved_role = assert_read_authority(actor_id, actor_role)
        clean_dim = validate_air_dimension(dimension, "dimension")
        clean_record_id = validate_non_empty_str(record_id, "record_id")

        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 500:
            raise ValidationError("limit must be an integer between 1 and 500")

        normalized_edge_types: tuple[AirEdgeType, ...] | None = None
        if edge_types is not None:
            if isinstance(edge_types, (str, bytes)):
                raise ValidationError(
                    "edge_types must be a sequence of AirEdgeType values, not a bare string"
                )
            normalized_edge_types = tuple(
                validate_air_edge_type(t) for t in edge_types
            )

        normalized_statuses: tuple[VerificationStatus, ...] | None = None
        if verification_statuses is not None:
            if isinstance(verification_statuses, (str, bytes)):
                raise ValidationError(
                    "verification_statuses must be a sequence of VerificationStatus values, not a bare string"
                )
            normalized_statuses = tuple(
                _normalize_verification_status(s) for s in verification_statuses
            )

        disputed_requested = bool(include_disputed) or (
            normalized_statuses is not None
            and VerificationStatus.DISPUTED in normalized_statuses
        )
        if disputed_requested:
            assert_disputed_air_read_authority(clean_actor, resolved_role)

        if normalized_edge_types is not None and len(normalized_edge_types) == 0:
            return ()
        if normalized_statuses is not None and len(normalized_statuses) == 0:
            return ()

        clauses: list[str] = []
        params: list[Any] = []

        if clean_dim == "earth":
            clauses.append("(src_earth_id = ? OR dst_earth_id = ?)")
        else:
            clauses.append("(src_water_id = ? OR dst_water_id = ?)")
        params.extend([clean_record_id, clean_record_id])

        if not include_deleted:
            clauses.append("is_deleted = 0")

        if normalized_statuses is not None:
            status_vals = sorted({s.value for s in normalized_statuses})
            placeholders = ", ".join("?" for _ in status_vals)
            clauses.append(f"verification_status IN ({placeholders})")
            params.extend(status_vals)
        else:
            if include_disputed:
                clauses.append(
                    "verification_status IN ('verified', 'unverified', 'disputed')"
                )
            else:
                clauses.append("verification_status IN ('verified', 'unverified')")

        if normalized_edge_types is not None:
            type_vals = sorted({t.value for t in normalized_edge_types})
            placeholders = ", ".join("?" for _ in type_vals)
            clauses.append(f"edge_type IN ({placeholders})")
            params.extend(type_vals)

        where_sql = " AND ".join(clauses)
        params.append(limit)

        with self._read_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM air_edges
                WHERE {where_sql}
                ORDER BY created_at DESC, edge_id ASC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return tuple(_row_to_air_edge(r) for r in rows)

    def get_suppression_by_id(
        self,
        suppression_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> MemorySuppressionRecord | None:
        """Direct read-only lookup of a memory suppression overlay by ID."""
        assert_read_authority(actor_id, actor_role)
        clean_id = validate_non_empty_str(suppression_id, "suppression_id")
        with self._read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM memory_suppressions WHERE suppression_id = ?",
                (clean_id,),
            ).fetchone()
            return _row_to_suppression(row) if row is not None else None

    def list_suppressions(
        self,
        *,
        active_only: bool = True,
        target_dimension: str | None = None,
        target_id: str | None = None,
        limit: int = 50,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> tuple[MemorySuppressionRecord, ...]:
        """Direct read-only listing of memory suppressions (mode=ro, bounded LIMIT)."""
        assert_read_authority(actor_id, actor_role)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 500:
            raise ValidationError("limit must be an integer between 1 and 500")

        clauses: list[str] = []
        params: list[Any] = []
        if active_only:
            clauses.append("is_active = 1")
        if target_dimension is not None:
            clean_dim = validate_void_dimension(target_dimension, "target_dimension")
            col = "earth_id" if clean_dim == "earth" else ("water_id" if clean_dim == "water" else "air_edge_id")
            clauses.append(f"{col} IS NOT NULL")
            if target_id is not None:
                clauses.append(f"{col} = ?")
                params.append(validate_non_empty_str(target_id, "target_id"))
        elif target_id is not None:
            clean_tid = validate_non_empty_str(target_id, "target_id")
            clauses.append("(earth_id = ? OR water_id = ? OR air_edge_id = ?)")
            params.extend([clean_tid, clean_tid, clean_tid])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._read_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM memory_suppressions
                {where_sql}
                ORDER BY created_at DESC, suppression_id ASC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return tuple(_row_to_suppression(r) for r in rows)

    def get_proposal_by_id(
        self,
        proposal_id: str,
        *,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> GovernanceProposalRecord | None:
        """Direct read-only lookup of a governance proposal by ID."""
        assert_read_authority(actor_id, actor_role)
        clean_id = validate_non_empty_str(proposal_id, "proposal_id")
        with self._read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM governance_proposals WHERE proposal_id = ?",
                (clean_id,),
            ).fetchone()
            return _row_to_proposal(row) if row is not None else None

    def list_proposals(
        self,
        *,
        status: ProposalStatus | str | None = None,
        proposal_type: ProposalType | str | None = None,
        target_dimension: str | None = None,
        limit: int = 50,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> tuple[GovernanceProposalRecord, ...]:
        """Direct read-only listing of governance proposals ordered by priority DESC, created_at ASC."""
        assert_read_authority(actor_id, actor_role)
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 500:
            raise ValidationError("limit must be an integer between 1 and 500")

        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(validate_proposal_status(status).value)
        if proposal_type is not None:
            clauses.append("proposal_type = ?")
            params.append(validate_proposal_type(proposal_type).value)
        if target_dimension is not None:
            clauses.append("target_dimension = ?")
            params.append(validate_void_dimension(target_dimension, "target_dimension"))

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        with self._read_connection() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM governance_proposals
                {where_sql}
                ORDER BY priority DESC, created_at ASC, proposal_id ASC
                LIMIT ?
                """,
                params,
            ).fetchall()
            return tuple(_row_to_proposal(r) for r in rows)

    def list_audit_events(
        self,
        *,
        event_type: str | None = None,
        target_id: str | None = None,
        limit: int = 100,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[AuditEvent]:
        assert_read_authority(actor_id, actor_role)
        with self._read_connection() as conn:
            clauses: list[str] = []
            params: list[Any] = []
            if event_type is not None:
                clauses.append("event_type = ?")
                params.append(event_type)
            if target_id is not None:
                clauses.append("target_id = ?")
                params.append(target_id)
            where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = conn.execute(
                f"SELECT * FROM audit_events {where_sql} ORDER BY timestamp DESC LIMIT ?",
                params,
            ).fetchall()
            return [_row_to_audit(r) for r in rows]

    @staticmethod
    def _resolve_telemetry_mode(mode: TelemetryMode | str) -> TelemetryMode:
        if isinstance(mode, TelemetryMode):
            return mode
        if isinstance(mode, str):
            normalized = mode.strip().lower()
            try:
                return TelemetryMode(normalized)
            except ValueError:
                pass
        raise ValidationError(
            f"Invalid telemetry_mode {mode!r}; expected one of 'sync', 'batched', 'deferred'"
        )

    @staticmethod
    def _make_telemetry_batch_job(
        contexts: Sequence[FireContext],
    ) -> Callable[[sqlite3.Connection], int]:
        def _execute(conn: sqlite3.Connection) -> int:
            if not contexts:
                return 0
            conn.execute("BEGIN IMMEDIATE;")
            try:
                for ctx in contexts:
                    conn.execute(
                        """
                        INSERT INTO fire_retrieval_log (
                            query_id, agent_role, token_budget, tokens_used,
                            tokenizer_id, timestamp
                        ) VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            ctx.query_id,
                            ctx.agent_role.value,
                            ctx.token_budget,
                            ctx.tokens_used,
                            ctx.tokenizer_id,
                            ctx.timestamp,
                        ),
                    )
                    for item in ctx.all_items:
                        conn.execute(
                            """
                            INSERT INTO fire_retrieval_items (
                                query_id, memory_id, retrieval_rank,
                                relevance_score, source_dimension
                            ) VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                ctx.query_id,
                                item.memory_id,
                                item.retrieval_rank,
                                item.relevance_score,
                                item.source_dimension,
                            ),
                        )
                conn.execute("COMMIT;")
                return len(contexts)
            except sqlite3.Error as exc:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise StorageError(
                    f"Failed to persist Fire retrieval telemetry: {exc}"
                ) from exc

        return _execute

    def _log_fire_retrieval_sync(self, context: FireContext) -> None:
        """Persist fire_retrieval_log + fire_retrieval_items synchronously via the writer queue."""
        self._submit_write(self._make_telemetry_batch_job([context]))

    def _enqueue_fire_telemetry(
        self, context: FireContext, mode: TelemetryMode
    ) -> None:
        """Enqueue Fire telemetry asynchronously without blocking caller on COMMIT."""
        if mode is TelemetryMode.DEFERRED:
            fut = self._enqueue_write_async(self._make_telemetry_batch_job([context]))
            with self._telemetry_lock:
                self._pending_telemetry_futures.append((fut, 1))
            return

        # BATCHED mode: coalesce up to config.telemetry_batch_size into a single transaction
        batch_to_submit: list[FireContext] | None = None
        with self._telemetry_lock:
            self._telemetry_buffer.append(context)
            if len(self._telemetry_buffer) >= self.config.telemetry_batch_size:
                batch_to_submit = list(self._telemetry_buffer)
                self._telemetry_buffer.clear()

        if batch_to_submit is not None:
            fut = self._enqueue_write_async(
                self._make_telemetry_batch_job(batch_to_submit)
            )
            with self._telemetry_lock:
                self._pending_telemetry_futures.append((fut, len(batch_to_submit)))

    def flush_telemetry(self, timeout: float | None = None) -> int:
        """Block until all buffered/queued Fire telemetry rows are committed to SQLite."""
        wait_timeout = (
            timeout if timeout is not None else self.config.write_timeout_seconds
        )
        batch_to_submit: list[FireContext] | None = None
        with self._telemetry_lock:
            if self._telemetry_buffer:
                batch_to_submit = list(self._telemetry_buffer)
                self._telemetry_buffer.clear()

        if batch_to_submit is not None:
            fut = self._enqueue_write_async(
                self._make_telemetry_batch_job(batch_to_submit)
            )
            with self._telemetry_lock:
                self._pending_telemetry_futures.append((fut, len(batch_to_submit)))

        with self._telemetry_lock:
            pending = list(self._pending_telemetry_futures)
            self._pending_telemetry_futures.clear()

        committed_total = 0
        for fut, _ in pending:
            committed_total += fut.result(timeout=wait_timeout)
        return committed_total

    def assemble_fire_context(
        self,
        *,
        query: str,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
        budget: FireBudgetConfig | None = None,
        tokenizer: Tokenizer | None = None,
        earth_candidate_limit: int = 50,
        water_candidate_limit: int = 50,
        telemetry_mode: TelemetryMode | str = TelemetryMode.SYNC,
        verified_only_air: bool = False,
        include_disputed_air: bool = False,
        include_suppressed: bool = False,
        max_air_hops: int = 2,
        max_edges_per_node: int = 10,
        max_total_air_candidates: int = 30,
    ) -> FireContext:
        """Assemble an ephemeral FireContext on a query_only WAL connection and log retrieval.

        - telemetry_mode='sync' (default): waits for SQLite COMMIT and returns
          FireContext(..., telemetry_committed=True).
        - telemetry_mode='batched' | 'deferred': enqueues telemetry without blocking
          on COMMIT and returns FireContext(..., telemetry_committed=False). Call
          flush_telemetry() to block until all queued telemetry rows are committed.
        - include_disputed_air=True and include_suppressed=True are EACH enforced
          independently (strictly qc_agent and human; AuthorizationError otherwise).
        """
        clean_actor, resolved_role = assert_read_authority(actor_id, actor_role)
        if include_disputed_air:
            assert_disputed_air_read_authority(clean_actor, resolved_role)
        if include_suppressed:
            assert_suppressed_read_authority(clean_actor, resolved_role)
        resolved_mode = self._resolve_telemetry_mode(telemetry_mode)

        with self._read_connection() as conn:
            context = self.fire_assembler.assemble(
                conn,
                query=query,
                agent_role=resolved_role,
                budget=budget,
                tokenizer=tokenizer,
                earth_candidate_limit=earth_candidate_limit,
                water_candidate_limit=water_candidate_limit,
                verified_only_air=verified_only_air,
                include_disputed_air=include_disputed_air,
                include_suppressed=include_suppressed,
                max_air_hops=max_air_hops,
                max_edges_per_node=max_edges_per_node,
                max_total_air_candidates=max_total_air_candidates,
            )

        if resolved_mode is TelemetryMode.SYNC:
            self._log_fire_retrieval_sync(context)
            return replace(context, telemetry_committed=True)

        self._enqueue_fire_telemetry(context, resolved_mode)
        return context

    def search_earth_fts(
        self,
        query: str,
        *,
        limit: int = 20,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[EarthRecord]:
        assert_read_authority(actor_id, actor_role)
        fts_query = sanitize_fts5_query(query)
        if fts_query is None:
            return []
        with self._read_connection() as conn:
            rows = conn.execute(
                """
                SELECT e.*
                FROM earth_fts f
                JOIN earth e ON e.memory_id = f.memory_id
                WHERE earth_fts MATCH ?
                  AND e.superseded_by IS NULL
                  AND e.is_deleted = 0
                ORDER BY bm25(earth_fts) ASC, e.version DESC, e.created_at DESC
                LIMIT ?
                """,
                (fts_query, limit),
            ).fetchall()
            return [_row_to_earth(r) for r in rows]

    def search_water_fts(
        self,
        query: str,
        *,
        limit: int = 20,
        actor_id: str = "reader",
        actor_role: ActorRole | str = ActorRole.AGENT,
    ) -> list[WaterRecord]:
        assert_read_authority(actor_id, actor_role)
        fts_query = sanitize_fts5_query(query)
        if fts_query is None:
            return []
        with self._read_connection() as conn:
            rows = conn.execute(
                """
                SELECT w.*
                FROM water_fts f
                JOIN water w ON w.event_id = f.event_id
                WHERE water_fts MATCH ?
                  AND w.is_deleted = 0
                ORDER BY bm25(water_fts) ASC, w.timestamp DESC
                LIMIT ?
                """,
                (fts_query, limit),
            ).fetchall()
            return [_row_to_water(r) for r in rows]

    def check_integrity(self) -> tuple[bool, list[str]]:
        """Run PRAGMA integrity_check on a read-only WAL connection."""
        with self._read_connection() as conn:
            return _check_integrity(conn)

    def backup_database(self, dest_path: Path | str) -> Path:
        """Create a safe online WAL backup without copying raw .db files."""
        if self._closed:
            raise StorageError("MemoryRouter is closed")
        return _backup_database(
            self.config.resolved_db_path,
            dest_path,
            busy_timeout_ms=self.config.busy_timeout_ms,
        )
