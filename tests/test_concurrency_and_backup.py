"""Milestone 1 tests: 5-worker concurrent reads/writes and online WAL backup integrity."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import sqlite3
import threading
import time

import pytest

from memory5d import (
    ActorRole,
    MemoryConfig,
    MemoryRouter,
    OperationalTag,
    StorageError,
)
from memory5d.storage.database import check_integrity, open_connection


def test_five_concurrent_workers_zero_locks_and_full_integrity(
    router: MemoryRouter, db_path: Path
) -> None:
    num_workers = 5
    water_per_worker = 15
    earth_per_worker = 5
    barrier = threading.Barrier(num_workers)
    errors: list[BaseException] = []

    def worker(worker_idx: int) -> tuple[int, int, int]:
        barrier.wait()
        w_ok = 0
        e_ok = 0
        reads_ok = 0
        try:
            for i in range(water_per_worker):
                router.ingest_water(
                    request_id=f"req-conc-w-{worker_idx}-{i}",
                    content=f"Worker {worker_idx} water observation #{i} telemetry.",
                    source_agent=f"worker-{worker_idx}",
                    actor_role=ActorRole.DEVELOPER,
                    operational_tags=[OperationalTag.OPTIMAL],
                    session_id=f"sess-{worker_idx}",
                )
                w_ok += 1
                # Interleave concurrent reads on every write
                _ = router.list_water(session_id=f"sess-{worker_idx}", limit=10)
                _ = router.search_water_fts("telemetry", limit=5)
                reads_ok += 2

            for j in range(earth_per_worker):
                router.promote_to_earth(
                    request_id=f"req-conc-e-{worker_idx}-{j}",
                    actor_id=f"qc-{worker_idx}",
                    actor_role=ActorRole.QC_AGENT,
                    topic_key=f"concurrent.topic.{worker_idx}",
                    content=f"Worker {worker_idx} verified truth version {j + 1}.",
                    category="concurrency",
                    reason=f"Concurrent supersession step {j + 1}",
                )
                e_ok += 1
                _ = router.get_active_earth_by_topic(f"concurrent.topic.{worker_idx}")
                _ = router.search_earth_fts("verified", limit=5)
                reads_ok += 2
        except BaseException as exc:
            errors.append(exc)
            raise
        return w_ok, e_ok, reads_ok

    with ThreadPoolExecutor(max_workers=num_workers) as pool:
        futures = [pool.submit(worker, idx) for idx in range(num_workers)]
        results = [f.result() for f in as_completed(futures)]

    assert errors == []
    assert sum(r[0] for r in results) == num_workers * water_per_worker
    assert sum(r[1] for r in results) == num_workers * earth_per_worker
    assert sum(r[2] for r in results) == num_workers * (
        water_per_worker * 2 + earth_per_worker * 2
    )

    # Verify exact committed row counts and single-active-topic invariant per worker
    conn = open_connection(db_path, read_only=True)
    try:
        assert conn.execute("SELECT COUNT(*) FROM water").fetchone()[0] == (
            num_workers * water_per_worker
        )
        assert conn.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == (
            num_workers * earth_per_worker
        )
        assert conn.execute("SELECT COUNT(*) FROM write_requests").fetchone()[0] == (
            num_workers * (water_per_worker + earth_per_worker)
        )
        assert conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0] == (
            num_workers * earth_per_worker
        )
        # Every worker's topic_key must have exactly 1 active record at version == earth_per_worker
        for idx in range(num_workers):
            active_rows = conn.execute(
                """
                SELECT memory_id, version FROM earth
                WHERE topic_key = ? AND superseded_by IS NULL AND is_deleted = 0
                """,
                (f"concurrent.topic.{idx}",),
            ).fetchall()
            assert len(active_rows) == 1
            assert int(active_rows[0]["version"]) == earth_per_worker
    finally:
        conn.close()

    is_ok, messages = router.check_integrity()
    assert is_ok is True
    assert messages == ["ok"]


def test_safe_wal_backup_during_active_writes(
    router: MemoryRouter, tmp_path: Path
) -> None:
    # Seed initial Earth anchor so backup always contains Earth + Water rows
    router.promote_to_earth(
        request_id="req-bak-seed-1",
        actor_id="qc-1",
        actor_role=ActorRole.QC_AGENT,
        topic_key="backup.seed",
        content="Seeded verified anchor prior to concurrent backup.",
        category="backup_test",
        reason="Backup verification seed",
    )

    stop_event = threading.Event()
    writer_errors: list[BaseException] = []
    writes_completed = 0

    def continuous_writer() -> None:
        nonlocal writes_completed
        idx = 0
        try:
            while not stop_event.is_set() and idx < 60:
                router.ingest_water(
                    request_id=f"req-bak-stream-{idx}",
                    content=f"Streaming WAL write #{idx} while backup executes.",
                    source_agent="stream-agent",
                    actor_role=ActorRole.DEVELOPER,
                    operational_tags=[OperationalTag.CRITICAL],
                )
                writes_completed += 1
                idx += 1
                time.sleep(0.002)
        except BaseException as exc:
            writer_errors.append(exc)

    writer_thread = threading.Thread(target=continuous_writer, daemon=True)
    writer_thread.start()

    # Wait briefly until writes are actively flowing, then run safe online WAL backup
    time.sleep(0.02)
    backup_path = tmp_path / "backups" / "penteract_online_backup.db"
    result_path = router.backup_database(backup_path)

    stop_event.set()
    writer_thread.join(timeout=10.0)

    assert writer_errors == []
    assert writes_completed > 0
    assert result_path == backup_path
    assert backup_path.exists()
    # Backup must be completely standalone with no required -wal/-shm sidecars
    assert not Path(f"{backup_path}-wal").exists()
    assert not Path(f"{backup_path}-shm").exists()

    # Open backup completely standalone and verify PRAGMA integrity_check + FK integrity
    standalone = sqlite3.connect(str(backup_path), isolation_level=None)
    try:
        standalone.execute("PRAGMA foreign_keys = ON;")
        is_ok, messages = check_integrity(standalone)
        assert is_ok is True
        assert messages == ["ok"]
        fk_violations = standalone.execute("PRAGMA foreign_key_check;").fetchall()
        assert fk_violations == []
        earth_count = standalone.execute("SELECT COUNT(*) FROM earth").fetchone()[0]
        assert earth_count >= 1
    finally:
        standalone.close()


def test_router_close_drains_and_rejects_subsequent_writes(tmp_path: Path) -> None:
    cfg = MemoryConfig(db_path=tmp_path / "lifecycle.db")
    r = MemoryRouter(cfg)
    res = r.ingest_water(
        request_id="req-life-1",
        content="Committed before close.",
        source_agent="dev-1",
        actor_role=ActorRole.DEVELOPER,
    )
    assert res.result_id.startswith("wat_")
    r.close()
    assert r.is_closed is True

    with pytest.raises(StorageError, match="closed"):
        r.ingest_water(
            request_id="req-life-2",
            content="Should fail after close.",
            source_agent="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
