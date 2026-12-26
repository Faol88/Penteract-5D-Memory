"""Milestone 2 tests: Real subprocess hard-kill crash recovery on Windows."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import textwrap

from memory5d import ActorRole, MemoryConfig, MemoryRouter, OperationalTag
from memory5d.storage.database import check_integrity, open_connection


def test_subprocess_hard_kill_crash_recovery_and_idempotency(tmp_path: Path) -> None:
    """Spawn a real child process, commit acknowledged writes, start an uncommitted
    BEGIN IMMEDIATE transaction, hard-kill with proc.kill() (TerminateProcess on Windows),
    and verify full WAL crash recovery + idempotent replay on restart.
    """
    db_path = tmp_path / "crash_recovery.db"
    manifest_path = tmp_path / "committed_manifest.json"
    worker_script = tmp_path / "crash_child_worker.py"

    worker_script.write_text(
        textwrap.dedent(
            """
            import json
            from pathlib import Path
            import sys
            import time

            from memory5d import ActorRole, MemoryConfig, MemoryRouter, OperationalTag
            from memory5d.storage.database import open_connection, utc_now_iso

            db_path = Path(sys.argv[1])
            manifest_path = Path(sys.argv[2])

            # Keep MemoryRouter open (active WAL) when the process is hard-killed
            router = MemoryRouter(MemoryConfig(db_path=db_path))

            committed = {"water": [], "earth": []}

            # 1. Commit 5 acknowledged Water writes
            for i in range(5):
                req_id = f"req-crash-water-{i}"
                res = router.ingest_water(
                    request_id=req_id,
                    content=f"Acknowledged water log #{i} before crash.",
                    source_agent="worker-crash",
                    actor_role=ActorRole.DEVELOPER,
                    operational_tags=[OperationalTag.CRITICAL],
                    session_id="crash-sess",
                )
                committed["water"].append(
                    {"request_id": req_id, "result_id": res.result_id}
                )

            # 2. Commit 3 acknowledged Earth writes (v1, v2 superseding v1, and another anchor)
            e1 = router.promote_to_earth(
                request_id="req-crash-earth-0",
                actor_id="qc-crash",
                actor_role=ActorRole.QC_AGENT,
                topic_key="crash.anchor",
                content="Crash anchor v1 initial truth.",
                category="durability",
                reason="Pre-crash v1",
            )
            committed["earth"].append(
                {"request_id": "req-crash-earth-0", "result_id": e1.result_id}
            )

            e2 = router.supersede_earth(
                request_id="req-crash-earth-1",
                actor_id="human-crash",
                actor_role=ActorRole.HUMAN,
                supersedes_memory_id=e1.result_id,
                topic_key="crash.anchor",
                content="Crash anchor v2 verified durable truth.",
                category="durability",
                reason="Pre-crash v2 supersession",
            )
            committed["earth"].append(
                {"request_id": "req-crash-earth-1", "result_id": e2.result_id}
            )

            e3 = router.promote_to_earth(
                request_id="req-crash-earth-2",
                actor_id="qc-crash",
                actor_role=ActorRole.QC_AGENT,
                topic_key="crash.secondary",
                content="Secondary verified anchor before hard kill.",
                category="durability",
                reason="Pre-crash secondary anchor",
            )
            committed["earth"].append(
                {"request_id": "req-crash-earth-2", "result_id": e3.result_id}
            )

            manifest_path.write_text(json.dumps(committed), encoding="utf-8")

            # 3. Begin an UNACKNOWLEDGED in-flight transaction holding BEGIN IMMEDIATE
            #    and inserting uncommitted rows into provenance, approvals, earth, water.
            inflight = open_connection(db_path, read_only=False)
            now = utc_now_iso()
            inflight.execute("BEGIN IMMEDIATE;")
            inflight.execute(
                '''
                INSERT INTO provenance (
                    provenance_id, source_type, origin, agent_id,
                    verification_method, verified_at, created_at
                ) VALUES ('prov_uncommitted_crash', 'crash_test', 'inflight', 'qc-crash', 'qc', ?, ?)
                ''',
                (now, now),
            )
            inflight.execute(
                '''
                INSERT INTO approvals (
                    approval_id, actor_id, decision, target_table,
                    target_id, reason, timestamp
                ) VALUES ('appr_uncommitted_crash', 'qc-crash', 'approved', 'earth', 'mem_uncommitted_crash', 'never committed', ?)
                ''',
                (now,),
            )
            inflight.execute(
                '''
                INSERT INTO earth (
                    memory_id, logical_memory_id, topic_key, content, content_hash,
                    category, trust_level, confidence, verification_status, version,
                    is_deleted, provenance_id, approval_id, created_at, updated_at,
                    superseded_by
                ) VALUES (
                    'mem_uncommitted_crash', 'lmem_uncommitted_crash', 'crash.ghost',
                    'Uncommitted ghost earth record that must roll back.', 'ghosthash',
                    'durability', 'verified', 1.0, 'verified', 1,
                    0, 'prov_uncommitted_crash', 'appr_uncommitted_crash', ?, ?, NULL
                )
                ''',
                (now, now),
            )
            inflight.execute(
                '''
                INSERT INTO water (
                    event_id, content, content_hash, verification_status,
                    operational_tags, source_agent, provenance_id, is_deleted, timestamp
                ) VALUES (
                    'wat_uncommitted_crash', 'Uncommitted ghost water log.', 'ghosthash2',
                    'unverified', '[]', 'worker-crash', 'prov_uncommitted_crash', 0, ?
                )
                ''',
                (now,),
            )

            # Signal parent that acknowledged writes are committed and in-flight tx is active
            print("READY", flush=True)
            time.sleep(60)
            """
        ).strip()
        + "\n",
        encoding="utf-8",
    )

    proc = subprocess.Popen(
        [sys.executable, str(worker_script), str(db_path), str(manifest_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    try:
        assert proc.stdout is not None
        ready_line = proc.stdout.readline().strip()
        if ready_line != "READY":
            stderr_out = proc.stderr.read() if proc.stderr else ""
            raise AssertionError(
                f"Child process failed to reach READY state: stdout={ready_line!r}, stderr={stderr_out!r}"
            )
        # Hard-kill child process immediately (TerminateProcess on Windows — zero cleanup!)
        proc.kill()
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)

    assert proc.returncode != 0
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    # Reopen the database in parent process via MemoryRouter and verify complete recovery
    with MemoryRouter(MemoryConfig(db_path=db_path)) as recovered:
        is_ok, messages = recovered.check_integrity()
        assert is_ok is True
        assert messages == ["ok"]

        # Verify zero foreign-key violations and exact surviving row counts
        conn = open_connection(db_path, read_only=True)
        try:
            assert conn.execute("PRAGMA foreign_key_check;").fetchall() == []
            assert conn.execute("SELECT COUNT(*) FROM water").fetchone()[0] == 5
            assert conn.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == 3
            assert conn.execute("SELECT COUNT(*) FROM provenance").fetchone()[0] == 8
            assert conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0] == 3
            assert conn.execute("SELECT COUNT(*) FROM write_requests").fetchone()[0] == 8

            # Verify 0 uncommitted in-flight rows survived (clean WAL rollback)
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM provenance WHERE provenance_id = 'prov_uncommitted_crash'"
                ).fetchone()[0]
                == 0
            )
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM approvals WHERE approval_id = 'appr_uncommitted_crash'"
                ).fetchone()[0]
                == 0
            )
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM earth WHERE memory_id = 'mem_uncommitted_crash'"
                ).fetchone()[0]
                == 0
            )
            assert (
                conn.execute(
                    "SELECT COUNT(*) FROM water WHERE event_id = 'wat_uncommitted_crash'"
                ).fetchone()[0]
                == 0
            )
        finally:
            conn.close()

        # Verify 100% of acknowledged Water & Earth writes survived intact
        for entry in manifest["water"]:
            rec = recovered.get_water(entry["result_id"])
            assert rec is not None
            assert rec.event_id == entry["result_id"]

        for entry in manifest["earth"]:
            rec = recovered.get_earth(entry["result_id"])
            assert rec is not None
            assert rec.memory_id == entry["result_id"]

        active_anchor = recovered.get_active_earth_by_topic("crash.anchor")
        assert active_anchor is not None
        assert active_anchor.memory_id == manifest["earth"][1]["result_id"]
        assert active_anchor.version == 2

        # Replay acknowledged Water request_id after restart -> idempotent_replay=True, 0 dupes
        replay_w = recovered.ingest_water(
            request_id="req-crash-water-0",
            content="Acknowledged water log #0 before crash.",
            source_agent="worker-crash",
            actor_role=ActorRole.DEVELOPER,
            operational_tags=[OperationalTag.CRITICAL],
            session_id="crash-sess",
        )
        assert replay_w.idempotent_replay is True
        assert replay_w.result_id == manifest["water"][0]["result_id"]

        # Replay acknowledged Earth request_id after restart -> idempotent_replay=True, 0 dupes
        replay_e = recovered.promote_to_earth(
            request_id="req-crash-earth-2",
            actor_id="qc-crash",
            actor_role=ActorRole.QC_AGENT,
            topic_key="crash.secondary",
            content="Secondary verified anchor before hard kill.",
            category="durability",
            reason="Pre-crash secondary anchor",
        )
        assert replay_e.idempotent_replay is True
        assert replay_e.result_id == manifest["earth"][2]["result_id"]

        # Confirm zero duplicates were created by replays
        conn = open_connection(db_path, read_only=True)
        try:
            assert conn.execute("SELECT COUNT(*) FROM water").fetchone()[0] == 5
            assert conn.execute("SELECT COUNT(*) FROM earth").fetchone()[0] == 3
            assert conn.execute("SELECT COUNT(*) FROM provenance").fetchone()[0] == 8
            assert conn.execute("SELECT COUNT(*) FROM approvals").fetchone()[0] == 3
        finally:
            conn.close()

        # Confirm post-recovery Fire retrieval works cleanly (v2 ranked #1, v1 suppressed)
        ctx = recovered.assemble_fire_context(
            query="crash anchor durable",
            actor_id="dev-1",
            actor_role=ActorRole.DEVELOPER,
        )
        returned_earth_ids = [i.memory_id for i in ctx.earth_items]
        assert returned_earth_ids[0] == manifest["earth"][1]["result_id"]
        assert manifest["earth"][0]["result_id"] not in returned_earth_ids
        assert manifest["earth"][2]["result_id"] in returned_earth_ids
        assert "v1 initial truth" not in ctx.rendered_text
