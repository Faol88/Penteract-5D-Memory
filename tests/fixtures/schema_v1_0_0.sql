-- =============================================================================
-- Penteract Core v1 — Canonical SQLite Schema, FTS5 & Dual Immutability Triggers
-- Package: memory5d | Schema Version: 1.0.0
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. provenance (append-only ledger)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS provenance (
    provenance_id       TEXT PRIMARY KEY,
    source_type         TEXT NOT NULL,
    origin              TEXT NOT NULL,
    agent_id            TEXT NOT NULL,
    verification_method TEXT,
    verified_at         TEXT,
    created_at          TEXT NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. approvals (append-only governance ledger)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS approvals (
    approval_id  TEXT PRIMARY KEY,
    actor_id     TEXT NOT NULL,
    decision     TEXT NOT NULL CHECK (decision IN ('approved', 'rejected')),
    target_table TEXT NOT NULL,
    target_id    TEXT NOT NULL,
    reason       TEXT NOT NULL,
    timestamp    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_approvals_target
    ON approvals(target_table, target_id);

-- -----------------------------------------------------------------------------
-- 3. earth (Anchor — immutable verified truth & QC-approved playbooks)
-- NOTE: Do NOT add a UNIQUE partial index on active topic_key; single-active-
-- topic_key is enforced atomically inside BEGIN IMMEDIATE during supersession.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS earth (
    memory_id           TEXT PRIMARY KEY,
    logical_memory_id   TEXT NOT NULL,
    topic_key           TEXT,
    content             TEXT NOT NULL,
    content_hash        TEXT NOT NULL,
    category            TEXT NOT NULL,
    trust_level         TEXT NOT NULL,
    confidence          REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    verification_status TEXT NOT NULL CHECK (verification_status = 'verified'),
    version             INTEGER NOT NULL CHECK (version >= 1),
    is_deleted          INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    provenance_id       TEXT NOT NULL REFERENCES provenance(provenance_id),
    approval_id         TEXT NOT NULL REFERENCES approvals(approval_id),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    superseded_by       TEXT REFERENCES earth(memory_id)
);

CREATE INDEX IF NOT EXISTS idx_earth_topic_key
    ON earth(topic_key);

CREATE INDEX IF NOT EXISTS idx_earth_logical_memory_id
    ON earth(logical_memory_id);

CREATE INDEX IF NOT EXISTS idx_earth_active_lookup
    ON earth(topic_key, superseded_by, is_deleted);

-- -----------------------------------------------------------------------------
-- 4. water (Experience — operational logs, observations, workarounds, claims)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS water (
    event_id            TEXT PRIMARY KEY,
    content             TEXT NOT NULL,
    content_hash        TEXT NOT NULL,
    verification_status TEXT NOT NULL CHECK (verification_status IN ('unverified', 'verified', 'disputed', 'rejected')),
    operational_tags    TEXT NOT NULL DEFAULT '[]',
    source_agent        TEXT NOT NULL,
    task_category       TEXT,
    qc_outcome          TEXT,
    retry_count         INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    session_id          TEXT,
    status              TEXT NOT NULL DEFAULT 'active',
    provenance_id       TEXT NOT NULL REFERENCES provenance(provenance_id),
    is_deleted          INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    timestamp           TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_water_source_agent
    ON water(source_agent);

CREATE INDEX IF NOT EXISTS idx_water_session_id
    ON water(session_id);

CREATE INDEX IF NOT EXISTS idx_water_status
    ON water(status, is_deleted);

-- -----------------------------------------------------------------------------
-- 5. write_requests (append-only idempotency ledger)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS write_requests (
    request_id            TEXT PRIMARY KEY UNIQUE,
    operation_type        TEXT NOT NULL,
    actor_id              TEXT NOT NULL,
    payload_hash          TEXT NOT NULL,
    result_table          TEXT NOT NULL,
    result_id             TEXT NOT NULL,
    response_payload_json TEXT NOT NULL,
    committed_at          TEXT NOT NULL
);

-- -----------------------------------------------------------------------------
-- 6. fire_retrieval_log (append-only retrieval telemetry — used in Milestone 2)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fire_retrieval_log (
    query_id     TEXT PRIMARY KEY,
    agent_role   TEXT NOT NULL,
    token_budget INTEGER NOT NULL,
    tokens_used  INTEGER NOT NULL,
    tokenizer_id TEXT NOT NULL,
    timestamp    TEXT NOT NULL
);

-- -----------------------------------------------------------------------------
-- 7. fire_retrieval_items (append-only relational retrieval items)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fire_retrieval_items (
    query_id         TEXT NOT NULL REFERENCES fire_retrieval_log(query_id),
    memory_id        TEXT NOT NULL,
    retrieval_rank   INTEGER NOT NULL,
    relevance_score  REAL NOT NULL,
    source_dimension TEXT NOT NULL CHECK (source_dimension IN ('earth', 'water', 'air')),
    PRIMARY KEY (query_id, retrieval_rank)
);

-- -----------------------------------------------------------------------------
-- 8. audit_events (append-only security & governance audit ledger)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_events (
    audit_id     TEXT PRIMARY KEY,
    actor_id     TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    target_id    TEXT,
    details_json TEXT NOT NULL DEFAULT '{}',
    timestamp    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_events_type
    ON audit_events(event_type);

CREATE INDEX IF NOT EXISTS idx_audit_events_target
    ON audit_events(target_id);

-- -----------------------------------------------------------------------------
-- 9. system_meta (engine metadata & integrity check state)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS system_meta (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO system_meta (key, value, updated_at)
VALUES
    ('schema_version',       '1.0.0',   strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('embedding_model',      'none',    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('index_version',        'fts5-v1', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('last_integrity_check', 'pending', strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

-- =============================================================================
-- Native FTS5 Virtual Tables & Sync Triggers (zero-ML lexical search)
-- =============================================================================
CREATE VIRTUAL TABLE IF NOT EXISTS earth_fts USING fts5(
    memory_id UNINDEXED,
    topic_key,
    category,
    content
);

CREATE TRIGGER IF NOT EXISTS trg_earth_fts_after_insert
AFTER INSERT ON earth
BEGIN
    INSERT INTO earth_fts(rowid, memory_id, topic_key, category, content)
    VALUES (
        NEW.rowid,
        NEW.memory_id,
        COALESCE(NEW.topic_key, ''),
        NEW.category,
        NEW.content
    );
END;

CREATE VIRTUAL TABLE IF NOT EXISTS water_fts USING fts5(
    event_id UNINDEXED,
    task_category,
    operational_tags,
    content
);

CREATE TRIGGER IF NOT EXISTS trg_water_fts_after_insert
AFTER INSERT ON water
BEGIN
    INSERT INTO water_fts(rowid, event_id, task_category, operational_tags, content)
    VALUES (
        NEW.rowid,
        NEW.event_id,
        COALESCE(NEW.task_category, ''),
        NEW.operational_tags,
        NEW.content
    );
END;

CREATE TRIGGER IF NOT EXISTS trg_water_fts_after_update
AFTER UPDATE ON water
BEGIN
    DELETE FROM water_fts WHERE rowid = OLD.rowid;
    INSERT INTO water_fts(rowid, event_id, task_category, operational_tags, content)
    VALUES (
        NEW.rowid,
        NEW.event_id,
        COALESCE(NEW.task_category, ''),
        NEW.operational_tags,
        NEW.content
    );
END;

-- =============================================================================
-- Mandatory SQLite Immutability & Append-Only Triggers
-- =============================================================================

-- earth: NO hard deletes
CREATE TRIGGER IF NOT EXISTS trg_earth_no_delete
BEFORE DELETE ON earth
BEGIN
    SELECT RAISE(ABORT, 'earth records are immutable and cannot be deleted; use soft_delete_earth');
END;

-- earth: permit updates ONLY to lifecycle fields (superseded_by, is_deleted, updated_at)
-- and enforce write-once semantics on superseded_by (no re-pointing once set, no self-loop).
CREATE TRIGGER IF NOT EXISTS trg_earth_immutable_fields
BEFORE UPDATE ON earth
WHEN
    NEW.memory_id           IS NOT OLD.memory_id OR
    NEW.logical_memory_id   IS NOT OLD.logical_memory_id OR
    NEW.topic_key           IS NOT OLD.topic_key OR
    NEW.content             IS NOT OLD.content OR
    NEW.content_hash        IS NOT OLD.content_hash OR
    NEW.category            IS NOT OLD.category OR
    NEW.trust_level         IS NOT OLD.trust_level OR
    NEW.confidence          IS NOT OLD.confidence OR
    NEW.verification_status IS NOT OLD.verification_status OR
    NEW.version             IS NOT OLD.version OR
    NEW.provenance_id       IS NOT OLD.provenance_id OR
    NEW.approval_id         IS NOT OLD.approval_id OR
    NEW.created_at          IS NOT OLD.created_at OR
    (OLD.superseded_by IS NOT NULL AND NEW.superseded_by IS NOT OLD.superseded_by) OR
    NEW.superseded_by = OLD.memory_id
BEGIN
    SELECT RAISE(ABORT, 'earth factual/lineage columns are immutable and superseded_by is write-once');
END;

-- water: NO hard deletes (soft-delete only)
CREATE TRIGGER IF NOT EXISTS trg_water_no_delete
BEFORE DELETE ON water
BEGIN
    SELECT RAISE(ABORT, 'water records cannot be hard-deleted; use soft-delete');
END;

-- provenance: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_provenance_no_update
BEFORE UPDATE ON provenance
BEGIN
    SELECT RAISE(ABORT, 'provenance is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_provenance_no_delete
BEFORE DELETE ON provenance
BEGIN
    SELECT RAISE(ABORT, 'provenance is an append-only ledger and cannot be deleted');
END;

-- approvals: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_approvals_no_update
BEFORE UPDATE ON approvals
BEGIN
    SELECT RAISE(ABORT, 'approvals is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_approvals_no_delete
BEFORE DELETE ON approvals
BEGIN
    SELECT RAISE(ABORT, 'approvals is an append-only ledger and cannot be deleted');
END;

-- audit_events: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_audit_events_no_update
BEFORE UPDATE ON audit_events
BEGIN
    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_audit_events_no_delete
BEFORE DELETE ON audit_events
BEGIN
    SELECT RAISE(ABORT, 'audit_events is an append-only ledger and cannot be deleted');
END;

-- write_requests: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_write_requests_no_update
BEFORE UPDATE ON write_requests
BEGIN
    SELECT RAISE(ABORT, 'write_requests is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_write_requests_no_delete
BEFORE DELETE ON write_requests
BEGIN
    SELECT RAISE(ABORT, 'write_requests is an append-only ledger and cannot be deleted');
END;

-- fire_retrieval_log: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_fire_retrieval_log_no_update
BEFORE UPDATE ON fire_retrieval_log
BEGIN
    SELECT RAISE(ABORT, 'fire_retrieval_log is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_fire_retrieval_log_no_delete
BEFORE DELETE ON fire_retrieval_log
BEGIN
    SELECT RAISE(ABORT, 'fire_retrieval_log is an append-only ledger and cannot be deleted');
END;

-- fire_retrieval_items: append-only ledger
CREATE TRIGGER IF NOT EXISTS trg_fire_retrieval_items_no_update
BEFORE UPDATE ON fire_retrieval_items
BEGIN
    SELECT RAISE(ABORT, 'fire_retrieval_items is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_fire_retrieval_items_no_delete
BEFORE DELETE ON fire_retrieval_items
BEGIN
    SELECT RAISE(ABORT, 'fire_retrieval_items is an append-only ledger and cannot be deleted');
END;
