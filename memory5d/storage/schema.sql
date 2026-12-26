-- =============================================================================
-- Penteract Core v1.2 — Canonical SQLite Schema, FTS5, Air & Dual Triggers
-- Package: memory5d | Schema Version: 1.2.0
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
    ('schema_version',       '1.3.1',   strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('embedding_model',      'none',    strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('index_version',        'fts5-v1', strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ('last_integrity_check', 'pending', strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));

-- -----------------------------------------------------------------------------
-- 10. schema_migrations (append-only forward migration ledger — added in 1.1.0)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS schema_migrations (
    version      TEXT PRIMARY KEY,
    description  TEXT NOT NULL,
    checksum     TEXT NOT NULL,
    applied_at   TEXT NOT NULL,
    execution_ms INTEGER NOT NULL CHECK (execution_ms >= 0),
    status       TEXT NOT NULL CHECK (status = 'applied')
);

-- -----------------------------------------------------------------------------
-- 11. air_edges (Air associative graph — added in 1.2.0)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS air_edges (
    edge_id             TEXT PRIMARY KEY,
    src_earth_id        TEXT REFERENCES earth(memory_id),
    src_water_id        TEXT REFERENCES water(event_id),
    dst_earth_id        TEXT REFERENCES earth(memory_id),
    dst_water_id        TEXT REFERENCES water(event_id),
    edge_type           TEXT NOT NULL CHECK (
                            edge_type IN ('causes', 'fixes', 'corrects', 'contradicts', 'supports', 'relates_to')
                        ),
    rationale           TEXT NOT NULL,
    confidence          REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    verification_status TEXT NOT NULL CHECK (
                            verification_status IN ('unverified', 'verified', 'disputed', 'rejected')
                        ),
    provenance_id       TEXT NOT NULL REFERENCES provenance(provenance_id),
    approval_id         TEXT REFERENCES approvals(approval_id),
    is_deleted          INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    CHECK ((src_earth_id IS NOT NULL) + (src_water_id IS NOT NULL) = 1),
    CHECK ((dst_earth_id IS NOT NULL) + (dst_water_id IS NOT NULL) = 1),
    CHECK (src_earth_id IS NULL OR length(src_earth_id) > 0),
    CHECK (src_water_id IS NULL OR length(src_water_id) > 0),
    CHECK (dst_earth_id IS NULL OR length(dst_earth_id) > 0),
    CHECK (dst_water_id IS NULL OR length(dst_water_id) > 0),
    CHECK (
        NOT (src_earth_id IS NOT NULL AND src_earth_id = dst_earth_id)
        AND NOT (src_water_id IS NOT NULL AND src_water_id = dst_water_id)
    ),
    CHECK (verification_status != 'verified' OR approval_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_air_src_earth
    ON air_edges(src_earth_id, is_deleted)
    WHERE src_earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_src_water
    ON air_edges(src_water_id, is_deleted)
    WHERE src_water_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_dst_earth
    ON air_edges(dst_earth_id, is_deleted)
    WHERE dst_earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_air_dst_water
    ON air_edges(dst_water_id, is_deleted)
    WHERE dst_water_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_air_edges_unique_active
    ON air_edges (
        COALESCE(src_earth_id, ''),
        COALESCE(src_water_id, ''),
        COALESCE(dst_earth_id, ''),
        COALESCE(dst_water_id, ''),
        edge_type
    )
    WHERE is_deleted = 0;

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

-- schema_migrations: append-only ledger (added in 1.1.0)
CREATE TRIGGER IF NOT EXISTS trg_schema_migrations_no_update
BEFORE UPDATE ON schema_migrations
BEGIN
    SELECT RAISE(ABORT, 'schema_migrations is an append-only ledger and cannot be updated');
END;

CREATE TRIGGER IF NOT EXISTS trg_schema_migrations_no_delete
BEFORE DELETE ON schema_migrations
BEGIN
    SELECT RAISE(ABORT, 'schema_migrations is an append-only ledger and cannot be deleted');
END;

-- air_edges: immutability, write-once deletion/approval, and approval binding (added in 1.2.0)
CREATE TRIGGER IF NOT EXISTS trg_air_edges_no_delete
BEFORE DELETE ON air_edges
BEGIN
    SELECT RAISE(ABORT, 'air_edges records cannot be hard-deleted; use soft-delete');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_immutable_fields
BEFORE UPDATE ON air_edges
WHEN
    NEW.edge_id       IS NOT OLD.edge_id OR
    NEW.src_earth_id  IS NOT OLD.src_earth_id OR
    NEW.src_water_id  IS NOT OLD.src_water_id OR
    NEW.dst_earth_id  IS NOT OLD.dst_earth_id OR
    NEW.dst_water_id  IS NOT OLD.dst_water_id OR
    NEW.edge_type     IS NOT OLD.edge_type OR
    NEW.rationale     IS NOT OLD.rationale OR
    NEW.provenance_id IS NOT OLD.provenance_id OR
    NEW.created_at    IS NOT OLD.created_at OR
    (OLD.approval_id IS NOT NULL AND NEW.approval_id IS NOT OLD.approval_id) OR
    (OLD.is_deleted = 1 AND NEW.is_deleted != 1)
BEGIN
    SELECT RAISE(ABORT, 'air_edges immutable columns, write-once approval_id, and write-once is_deleted cannot be altered');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_approval_binding_insert
BEFORE INSERT ON air_edges
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'air_edges'
      AND target_id = NEW.edge_id
)
BEGIN
    SELECT RAISE(ABORT, 'air_edges approval_id must reference an approved approvals row targeting this edge_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_air_edges_approval_binding_update
BEFORE UPDATE ON air_edges
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'air_edges'
      AND target_id = NEW.edge_id
)
BEGIN
    SELECT RAISE(ABORT, 'air_edges approval_id must reference an approved approvals row targeting this edge_id');
END;

-- =============================================================================
-- 12. Fifth Dimension: memory_suppressions & governance_proposals (added in 1.3.0)
-- =============================================================================
CREATE TABLE IF NOT EXISTS memory_suppressions (
    suppression_id     TEXT PRIMARY KEY,
    earth_id           TEXT REFERENCES earth(memory_id),
    water_id           TEXT REFERENCES water(event_id),
    air_edge_id        TEXT REFERENCES air_edges(edge_id),
    is_active          INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    reason             TEXT NOT NULL,
    actor_id           TEXT NOT NULL,
    provenance_id      TEXT NOT NULL REFERENCES provenance(provenance_id),
    approval_id        TEXT REFERENCES approvals(approval_id),
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    lifted_at          TEXT,
    lifted_by          TEXT,
    lifted_approval_id TEXT REFERENCES approvals(approval_id),
    lifted_reason      TEXT,
    CHECK ((earth_id IS NOT NULL) + (water_id IS NOT NULL) + (air_edge_id IS NOT NULL) = 1),
    CHECK (earth_id IS NULL OR length(earth_id) > 0),
    CHECK (water_id IS NULL OR length(water_id) > 0),
    CHECK (air_edge_id IS NULL OR length(air_edge_id) > 0),
    CHECK (earth_id IS NULL OR approval_id IS NOT NULL),
    CHECK (earth_id IS NULL OR is_active = 1 OR lifted_approval_id IS NOT NULL),
    CHECK ((is_active = 1 AND lifted_at IS NULL) OR (is_active = 0 AND lifted_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_suppressions_unique_active
    ON memory_suppressions (
        COALESCE(earth_id, ''),
        COALESCE(water_id, ''),
        COALESCE(air_edge_id, '')
    )
    WHERE is_active = 1;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_earth
    ON memory_suppressions(earth_id)
    WHERE is_active = 1 AND earth_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_water
    ON memory_suppressions(water_id)
    WHERE is_active = 1 AND water_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_air
    ON memory_suppressions(air_edge_id)
    WHERE is_active = 1 AND air_edge_id IS NOT NULL;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_no_delete
BEFORE DELETE ON memory_suppressions
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions records cannot be hard-deleted; lift suppression instead');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_immutable_fields
BEFORE UPDATE ON memory_suppressions
WHEN
    NEW.suppression_id IS NOT OLD.suppression_id OR
    NEW.earth_id       IS NOT OLD.earth_id OR
    NEW.water_id       IS NOT OLD.water_id OR
    NEW.air_edge_id    IS NOT OLD.air_edge_id OR
    NEW.reason         IS NOT OLD.reason OR
    NEW.actor_id       IS NOT OLD.actor_id OR
    NEW.provenance_id  IS NOT OLD.provenance_id OR
    NEW.approval_id    IS NOT OLD.approval_id OR
    NEW.created_at     IS NOT OLD.created_at OR
    (OLD.is_active = 0 AND NEW.is_active != 0) OR
    (OLD.lifted_at IS NOT NULL AND NEW.lifted_at IS NOT OLD.lifted_at) OR
    (OLD.lifted_by IS NOT NULL AND NEW.lifted_by IS NOT OLD.lifted_by) OR
    (OLD.lifted_approval_id IS NOT NULL AND NEW.lifted_approval_id IS NOT OLD.lifted_approval_id) OR
    (OLD.lifted_reason IS NOT NULL AND NEW.lifted_reason IS NOT OLD.lifted_reason)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions immutable fields and write-once lift/is_active semantics cannot be altered');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_verified_air_insert
BEFORE INSERT ON memory_suppressions
WHEN NEW.air_edge_id IS NOT NULL
  AND NEW.approval_id IS NULL
  AND EXISTS (
      SELECT 1 FROM air_edges
      WHERE edge_id = NEW.air_edge_id
        AND verification_status = 'verified'
  )
BEGIN
    SELECT RAISE(ABORT, 'suppressing a verified air_edge requires a non-NULL approval_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_verified_air_lift
BEFORE UPDATE ON memory_suppressions
WHEN NEW.air_edge_id IS NOT NULL
  AND NEW.is_active = 0
  AND NEW.lifted_approval_id IS NULL
  AND EXISTS (
      SELECT 1 FROM air_edges
      WHERE edge_id = NEW.air_edge_id
        AND verification_status = 'verified'
  )
BEGIN
    SELECT RAISE(ABORT, 'lifting a suppression on a verified air_edge requires a non-NULL lifted_approval_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_approval_binding_insert
BEFORE INSERT ON memory_suppressions
WHEN NEW.approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.approval_id
      AND decision = 'approved'
      AND target_table = 'memory_suppressions'
      AND target_id = NEW.suppression_id
)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions approval_id must reference an approved approvals row targeting this suppression_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_memory_suppressions_approval_binding_update
BEFORE UPDATE ON memory_suppressions
WHEN NEW.lifted_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.lifted_approval_id
      AND decision = 'approved'
      AND target_table = 'memory_suppressions'
      AND target_id = NEW.suppression_id
)
BEGIN
    SELECT RAISE(ABORT, 'memory_suppressions lifted_approval_id must reference an approved approvals row targeting this suppression_id');
END;

CREATE TABLE IF NOT EXISTS governance_proposals (
    proposal_id           TEXT PRIMARY KEY,
    proposal_type         TEXT NOT NULL CHECK (
                              proposal_type IN (
                                  'promote_to_earth',
                                  'supersede_earth',
                                  'suppress_memory',
                                  'unsuppress_memory',
                                  'retire_memory',
                                  'verify_air_edge',
                                  'flag_contradiction'
                              )
                          ),
    dedup_hash            TEXT NOT NULL,
    topic_key             TEXT,
    target_dimension      TEXT NOT NULL CHECK (target_dimension IN ('earth', 'water', 'air')),
    target_id             TEXT NOT NULL CHECK (length(target_id) > 0),
    evidence_ids_json     TEXT NOT NULL,
    proposed_payload_json TEXT NOT NULL,
    confidence            REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    priority              INTEGER NOT NULL DEFAULT 50 CHECK (priority >= 0 AND priority <= 100),
    status                TEXT NOT NULL DEFAULT 'pending' CHECK (
                              status IN ('pending', 'approved', 'rejected', 'expired', 'superseded')
                          ),
    proposer_id           TEXT NOT NULL,
    proposer_role         TEXT NOT NULL,
    provenance_id         TEXT NOT NULL REFERENCES provenance(provenance_id),
    decision_approval_id  TEXT REFERENCES approvals(approval_id),
    decision_reason       TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL,
    decided_at            TEXT,
    CHECK (
        (proposal_type = 'promote_to_earth' AND target_dimension = 'water')
        OR (proposal_type = 'supersede_earth' AND target_dimension = 'earth')
        OR (proposal_type = 'verify_air_edge' AND target_dimension = 'air')
        OR (proposal_type IN ('suppress_memory', 'unsuppress_memory', 'retire_memory', 'flag_contradiction')
            AND target_dimension IN ('earth', 'water', 'air'))
    ),
    CHECK (status NOT IN ('approved', 'rejected') OR decision_approval_id IS NOT NULL)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_proposals_unique_pending_dedup
    ON governance_proposals(dedup_hash)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_proposals_pending_priority
    ON governance_proposals(status, priority DESC, created_at ASC);

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_no_delete
BEFORE DELETE ON governance_proposals
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals records cannot be hard-deleted');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_immutable_fields
BEFORE UPDATE ON governance_proposals
WHEN
    NEW.proposal_id           IS NOT OLD.proposal_id OR
    NEW.proposal_type         IS NOT OLD.proposal_type OR
    NEW.dedup_hash            IS NOT OLD.dedup_hash OR
    NEW.topic_key             IS NOT OLD.topic_key OR
    NEW.target_dimension      IS NOT OLD.target_dimension OR
    NEW.target_id             IS NOT OLD.target_id OR
    NEW.evidence_ids_json     IS NOT OLD.evidence_ids_json OR
    NEW.proposed_payload_json IS NOT OLD.proposed_payload_json OR
    NEW.confidence            IS NOT OLD.confidence OR
    NEW.priority              IS NOT OLD.priority OR
    NEW.proposer_id           IS NOT OLD.proposer_id OR
    NEW.proposer_role         IS NOT OLD.proposer_role OR
    NEW.provenance_id         IS NOT OLD.provenance_id OR
    NEW.created_at            IS NOT OLD.created_at OR
    (OLD.status != 'pending') OR
    (OLD.decision_approval_id IS NOT NULL AND NEW.decision_approval_id IS NOT OLD.decision_approval_id) OR
    (OLD.decided_at IS NOT NULL AND NEW.decided_at IS NOT OLD.decided_at)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals immutable fields cannot be modified and resolved proposals are terminal');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_approval_binding_insert
BEFORE INSERT ON governance_proposals
WHEN NEW.decision_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.decision_approval_id
      AND target_table = 'governance_proposals'
      AND target_id = NEW.proposal_id
      AND decision = NEW.status
)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals decision_approval_id must reference a matching approvals row targeting this proposal_id');
END;

CREATE TRIGGER IF NOT EXISTS trg_governance_proposals_approval_binding_update
BEFORE UPDATE ON governance_proposals
WHEN NEW.decision_approval_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM approvals
    WHERE approval_id = NEW.decision_approval_id
      AND target_table = 'governance_proposals'
      AND target_id = NEW.proposal_id
      AND decision = NEW.status
)
BEGIN
    SELECT RAISE(ABORT, 'governance_proposals decision_approval_id must reference a matching approvals row targeting this proposal_id');
END;

-- =============================================================================
-- 13. Void-Pass Incremental Cursor Indexes (added in 1.3.1)
-- =============================================================================
CREATE INDEX IF NOT EXISTS idx_water_active_timestamp
    ON water(timestamp ASC, event_id ASC)
    WHERE is_deleted = 0;

CREATE INDEX IF NOT EXISTS idx_earth_active_created_at
    ON earth(created_at ASC, memory_id ASC)
    WHERE superseded_by IS NULL AND is_deleted = 0;
