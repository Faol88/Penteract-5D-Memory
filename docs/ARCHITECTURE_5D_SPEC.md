# Penteract — Five-Dimensional Architecture Specification (`memory5d`)

> **Document Status:** Authoritative Architectural Blueprint for `v1.2.0` (Air) and `v1.3.0` (Fifth Dimension)  
> **Active Development Workspace:** `A:\Penteract_5D_Development`  
> **Frozen Core Baseline:** `v1.1.1` (`ce8c447`, `schema_version = 1.1.0`, `116/116` Core tests passing)  
> **Important Implementation Boundary:** Only **Core v1.1.1** (Earth, Water, Fire, Provenance, Memory Integrity Firewall, Single-Writer Router, Migration Layer `1.0.0 -> 1.1.0`) is currently implemented and verified. **Air (`v1.2.0`)**, **Fifth Dimension (`v1.3.0`)**, **Mini Fire Agents**, and **Optional External Adapters** are **specified here for future implementation and are NOT yet implemented in `memory5d/`.**

---

## 0. Implementation Status Matrix

| Component | Target Version | Current Status | Location / Boundary |
|---|---|---|---|
| **Earth** (Immutable Verified Anchors) | Core `v1.0.0`–`v1.1.1` | **Implemented & Verified** | `memory5d/` (`schema.sql`, `router.py`, `firewall.py`) |
| **Water** (Operational Logs & Unverified Claims) | Core `v1.0.0`–`v1.1.1` | **Implemented & Verified** | `memory5d/` (`schema.sql`, `router.py`, `firewall.py`) |
| **Fire** (Deterministic FTS5 Context Assembler) | Core `v1.0.0`–`v1.1.1` | **Implemented & Verified** | `memory5d/retrieval/` (`fire.py`, `tokenizer.py`) |
| **Provenance, Firewall, Single-Writer Router & Migrations (`1.0.0 -> 1.1.0`)** | Core `v1.0.0`–`v1.1.1` | **Implemented & Verified** | `memory5d/storage/`, `memory5d/security/`, `memory5d/router.py` |
| **Air** (Associative Graph & Bounded Traversal) | **`v1.2.0`** | **Specified (Not Implemented)** | Future `memory5d/` (`air_edges`, Fire Air slice, migration `1.1.0 -> 1.2.0`) |
| **Fifth Dimension** (`RETAIN`/`SUPPRESS`/`RETIRE`, Proposals, Deterministic Consolidation) | **`v1.3.0`** | **Specified (Not Implemented)** | Future `memory5d/` (`memory_suppressions`, `governance_proposals`, migration `1.2.0 -> 1.3.0`) |
| **Mini Fire Agents, Main Reasoning Swarm, LLM / Vector / MCP Adapters** | Post-Core / External | **Optional External Adapters (Not in Core)** | Strictly outside `memory5d/` Core runtime |

---

## 1. Five-Dimensional System Boundaries & Core Invariants

### 1.1 Responsibilities & Hard Boundaries of the Five Dimensions

| Dimension | Role & Responsibility | Mutability & Epistemic Rule | Write Authority |
|---|---|---|---|
| **1. Earth** *(Anchor)* | Verified facts, canonical rules, and QC-approved procedural playbooks. | Immutable factual/lineage columns; hard deletes forbidden. Changes only via traceable supersession (`superseded_by`) or soft-delete (`is_deleted = 1`). Always `verification_status = 'verified'`. | `qc_agent` and `human` **only** (`EARTH_WRITE_ROLES`). |
| **2. Water** *(Experience)* | Operational logs, observations, workarounds, blockers, failures, and unverified agent claims. | Soft-delete only (no hard deletes). Every newly ingested claim enters strictly as `verification_status = 'unverified'`. Contradictions against active Earth `topic_key`s are quarantined in Water and logged as `conflict_detected`. | All recognized `ActorRole`s (`WATER_WRITE_ROLES`). |
| **3. Fire** *(Active Synthesis)* | Ephemeral working-context assembler under a strict token budget (`tokens_used <= max_tokens`). | **Strictly read-only** (`mode=ro` URI + `PRAGMA query_only = ON`). Zero mutations to Earth, Water, or Air during retrieval. Epistemically segregates Earth, Water, and Air sections. | Read-only (`READ_ROLES`); telemetry writes route through `MemoryRouter`. |
| **4. Air** *(Associative Graph — `v1.2.0`)* | Directed, typed relationships connecting Earth and Water records (`causes`, `fixes`, `corrects`, `contradicts`, `supports`, `relates_to`). | Soft-delete only (no hard deletes). Edges carry explicit `verification_status` and provenance. **No trust inheritance:** an `unverified` edge between two Earth anchors remains strictly `unverified`. | Any recognized role may create `unverified` edges; **only `qc_agent` / `human`** may approve an edge as `verified`. |
| **5. Fifth Dimension** *(Controlled Consolidation & Governance — `v1.3.0`)* | Deterministic lifecycle control (`RETAIN` / `SUPPRESS` / `RETIRE`), structured governance proposals, staleness/dedup checks, and anti-fatigue review queuing. | Non-destructive overlays (`memory_suppressions`) and append-only proposal/audit trails (`governance_proposals`). Never silently rewrites or deletes Earth, Water, or Air history. | Any recognized role may submit proposals; **only `qc_agent` / `human`** may approve promotions, retirements, or Earth suppressions. |

### 1.2 Non-Negotiable Core Invariants (Inherited from Core `v1.1.1`)

Every `v1.2.0` and `v1.3.0` addition **must** preserve all existing Core `v1.1.1` guarantees as regression gates:

1. **Zero Third-Party Runtime Dependencies:** `memory5d/` remains **100% Python 3.11+ standard library only**, 100% deterministic, and completely LLM-free (`dependencies = []` in `pyproject.toml`).
2. **SQLite Durability & Concurrency:**
   - Write connection: `PRAGMA journal_mode = WAL`, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, `PRAGMA busy_timeout = 5000`, explicit `BEGIN IMMEDIATE` / `BEGIN EXCLUSIVE` transactions (`isolation_level = None`).
   - Read connections: thread-local pooled genuine read-only URI (`mode=ro`) + `PRAGMA query_only = ON` + `PRAGMA foreign_keys = ON`.
   - Single serialized background writer thread inside `MemoryRouter`; caller write acknowledgement returned **only after SQLite `COMMIT`** (or idempotent replay).
3. **Dual Enforcement (Memory Integrity Firewall):** Every governance rule is enforced at **both** the Python API boundary (`memory5d/security/firewall.py`, `access_control.py`) **and** the SQLite schema/trigger layer (`CHECK` constraints, `FOREIGN KEY`s, `BEFORE UPDATE` / `BEFORE DELETE` triggers).
4. **Migration & Fingerprint Continuity:**
   - Frozen `v1.0.0-core-baseline` schema SHA-256 (`FROZEN_V1_0_0_SCHEMA_SHA256 = "e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d"`) and `BASELINE_1_0_0_MIGRATION` are permanently immutable.
   - `MIGRATION_1_0_0_TO_1_1_0` and its SHA-256 checksum remain permanently unchanged in `DEFAULT_MIGRATIONS`.
   - All 7 existing append-only ledgers (`provenance`, `approvals`, `audit_events`, `write_requests`, `fire_retrieval_log`, `fire_retrieval_items`, `schema_migrations`) retain their `BEFORE UPDATE` and `BEFORE DELETE` abort triggers.
   - `verify_live_schema()` must validate **exact DDL, column, index, FTS5, and trigger parity** between a freshly initialized database (`load_schema_sql()`) and any migrated database (`1.0.0 -> 1.1.0 -> 1.2.0 -> 1.3.0`). Because SQLite's `PRAGMA index_xinfo()` returns `cid = -2` and `name = NULL` for expression indexes (such as the `COALESCE(...)` partial unique indexes in `v1.2.0`/`v1.3.0`), `verify_live_schema()` **must** compare normalized `sqlite_master.sql` definitions for expression indexes rather than relying on `index_xinfo()` column names alone.

---

## 2. `v1.2.0` Specification — Air (Associative Graph)

> **Status:** Specified for `v1.2.0` (`schema_version = "1.2.0"`). Not implemented in `v1.1.1`.

### 2.1 Domain Model & Directed Edge Types

Introduce a frozen enum `AirEdgeType(str, Enum)` and immutable dataclass `AirEdgeRecord` in `memory5d/models.py`:

- **Allowed `edge_type` values (strictly bounded):**
  - `causes` — source condition/error causes destination failure/outcome.
  - `fixes` — source workaround/procedure resolves destination error/blocker.
  - `corrects` — source record corrects or refines a misconception/defect in destination.
  - `contradicts` — source record directly conflicts with destination record.
  - `supports` — source evidence corroborates destination claim/anchor.
  - `relates_to` — general typed semantic or operational association.
- **Required edge metadata:**
  - `edge_id` (`TEXT PRIMARY KEY`, prefix `air_`)
  - Directed endpoints via **exclusive typed foreign keys** (see §2.2)
  - `edge_type` (`TEXT NOT NULL CHECK (...)`)
  - `rationale` (`TEXT NOT NULL` — non-empty explanation of why the link exists)
  - `confidence` (`REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0)`) — **strictly a deterministic ranking/sorting signal, NEVER proof of factual truth**
  - `verification_status` (`TEXT NOT NULL CHECK (verification_status IN ('unverified', 'verified', 'disputed', 'rejected'))`)
  - `provenance_id` (`TEXT NOT NULL REFERENCES provenance(provenance_id)`)
  - `approval_id` (`TEXT REFERENCES approvals(approval_id)`) — **required (`NOT NULL`) whenever `verification_status = 'verified'`**
  - `is_deleted` (`INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1))`)
  - `created_at`, `updated_at` (`TEXT NOT NULL`, ISO-8601 UTC ms)

### 2.2 Schema Design with Native SQLite Referential Integrity (`air_edges`)

To guarantee SQLite `PRAGMA foreign_keys = ON` enforces every endpoint reference natively (zero unverified polymorphic string IDs), `air_edges` uses **exclusive typed foreign keys**:

```sql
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
    -- Exactly one source endpoint and exactly one destination endpoint
    CHECK ((src_earth_id IS NOT NULL) + (src_water_id IS NOT NULL) = 1),
    CHECK ((dst_earth_id IS NOT NULL) + (dst_water_id IS NOT NULL) = 1),
    -- Non-empty identifier guarantee so COALESCE(..., '') unique index can never collide with '' sentinel
    CHECK (src_earth_id IS NULL OR length(src_earth_id) > 0),
    CHECK (src_water_id IS NULL OR length(src_water_id) > 0),
    CHECK (dst_earth_id IS NULL OR length(dst_earth_id) > 0),
    CHECK (dst_water_id IS NULL OR length(dst_water_id) > 0),
    -- Self-loop prevention
    CHECK (
        NOT (src_earth_id IS NOT NULL AND src_earth_id = dst_earth_id)
        AND NOT (src_water_id IS NOT NULL AND src_water_id = dst_water_id)
    ),
    -- Epistemic approval gate at schema layer
    CHECK (verification_status != 'verified' OR approval_id IS NOT NULL)
);

-- Outgoing & incoming traversal indexes
CREATE INDEX IF NOT EXISTS idx_air_src_earth ON air_edges(src_earth_id, is_deleted) WHERE src_earth_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_air_src_water ON air_edges(src_water_id, is_deleted) WHERE src_water_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_air_dst_earth ON air_edges(dst_earth_id, is_deleted) WHERE dst_earth_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_air_dst_water ON air_edges(dst_water_id, is_deleted) WHERE dst_water_id IS NOT NULL;

-- Duplicate active edge prevention (COALESCE required because SQLite treats NULL != NULL in UNIQUE indexes)
CREATE UNIQUE INDEX IF NOT EXISTS idx_air_edges_unique_active
    ON air_edges (
        COALESCE(src_earth_id, ''),
        COALESCE(src_water_id, ''),
        COALESCE(dst_earth_id, ''),
        COALESCE(dst_water_id, ''),
        edge_type
    )
    WHERE is_deleted = 0;
```

**Mandatory SQLite Triggers on `air_edges`:**
- `trg_air_edges_no_delete` (`BEFORE DELETE ON air_edges`): blocks hard deletes (`RAISE(ABORT, ...)`).
- `trg_air_edges_immutable_fields` (`BEFORE UPDATE ON air_edges`):
  - Blocks mutation of `edge_id`, `src_earth_id`, `src_water_id`, `dst_earth_id`, `dst_water_id`, `edge_type`, `rationale`, `provenance_id`, `created_at`.
  - Enforces **write-once `is_deleted`** (`0 -> 1` only; attempting to un-delete via `OLD.is_deleted = 1 AND NEW.is_deleted != 1` raises `ABORT`).
  - Permits controlled lifecycle transitions only: `verification_status`, `approval_id` (write-once once set), `confidence`, `is_deleted` (`0 -> 1` only), `updated_at`.
- **Approval Binding Rule (Dual Python + SQLite Enforcement):** Every non-NULL `approval_id` on `air_edges` must reference an `approvals` row with `decision = 'approved'`, `target_table = 'air_edges'`, and `target_id = air_edges.edge_id` (not merely a non-NULL string).

### 2.3 Firewall, RBAC & Anti-Backdoor Rules

1. **No Trust Inheritance & Multi-Hop Weakest-Link Rule:**
   - An `unverified` Air edge linking two verified `Earth` records remains strictly `verification_status = 'unverified'`. It must NEVER be rendered or treated as verified Earth truth.
   - **Weakest-Link Rule:** The effective epistemic status of any multi-hop Air path is the **weakest link** along the path. A `verified` final edge reached through an `unverified` intermediate edge is **NEVER** elevated to `verified` (its effective path status is `unverified`).
2. **Fail-Closed Write Authority & Approval Binding:**
   - Creating an `unverified` Air edge: allowed for all recognized `ActorRole`s (`WATER_WRITE_ROLES`) with mandatory `request_id` idempotency and `provenance` entry.
   - Attempting to create an edge directly with `verification_status = 'verified'` by a non-`EARTH_WRITE_ROLES` actor (`developer`, `research`, `agent`, etc.): fails closed with `FirewallViolationError` and commits a `firewall_block` audit event.
   - Approving an existing Air edge to `verified` (`verify_air_edge(...)`) or soft-deleting a `verified` Air edge (`soft_delete_air_edge(...)`): restricted strictly to `EARTH_WRITE_ROLES` (`qc_agent`, `human`), writing an append-only `approvals` row (`decision = 'approved'`, `target_table = 'air_edges'`, `target_id = edge_id`) and `audit_events` record atomically inside `BEGIN IMMEDIATE`.
3. **Supersession & Soft-Delete Safety:**
   - Air edges reference exact physical `memory_id` / `event_id` values so historical provenance is never silently rewritten when an Earth anchor is superseded.
   - Default Fire traversal **strictly filters out** any edge where `e.is_deleted = 1` OR where either referenced endpoint has `superseded_by IS NOT NULL` (Earth) or `is_deleted = 1` (Earth/Water).
   - **0% superseded/soft-deleted bleed-through invariant** applies equally to Air.

### 2.4 Cycle-Safe Traversal & Fire Context Integration

- **Bounded Deterministic Traversal (`AirTraverser` on `mode=ro` / `query_only = ON`):**
  - **Deterministic Seed & Frontier Ordering:** Seed nodes **MUST** be processed in deterministic Fire retrieval order: active Earth seeds first (ordered by their Fire retrieval rank), followed by active Water seeds (ordered by their Fire retrieval rank). At each subsequent BFS hop, frontier nodes **MUST** be processed in deterministic `(hop_distance, dimension, node_id)` order.
  - **Independent Hard Limits:** `max_hops: int = 2` (configurable, validated `1 <= max_hops <= 4`), `max_edges_per_node: int = 10`, `max_total_air_candidates: int = 30`, and Fire's token budget (`tokens_used <= max_tokens`) are **independent hard limits** — none may override or relax another.
  - **SQL-Level Bounded Expansion & Global Candidate Cap:** Every per-node BFS hop expansion **must** execute deterministic `ORDER BY ... LIMIT max_edges_per_node` directly in SQL (with full tie-breakers ending in `edge_id ASC`), never loading unbounded edges into Python before truncating. Edge candidates retain deterministic ordering (`effective_path_status` priority, `hop_distance ASC`, `confidence DESC`, `created_at DESC`, `edge_id ASC`), and the global `max_total_air_candidates` cap is applied deterministically after deduplication of the bounded hop candidates (halting further hop expansion once satisfied) so seed iteration order cannot change the selected candidates.
  - **Explicit Traversal Direction Rules:** From each active seed/frontier node, BFS performs **bidirectional candidate lookup** (examining both outgoing `src = node` and incoming `dst = node` edges) so directed relations such as `fixes`, `corrects`, or `contradicts` pointing *into* a seed error/anchor are never silently missed. Original edge direction (`src --[edge_type]--> dst`) **MUST** remain unchanged and be rendered explicitly in Fire context.
  - **Explicit `verification_status` Handling in Fire & BFS:**
    - `rejected`: **NEVER** included in default retrieval and **NEVER** traversed during BFS.
    - `disputed`: **Excluded** from default retrieval and BFS expansion by default. `include_disputed_air=True` is restricted strictly to `qc_agent` and `human`. All other roles **MUST** fail closed with `AuthorizationError`. The authorization check is enforced by `MemoryRouter` and cannot be bypassed by setting the traversal flag directly. When permitted, disputed edges are clearly tagged as `[disputed]`.
    - `verified` & allowed `unverified`: Follow deterministic ranking (`verified` ahead of `unverified`, subject to the **weakest-link rule**). When `verified_only=True` is requested, BFS **prunes `unverified` intermediate edges during expansion** (not merely at final presentation).
  - **Cycle safety:** Maintain `visited_nodes: set[tuple[str, str]]` (`("earth"|"water", id)`) and `visited_edges: set[str]` (`edge_id`) across BFS hops.
  - **Deterministic ranking:** Effective path status (`verified` before `unverified`), then `hop_distance ASC`, `confidence DESC`, `created_at DESC`, `edge_id ASC`.
  - **Epistemic segregation:** Every Air item rendered into Fire carries its explicit effective path status, edge type, direction, and confidence (`[verified | src --fixes--> dst | conf=...]`, `[unverified | ...]`, or `[disputed | ...]`) under a dedicated section header:
    `AIR_SECTION_HEADER = "[AIR — ASSOCIATIVE RELATIONSHIPS]"`.
- **Wiring Existing Core v1 Hooks:**
  - `FireBudgetConfig.air_ratio` ([fire.py:66](file:///A:/Penteract_5D_Development/memory5d/retrieval/fire.py#L66)): when `air_ratio == 0.0` (default), behavior is **100% backward-compatible** with Core `v1.1.1`. When `air_ratio > 0.0`, Fire allocates the 3rd slice within the exact `O(K)` strict token cap (`tokens_used <= max_tokens`).
  - `FireContext.air_items: tuple[FireItem, ...] = ()` (additive field with default `()` preserving all existing v1.1.1 tests); `FireContext.all_items` returns `earth_items + water_items + air_items` with strictly sequential `retrieval_rank` values (`1..N`).
  - `fire_retrieval_items.source_dimension` ([schema.sql:131](file:///A:/Penteract_5D_Development/memory5d/storage/schema.sql#L131)) **already permits `'air'`** via `CHECK (source_dimension IN ('earth', 'water', 'air'))` — zero schema break on existing telemetry tables.

### 2.5 Migration Path (`1.1.0 -> 1.2.0`)

- Add `MIGRATION_1_1_0_TO_1_2_0` to `DEFAULT_MIGRATIONS` in `memory5d/storage/migrations.py` (leaving `BASELINE_1_0_0_MIGRATION` and `MIGRATION_1_0_0_TO_1_1_0` byte-for-byte untouched).
- Update `CURRENT_SCHEMA_VERSION = "1.2.0"`, `schema.sql`, and versioned `EXPECTED_*` manifests in `migrations.py` so `verify_live_schema()` checks exact `1.2.0` parity for both freshly created `1.2.0` DBs and `1.0.0 -> 1.1.0 -> 1.2.0` migrated DBs — explicitly comparing normalized `sqlite_master.sql` definitions for expression indexes (`idx_air_edges_unique_active`) where `PRAGMA index_xinfo()` yields `cid = -2, name = NULL`.
- Executes inside the existing 6-step fail-safe protocol: pre-flight health checks -> online WAL backup + `PRAGMA data_version` watermark -> `BEGIN EXCLUSIVE` -> DDL + `schema_migrations` row + `system_meta` update -> pre-commit FK/checksum/live-schema check -> `COMMIT` -> post-commit health/checksum/live-schema verification.

---

## 3. `v1.3.0` Specification — Fifth Dimension (Controlled Consolidation, Lifecycle & Governance)

> **Status:** Specified for `v1.3.0` (`schema_version = "1.3.0"`). Not implemented in `v1.1.1`.

### 3.1 Explicit Three-State Lifecycle: `RETAIN` / `SUPPRESS` / `RETIRE`

| State | Operational Semantics | Reversibility | Fire Default Visibility | Authority Required |
|---|---|---|---|---|
| **`RETAIN`** | Default active state for non-superseded, non-deleted, non-suppressed records. | N/A | **Included** | Normal ingest / promotion |
| **`SUPPRESS`** | Reversible governance overlay hiding noisy, stale, or disputed records from default Fire context without mutating or deleting the underlying record. Also hides any Air edge whose source or destination endpoint is actively suppressed. | **Fully reversible** via `unsuppress_memory(...)` (audited; preserves suppression history). | **Hidden by default** (including Air edges touching suppressed endpoints); visible when `qc_agent` or `human` passes `include_suppressed=True` (**anti-suppression-blindness**). | Water / unverified Air: `qc_agent`, `human`, or authorized `manager`; **Earth / verified Air: `qc_agent` or `human` only** (both suppress and lift require bound `approvals` rows). |
| **`RETIRE`** | Formal permanent retirement via Earth supersession (`superseded_by`) or authorized soft-delete (`is_deleted = 1`). | Non-reversible via normal API (immutable history preserved). | **Hidden** (`0%` bleed-through). | `qc_agent` or `human` only (`EARTH_WRITE_ROLES` for Earth/verified Air). |

### 3.2 `memory_suppressions` Overlay Table (Preserving `trg_earth_immutable_fields`)

To enforce `SUPPRESS` **without weakening `trg_earth_immutable_fields` on `earth`**, suppression state lives in a dedicated overlay table using exclusive typed foreign keys:

```sql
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
    -- Exactly one target record
    CHECK ((earth_id IS NOT NULL) + (water_id IS NOT NULL) + (air_edge_id IS NOT NULL) = 1),
    -- Non-empty identifier guarantee so COALESCE(..., '') unique index can never collide with '' sentinel
    CHECK (earth_id IS NULL OR length(earth_id) > 0),
    CHECK (water_id IS NULL OR length(water_id) > 0),
    CHECK (air_edge_id IS NULL OR length(air_edge_id) > 0),
    -- Earth suppressions AND lifting Earth suppressions ALWAYS require explicit governance approval_id
    CHECK (earth_id IS NULL OR approval_id IS NOT NULL),
    CHECK (earth_id IS NULL OR is_active = 1 OR lifted_approval_id IS NOT NULL),
    -- Active vs. lifted consistency
    CHECK ((is_active = 1 AND lifted_at IS NULL) OR (is_active = 0 AND lifted_at IS NOT NULL))
);

-- Prevent conflicting simultaneous active suppressions on the same target (COALESCE for SQLite NULLs)
CREATE UNIQUE INDEX IF NOT EXISTS idx_suppressions_unique_active
    ON memory_suppressions (
        COALESCE(earth_id, ''),
        COALESCE(water_id, ''),
        COALESCE(air_edge_id, '')
    )
    WHERE is_active = 1;

CREATE INDEX IF NOT EXISTS idx_suppressions_active_earth ON memory_suppressions(earth_id) WHERE is_active = 1 AND earth_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_suppressions_active_water ON memory_suppressions(water_id) WHERE is_active = 1 AND water_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_suppressions_active_air   ON memory_suppressions(air_edge_id) WHERE is_active = 1 AND air_edge_id IS NOT NULL;
```

**Mandatory SQLite Triggers on `memory_suppressions`:**
- `trg_memory_suppressions_no_delete` (`BEFORE DELETE`): blocks hard deletes.
- `trg_memory_suppressions_immutable_fields` (`BEFORE UPDATE`): blocks mutation of `suppression_id`, `earth_id`, `water_id`, `air_edge_id`, `reason`, `actor_id`, `provenance_id`, `approval_id`, `created_at`; enforces write-once `is_active` transition (`1 -> 0` only; a lifted suppression cannot be re-activated — re-suppressing inserts a new row for full audit lineage).
- `trg_memory_suppressions_verified_air_insert` (`BEFORE INSERT`) & `trg_memory_suppressions_verified_air_lift` (`BEFORE UPDATE`): enforce at the SQLite layer that suppressing a `verified` Air edge (`air_edge_id` pointing to `air_edges.verification_status = 'verified'`) requires `NEW.approval_id IS NOT NULL`, and lifting that suppression (`NEW.is_active = 0`) requires `NEW.lifted_approval_id IS NOT NULL`.
- **Approval Binding Rule:** Every `approval_id` and `lifted_approval_id` must reference an `approvals` row with `decision = 'approved'`, `target_table = 'memory_suppressions'` (or exact governed target table), and matching `target_id` corresponding to the exact governed suppression/record — verified atomically inside `BEGIN IMMEDIATE` and enforced via trigger/API checks.

**`SUPPRESS` Interaction with Air (`v1.3.0`):**
- Default Fire retrieval (`include_suppressed=False`) filters out **both** actively suppressed Air edges (`memory_suppressions.air_edge_id = air_edges.edge_id AND is_active = 1`) **and** any Air edge whose source or destination endpoint (`earth_id` or `water_id`) has an active suppression in `memory_suppressions`.
- When `qc_agent` or `human` explicitly passes `include_suppressed=True`, suppressed records and Air edges touching suppressed endpoints are surfaced with an explicit `[suppressed]` marker.

**Anti-Suppression-Blindness Controls:**
- `MemoryRouter.assemble_fire_context(..., include_suppressed: bool = False)`: only `qc_agent` and `human` may pass `include_suppressed=True` (fail-closed `AuthorizationError` for other roles).
- `MemoryRouter.list_active_suppressions(...)`: read-only audit API returning active suppressions ordered by age/target so periodic visibility reviews can detect stale or overly broad suppressions.
- Suppressed records remain queryable via direct lineage/provenance audit methods (`get_earth_by_id`, `list_audit_events`).

### 3.3 `governance_proposals` Queue & Deterministic Consolidation Engine (In Core)

All Fifth Dimension consolidation inside `memory5d/` is **100% deterministic Python + SQLite** (zero LLM calls in Core).

**Strict `(proposal_type, target_dimension)` Compatibility Matrix** *(enforced by both SQLite `CHECK` constraint and Python validation at insert and approval time)*:

| `proposal_type` | Allowed `target_dimension` | `target_id` Requirement |
|---|---|---|
| `promote_to_earth` | `'water'` only | `NOT NULL` (source `water.event_id`) |
| `supersede_earth` | `'earth'` only | `NOT NULL` (active `earth.memory_id`) |
| `verify_air_edge` | `'air'` only | `NOT NULL` (`air_edges.edge_id`) |
| `suppress_memory`, `unsuppress_memory`, `retire_memory`, `flag_contradiction` | `'earth'`, `'water'`, or `'air'` | `NOT NULL` (corresponding record ID) |

```sql
CREATE TABLE IF NOT EXISTS governance_proposals (
    proposal_id         TEXT PRIMARY KEY,
    proposal_type       TEXT NOT NULL CHECK (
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
    dedup_hash          TEXT NOT NULL,
    topic_key           TEXT,
    target_dimension    TEXT NOT NULL CHECK (target_dimension IN ('earth', 'water', 'air')),
    target_id           TEXT NOT NULL CHECK (length(target_id) > 0),
    evidence_ids_json   TEXT NOT NULL, -- Non-empty JSON array of cited memory_id / event_id / edge_id
    proposed_payload_json TEXT NOT NULL,
    confidence          REAL NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    priority            INTEGER NOT NULL DEFAULT 50 CHECK (priority >= 0 AND priority <= 100),
    status              TEXT NOT NULL DEFAULT 'pending' CHECK (
                            status IN ('pending', 'approved', 'rejected', 'expired', 'superseded')
                        ),
    proposer_id         TEXT NOT NULL,
    proposer_role       TEXT NOT NULL,
    provenance_id       TEXT NOT NULL REFERENCES provenance(provenance_id),
    decision_approval_id TEXT REFERENCES approvals(approval_id),
    decision_reason     TEXT,
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    decided_at          TEXT,
    -- Strict (proposal_type, target_dimension) compatibility enforcement
    CHECK (
        (proposal_type = 'promote_to_earth' AND target_dimension = 'water')
        OR (proposal_type = 'supersede_earth' AND target_dimension = 'earth')
        OR (proposal_type = 'verify_air_edge' AND target_dimension = 'air')
        OR (proposal_type IN ('suppress_memory', 'unsuppress_memory', 'retire_memory', 'flag_contradiction')
            AND target_dimension IN ('earth', 'water', 'air'))
    ),
    CHECK (status NOT IN ('approved', 'rejected') OR decision_approval_id IS NOT NULL)
);

-- Deduplicate active pending proposals by deterministic content/intent hash
CREATE UNIQUE INDEX IF NOT EXISTS idx_proposals_unique_pending_dedup
    ON governance_proposals(dedup_hash)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_proposals_pending_priority
    ON governance_proposals(status, priority DESC, created_at ASC);
```

**Mandatory SQLite Triggers on `governance_proposals`:**
- `trg_governance_proposals_no_delete` (`BEFORE DELETE`): blocks hard deletes.
- `trg_governance_proposals_immutable_fields` (`BEFORE UPDATE`): locks core proposal content (`proposal_id`, `proposal_type`, `dedup_hash`, `target_dimension`, `target_id`, `evidence_ids_json`, `proposed_payload_json`, `proposer_id`, `provenance_id`, `created_at`), permitting only terminal status resolution (`pending -> approved | rejected | expired | superseded`) with write-once `decision_approval_id` and `decided_at`.

**Deterministic Consolidation Rules (Core Python Engine — `memory5d/consolidation/`):**
1. **Deterministic Checks First:** Content-hash duplicate detection, repeated Water blocker aggregation (`count >= threshold` on shared `topic_key` / category), FTS5/BM25 lexical contradiction heuristics, and configurable staleness windows.
2. **Proposal Quality, Evidence & Anti-Fatigue Gates:**
   - Strict `dedup_hash` deduplication of pending proposals.
   - **Dual-Phase Target & Evidence Validation:** `target_id` and every ID in `evidence_ids_json` must be validated as existing, valid records **both at proposal insert time AND again inside the `BEGIN IMMEDIATE` transaction of `approve_proposal()`** — failing cleanly (with full rollback) if the target became superseded, soft-deleted, or invalid in the meantime.
   - Minimum `confidence` threshold and per-window rate limit (`max_proposals_per_window`) per proposer/topic.
   - Priority scoring (`0–100`): high-impact Earth contradictions and repeated blockers queue first.
3. **Loop Prevention & Cooldowns:**
   - Per-`topic_key` cooldown window before re-proposing after a rejection or decision.
   - Explicit `origin = 'consolidation_maintenance'` tagging with a hard invariant: **maintenance writes and proposal decisions NEVER trigger new maintenance runs**.
   - Idempotent `request_id` on every proposal submission and decision via `write_requests`.
4. **Atomic Decision Execution & Approval Binding:** `approve_proposal(proposal_id, actor_id, actor_role, ...)` (restricted to `qc_agent` / `human`) re-validates `target_id` and `evidence_ids_json`, writes a bound `approvals` row (`decision = 'approved'`, matching `target_table` and `target_id`), executes the governed action (e.g., `promote_to_earth`, `suppress_memory`, `verify_air_edge`), and marks the proposal `approved` with its `decision_approval_id` atomically inside `BEGIN IMMEDIATE`.

### 3.4 Migration Path (`1.2.0 -> 1.3.0`)

- Add `MIGRATION_1_2_0_TO_1_3_0` to `DEFAULT_MIGRATIONS` (leaving `1.0.0`, `1.1.0`, and `1.2.0` definitions/checksums untouched).
- Update `CURRENT_SCHEMA_VERSION = "1.3.0"`, `schema.sql`, and `verify_live_schema()` manifests — explicitly comparing normalized `sqlite_master.sql` for expression indexes (`idx_suppressions_unique_active`, `idx_air_edges_unique_active`) alongside `PRAGMA index_xinfo()`.
- Verify full multi-hop upgrade parity: `1.0.0 -> 1.1.0 -> 1.2.0 -> 1.3.0`, `1.1.0 -> 1.2.0 -> 1.3.0`, and `1.2.0 -> 1.3.0` all match a freshly initialized `1.3.0` DB with `0` data loss across Earth, Water, Provenance, and Air, and with Air suppression endpoint filtering active.

---

## 4. Mini Fire Agents & Optional External Adapters (Outside Core)

> **Status:** Optional External Adapters — **strictly outside `memory5d/` Core**. Never required by `memory5d/` runtime.

### 4.1 Hard Separation & Permissions Matrix

| Actor / Component | Direct SQLite Access | Read Access | Allowed Writes (via `MemoryRouter` Only) | Earth / Verified Air Mutation |
|---|---|---|---|---|
| **Mini Fire Agents** *(external LLM/heuristic workers)* | **FORBIDDEN** | Immutable `FireContext` snapshot (`mode=ro`, `query_only = ON`; no `include_suppressed` or `include_disputed_air` overrides) | Submit `governance_proposals`; optionally ingest `unverified` Water observations or `unverified` Air edges | **FORBIDDEN** (blocked by Firewall + SQLite triggers) |
| **Main Reasoning Swarm** *(Exploration / Analytical / Critical / Verification)* | **FORBIDDEN** | **Snapshot Isolation:** all sub-agents inspect the exact same immutable `FireContext` snapshot independently before aggregation (no `include_suppressed` or `include_disputed_air` overrides) | Structured evidence-cited `governance_proposals` (`memory_id` / `event_id` citations required) | **FORBIDDEN** |
| **`qc_agent` / `human`** *(Authorized Governance)* | Via `MemoryRouter` only | Full read access + explicit `include_suppressed=True` and `include_disputed_air=True` overrides | All Water/Air/Proposal operations + Earth promote/supersede/soft-delete + `approve_proposal` + `suppress`/`unsuppress` | **PERMITTED** (with append-only `approvals` + `audit_events`) |

### 4.2 Hardware-Adaptive Resource Scheduling (From `FUTURE_ARCHITECTURE_FIRE_SWARM.md`)

- **Inactive by Default:** Background maintenance swarms are strictly opt-in and disabled unless explicitly enabled by the host application.
- **Deterministic First:** External adapters must run deterministic Python checks (hashes, FTS5/BM25 heuristics, staleness windows) before invoking any LLM inference.
- **Foreground Preemption & Starvation Monitoring:** The Main Reasoning Swarm always preempts background maintenance immediately; adapters must track maintenance lag / queue age metrics so background upkeep cannot silently starve.
- **Shared Model Runtime & Concurrency Discipline:** Local LLM agents share a single model runtime to prevent GPU/VRAM thrashing, use pooled `mode=ro` read connections, coalesce outputs into batched atomic `MemoryRouter` proposals with deterministic `request_id`s, and respect the empirically measured ~4-worker SQLite `synchronous = FULL` concurrency sweet spot.

---

## 5. Verification & Benchmark Gates

No milestone (`v1.2.0` or `v1.3.0`) may be merged or advanced without passing **all** gates below:

### 5.1 Automated Test Gates (`pytest`, 0 warnings, 0 failures)
1. **Core Regression Gate:** All existing `116` Core `v1.1.1` tests pass unmodified (zero weakened assertions).
2. **Air (`v1.2.0`) Dedicated Suite:**
   - Schema/FK integrity: rejecting dangling `earth`/`water` IDs, empty-string IDs (`length(...) > 0`), self-loops, both-NULL or both-non-NULL endpoints, duplicate active edges (`COALESCE` unique index), un-deleting a soft-deleted edge (`is_deleted` write-once `0 -> 1`), enforcing `verification_status != 'verified' OR approval_id IS NOT NULL`, and approval binding (`decision='approved'`, `target_table`, `target_id`).
   - Firewall/RBAC: unauthorized roles blocked from creating/verifying `verified` Air edges (`firewall_block` committed); no trust inheritance on `unverified` Earth↔Earth edges; weakest-link multi-hop trust propagation (`verified_only=True` prunes `unverified` intermediate hops during BFS).
   - Traversal & Fire: bidirectional candidate lookup preserving rendered direction `src --[edge_type]--> dst`, SQL-level bounded `ORDER BY ... LIMIT ?` per hop, cycle-safe BFS (`A -> B -> A`), `max_hops` cap, `rejected` never traversed/returned, `disputed` excluded by default, `0%` superseded/soft-deleted endpoint bleed-through, `O(K)` token budget compliance with `air_ratio > 0.0`, `fire_retrieval_items.source_dimension = 'air'` logging, and `air_ratio == 0.0` exact backward parity.
   - Migration `1.1.0 -> 1.2.0` & multi-step `1.0.0 -> 1.1.0 -> 1.2.0`: rollback on pre-commit failure, backup + `data_version` watermark, checksum verification, and `verify_live_schema()` normalized `sqlite_master.sql` parity for expression indexes (`cid = -2`).
3. **Fifth Dimension (`v1.3.0`) Dedicated Suite:**
   - `memory_suppressions`: exclusive typed FK checks, non-empty ID checks, `COALESCE` unique active suppression check, `lifted_approval_id IS NOT NULL` on Earth lift, `verified` Air suppress/lift triggers, approval binding, `trg_earth_immutable_fields` untouched, `include_suppressed=True` fail-closed for non-QC/human roles, Air endpoint suppression filtering, reversible lift (`1 -> 0` write-once) + re-suppress audit trail.
   - `governance_proposals`: `(proposal_type, target_dimension)` compatibility matrix enforcement, `dedup_hash` uniqueness on pending proposals, dual-phase target & evidence validation (insert + inside `BEGIN IMMEDIATE` of `approve_proposal()`), rate limits, cooldowns, loop prevention (maintenance writes never re-trigger maintenance), atomic `approve_proposal()` execution & rollback.
   - Migration `1.2.0 -> 1.3.0` & full chain `1.0.0 -> 1.1.0 -> 1.2.0 -> 1.3.0`: data preservation across Earth/Water/Air, checksum verification, and `verify_live_schema()` normalized `sqlite_master.sql` parity for expression indexes.
4. **Concurrency & Crash-Recovery Gate:** Concurrent multi-worker mixed load (`0` lock errors, `PRAGMA integrity_check = ok`, `0` FK violations) and subprocess hard-kill verification.

### 5.2 100K Benchmark Comparison Checkpoints (Against Preserved `v1.1.1-baseline`)
After **v1.2.0** and again after **v1.3.0**, re-run the Level 2 (`100,000` memories, `seed=42`) benchmark under identical conditions (`synchronous = FULL`, `queries = 200`, `readers = 4`, both Default and `--varied-water-templates`) and compare against the immutable backup at `A:\Penteract_Backups\v1.1.1-baseline\repo\benchmarks\results\`:

- **Integrity (Hard Pass/Fail):** `0%` superseded/soft-deleted bleed-through, `0` false Earth promotions, `100%` `pass^5` determinism, `0` lock errors, `PRAGMA integrity_check = ok`, `0` FK violations, `verify_live_schema() == True`.
- **Track B Recall:** Zero regressions on Multi-Hop, Temporal FAMA, Contradiction Detection, Provenance Traceability, Selective Retrieval, and Abstention (plus new Air multi-hop & Suppression visibility probes).
- **Performance & Footprint:** Measure and report honest deltas in ingestion `ops/s`, warm retrieval `p50`/`p95`/`p99`, 4-reader mixed-load throughput, DB/WAL size, and backup duration — investigating any unexpected regression before advancing to 500K/1M scaling validation.
