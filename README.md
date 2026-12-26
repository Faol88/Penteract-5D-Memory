

# Penteract — 5D Memory Core (`v1.3.1`)

**Penteract (`memory5d`)** is a local-first, deterministic, model-agnostic 5-dimensional memory engine for LLMs and autonomous agents.

Built strictly on **Python 3.11+ standard library** (zero third-party runtime dependencies) and **SQLite (`WAL` + `PRAGMA synchronous = FULL`, `foreign_keys = ON`)**, Penteract enforces cryptographic SHA-256 schema and migration verification, fail-closed RBAC governance, a Memory Integrity Firewall, and a hard suppression wall.

---

## Live Verification (Local 12B LLM)

- **Live Demo Video:** [`examples/penteract_live_demo.mp4`](examples/penteract_live_demo.mp4)
- **Verifiable Session Trace:** [`examples/penteract_workbench_trace.json`](examples/penteract_workbench_trace.json)

Verified live run on local **`gemma-4-12b-it-uncensored-heretic`** (LM Studio):

1. **Hard Suppression Wall (`16.08 ms`):** Earth anchor `KOBALT-74` was seeded and suppressed. Retrieval blocked it (`suppressed_blocked: 1`, `0` tokens leaked) and the LLM had zero access to the secret.
2. **Live Restore & Earth Priority (`16.49 ms`):** One-click restore returned the verified Earth anchor alongside an unverified Water log (`104 / 2048` tokens used). The LLM prioritized verified Earth and immediately recalled `KOBALT-74`.
3. **Startup Integrity:** All 6 schema & migration SHA-256 checksums (`1.0.0` baseline through `1.3.1`) verified automatically on startup.

---

## The 5 Dimensions

| Dimension | Role | Governance & Storage Invariant |
| :--- | :--- | :--- |
| **Earth** | Verified Anchors | Immutable verified facts & playbooks; updated only via traceable supersession (`superseded_by`) and `qc_agent` / `human` approval. |
| **Water** | Operational Logs | Mutable observations, workarounds, blockers, and unverified agent claims (`verification_status = 'unverified'` by default). |
| **Air** | Associative Links | Directed, typed relationships (`causes`, `fixes`, `corrects`, `contradicts`, `supports`, `relates_to`) traversed by a bounded, cycle-safe BFS `AirTraverser`. |
| **Fire** | Active Context | Ephemeral working-context assembler (`FireAssembler`) under a strict token budget with `PRAGMA query_only = ON` read-path purity. |
| **Void** | Governance & Consolidation | Reversible suppression overlays (`memory_suppressions`), governance proposal queue (`governance_proposals`), and the deterministic LLM-free `VoidPassEngine`. |

---

## Architecture & Core Guarantees

- **Zero-Drift Storage:** SQLite `WAL` mode, `PRAGMA synchronous = FULL`, `PRAGMA foreign_keys = ON`, single-writer serialization, true `mode=ro` read connections, forward-only migrations (`1.0.0 → 1.1.0 → 1.2.0 → 1.3.0 → 1.3.1`), and live DDL/expression-index verification (`verify_live_schema()`).
- **Hard Suppression Wall:** Suppressed Earth, Water, or Air records are excluded from default Fire retrieval and act as a hard BFS boundary in `AirTraverser` (even audit views with `include_suppressed=True` label them `[SUPPRESSED]` and never traverse past them).
- **RBAC & Memory Integrity Firewall:** Fail-closed role enforcement (`qc_agent` and `human` only for Earth writes, governance approvals, and audit overrides), append-only `provenance`, `approvals`, and `audit_events` ledgers, and `write_requests` idempotency.
- **Proven 100K–1M Scale:** Verified at 100K, 200K, 500K, and 1,000,000 memories (+ 105,025 Air edges) under `PRAGMA synchronous = FULL` with `23/23` hard invariants passing, `0` unintended table scans, `0` Void-Pass `TEMP B-TREE` sorts, and `220.85 MiB` Peak Working Set at 1M. See [`docs/ARCHITECTURE_5D_SPEC.md`](docs/ARCHITECTURE_5D_SPEC.md) and [`docs/scaling/`](docs/scaling/) — full 100K JSON report ([`100k_v1.3.1_track_b_report.json`](docs/scaling/100k_v1.3.1_track_b_report.json)), 200K/500K/1M Markdown scorecards ([`scorecard_200k.md`](docs/scaling/scorecard_200k.md), [`scorecard_500k.md`](docs/scaling/scorecard_500k.md), [`scorecard_1000k.md`](docs/scaling/scorecard_1000k.md)), and verbatim `EXPLAIN QUERY PLAN` audits (`explain_query_plan_*.txt`).

---

## Repository Structure

```text
Penteract-5D-Memory/
├── .gitattributes
├── .gitignore
├── LICENSE
├── README.md
├── pyproject.toml
├── memory5d/
│   ├── __init__.py
│   ├── config.py
│   ├── exceptions.py
│   ├── models.py
│   ├── router.py
│   ├── consolidation/
│   │   ├── __init__.py
│   │   └── void_pass.py
│   ├── retrieval/
│   │   ├── __init__.py
│   │   ├── air.py
│   │   ├── fire.py
│   │   └── tokenizer.py
│   ├── security/
│   │   ├── __init__.py
│   │   ├── access_control.py
│   │   └── firewall.py
│   └── storage/
│       ├── __init__.py
│       ├── database.py
│       ├── migrations.py
│       └── schema.sql
├── docs/
│   ├── ARCHITECTURE_5D_SPEC.md
│   └── scaling/
│       ├── 100k_v1.3.1_track_b_report.json
│       ├── explain_query_plan_200k.txt
│       ├── explain_query_plan_500k.txt
│       ├── explain_query_plan_1000k.txt
│       ├── scorecard_200k.md
│       ├── scorecard_500k.md
│       └── scorecard_1000k.md
├── examples/
│   ├── penteract_live_demo.mp4
│   └── penteract_workbench_trace.json
└── tests/
    ├── fixtures/
    │   └── schema_v1_0_0.sql
    └── test_*.py
```

---

## Quickstart

Requires **Python 3.11+** (zero runtime dependencies; `pytest` for running tests).

```bash
git clone https://github.com/Faol88/Penteract-5D-Memory.git
cd Penteract-5D-Memory
pytest
```

---

## License & Commercial Use

Penteract is licensed under the **[PolyForm Noncommercial License 1.0.0](LICENSE)**.

- **Permitted:** Free to use, run offline, study, experiment with, and modify for personal and noncommercial purposes.
- **Restricted:** **Commercial use or monetization is strictly prohibited without explicit written permission from the author (Faol88).**

---

## Support

Penteract is free for personal and non-commercial use under the PolyForm Noncommercial License 1.0.0. If it helps your local LLM setup and you'd like to support ongoing development, you can leave a tip on [Ko-fi](https://ko-fi.com/faol88).

