# Penteract v1.3.1 — Full 5D Scaling Proof Scorecard (1000K: 1,000,000 Memories)

> **Verdict:** **PASS** (23/23 Hard Invariants Passed | Flagged Table Scans: `0`)
> **Timestamp (UTC):** `2026-12-25T07:22:12.365Z`

---

## 1. 100K (`v1.3.1`) vs. 1000K (`v1.3.1`) Scaling Comparison

| Metric | 100K (`v1.3.1` Reference) | 1000K (`v1.3.1` Measured) | Scaling Ratio (1000K / 100K) |
| :--- | :---: | :---: | :---: |
| Ingested Memories | `100,000` | `1,000,000` | `10.00x` |
| Adversarial Air Edges | `10,525` | `105,025` | `9.98x` |
| DB Size (`.db`) | `213.49 MB` | `1797.08 MB` | `8.42x` |
| Peak WAL Size (`-wal`) | `11.51 MB` | `11.27 MB` | `0.98x` |
| Peak Working Set (64-bit WinAPI) | `58.41 MiB` | `220.85 MiB` | `3.78x` |
| Void-Pass Phase 1 (`dry_run=True`) p50 | `10.218 ms` (`9388 cand/s`) | `6.129 ms` (`15759 cand/s`) | `0.60x` |
| Void-Pass Phase 2 (`dry_run=False` submit) | `227.3 ops/s` (`4.40 ms/prop`) | `249.3 ops/s` (`4.01 ms/prop`) | `0.91x` |
| Void-Pass Phase 3 (`approve/reject` isolated) | `143.0 ops/s` (`p50 6.21 ms`) | `223.3 ops/s` (`p50 2.72 ms`) | `0.44x` |
| Warm 5D Retrieval (`max_hops=2`) p50 / p95 / p99 | `0.598 / 9.107 / 416.41 ms` | `0.326 / 2.109 / 5317.13 ms` | p50 `0.55x` |
| Deep 5D Retrieval (`max_hops=4`) p50 / p95 / p99 | `0.823 / 8.463 / 426.242 ms` | `0.664 / 3.658 / 5379.807 ms` | p50 `0.81x` |
| Mixed Load 5D (4R+1W) Combined / Reader p50 | `121.72 ops/s` (`p50 1.55 ms`) | `16.67 ops/s` (`p50 0.681 ms`) | `0.44x` |

## 2. Historical Comparability & Methodology

> **Historical Comparability Disclaimer:**
> - **100K** (`v1.3.1` reference) and **500K** (and all future runs on this aligned harness) use the identical 70-query pool (**190** `specific_entity_graph` + **10** `broad_fts5_or` over 200 modulo iterations).
> - The historical **200K** run used `pool_len = 65` (**185** `specific_entity_graph` + **15** `broad_fts5_or`). Aggregate retrieval latency comparisons (`p95`, `mean`) across **200K vs. 100K/500K** are **NOT** strictly apples-to-apples; historical 100K and 200K artifacts are preserved untouched.
> - Separated latency buckets (`specific_entity_graph` vs. `broad_fts5_or`) and raw per-query latencies are reported only where underlying measurements exist; missing historical per-query data is **never** reconstructed.
> - **Percentile Convention (`_pct`):** `nearest-rank rounded index`: `idx = min(n - 1, max(0, int(round((p / 100.0) * (n - 1)))))` (applied uniformly across all summaries).

## 3. Separated Retrieval Latency Buckets (Aligned 70-Query Pool)

| Sweep | Bucket | Count | p50 (ms) | p95 (ms) | p99 (ms) | Mean (ms) | Max (ms) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| Warm (`max_hops=2`) | `all` | `200` | `0.326` | `2.109` | `5317.13` | `173.68` | `5830.37` |
| Warm (`max_hops=2`) | `specific_entity_graph` | `190` | `0.307` | `1.281` | `1.931` | `0.51` | `2.109` |
| Warm (`max_hops=2`) | `broad_fts5_or` | `10` | `2351.798` | `5830.37` | `5830.37` | `3463.902` | `5830.37` |
| Deep (`max_hops=4`) | `all` | `200` | `0.664` | `3.658` | `5379.807` | `175.653` | `5935.701` |
| Deep (`max_hops=4`) | `specific_entity_graph` | `190` | `0.592` | `1.815` | `2.31` | `0.822` | `3.658` |
| Deep (`max_hops=4`) | `broad_fts5_or` | `10` | `2355.748` | `5935.701` | `5935.701` | `3497.433` | `5935.701` |

## 4. Explicit Throughput Definitions (`throughput_definitions`)

| Metric | Operations | Interval (s) | Denominator | Ops / sec |
| :--- | :---: | :---: | :--- | :---: |
| `corpus_insertion` | `1,000,000` | `4748.6113` | corpus_build_s (streamed Earth + Water single-row synchronous=FULL commits) | `210.59` |
| `air_construction_total_step2` | `105,000` | `544.4215` | air_layer_s (total Step 2 window matching air_write_performance.ops_per_sec) | `192.87` |
| `air_construction_excl_void_setup` | `105,000` | `543.2959` | air_build_s (Step 2 window excluding Void Evolution Layer setup) | `193.26` |
| `void_pass_phase1_dry_run` | `515` | `0.0327` | void_pass_phase1_s (5 dry_run=True passes; candidates/sec) | `15759.02` |
| `void_pass_phase2_submission` | `100` | `0.4011` | void_pass_phase2_s (dry_run=False proposal submission; proposals/sec) | `249.28` |
| `void_pass_phase3_governance` | `30` | `0.1344` | void_pass_phase3_s (isolated DB copy approve/reject loop; decisions/sec) | `223.28` |
| `mixed_load_combined` | `350` | `20.9918` | mixed_load_s (full concurrent 4R+1W window including telemetry flush) | `16.67` |
| `mixed_load_readers` | `200` | `20.9390` | reader_active_s (max elapsed across 4 concurrent reader threads) | `9.55` |
| `mixed_load_writer` | `150` | `0.5684` | writer_active_s (single writer thread elapsed for 25x6=150 synchronous=FULL commits) | `263.90` |

## 5. Per-Phase Wall-Times (`phase_wall_times_s`)

| Phase | Wall Time (s) |
| :--- | :---: |
| `corpus_build_s` | `4748.611` |
| `air_build_s` | `543.296` |
| `void_setup_s` | `1.438` |
| `explain_audit_s` | `0.002` |
| `void_pass_phase1_s` | `0.033` |
| `void_pass_phase2_s` | `0.401` |
| `void_pass_phase3_s` | `0.134` |
| `warm_retrieval_s` | `34.794` |
| `deep_retrieval_s` | `35.162` |
| `mixed_load_s` | `20.992` |
| `total_wall_s` | `5526.907` |

## 6. Corpus Build & Live Operational Breakdown
- **Corpus Ingestion (`1,000,000` memories, `synchronous = FULL`):** `4748.61 s` (`210.59 ops/s`)
- **Air Layer Construction (`105,000` edges, `synchronous = FULL`):** `544.42 s` (`192.87 ops/s`, `p50 2.336 ms`, `p99 61.922 ms`)
- **Memory Footprint:** Peak Working Set `220.85 MiB` | Current Working Set `220.27 MiB` | Private Usage `211.62 MiB`
- **Hard Invariants:** `23/23 PASS` | `0` lock errors | `0` lost writes | `0` false Earth promotions | `0` FK violations | `PRAGMA integrity_check = ok`

## 7. `EXPLAIN QUERY PLAN` Audit Summary (`normal_runtime_no_analyze`)
- `void_pass_water_candidates`: `SEARCH w USING INDEX idx_water_active_timestamp (timestamp>? AND timestamp<?)` (`TEMP B-TREE: False`)
- `void_pass_earth_candidates`: `SEARCH e USING INDEX idx_earth_active_created_at (created_at>? AND created_at<?)` (`TEMP B-TREE: False`)
- Unintended Table Scans across all 6 queries: **`0`** (full verbatim output in `explain_query_plan_1000k.txt`)

## 8. Test Environment, Limitations & Reproducibility

> **Important Note:** All timings and throughput numbers in this scorecard were measured on the specific local hardware and Windows/SQLite configuration listed below under `PRAGMA synchronous = FULL` and `WAL`. Other machines (different NVMe/SSD fsync latency, CPU clock speed, OS page cache, or concurrent background load) will yield different absolute numbers.

- **Penteract Version:** `v1.3.1` (`schema_version = 1.3.1`)
- **Python / SQLite:** Python `3.11.8` | SQLite `3.43.1` (100% Python stdlib runtime)
- **Host OS / Hardware:** `Windows-10-10.0.26300-SP0` | CPU: `Intel(R) Core(TM) i7-14700F` (`28` logical cores) | RAM: `63.76 GiB`
- **Durability & Determinism:** `PRAGMA synchronous = FULL`, `PRAGMA journal_mode = WAL`, `seed = 42`
- **Exact Command:** `python -m benchmarks.scaling.void_v131_scaling_ladder --memories 1000000 --out benchmarks\results\v1.3.1-scaling\1m --seed 42 --queries 200 --readers 4`

### Verified Schema & Migration Checksums (`v1.3.1`)
- `FROZEN_V1_0_0_SCHEMA_SHA256`: `e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d`
- `BASELINE_1_0_0_MIGRATION`: `e34ef10b7960e8a25e4c5b996450deda60baf2a6da976815b87cc15aab0678d1`
- `MIGRATION_1_0_0_TO_1_1_0`: `a1ba10857b6e7bf65607cfb5b9c664b75c809820f834e8d643b587412bebdf97`
- `MIGRATION_1_1_0_TO_1_2_0`: `100a5852972f55bd298cab8a53808cfca5af2f915535234b4f997b87292c0700`
- `MIGRATION_1_2_0_TO_1_3_0`: `d9f074185946c5b26a8f7d9cb13c1029ce9a154524e4c1bf19ff3cff5402bf2c`
- `MIGRATION_1_3_0_TO_1_3_1`: `bec5d528a85d3279385120a4adc6c891cc0817ea61a0f43abfae7f045065b890`
