# Penteract v1.3.1 — Full 5D Scaling Proof Scorecard (200K: 200,000 Memories)

> **Verdict:** **PASS** (23/23 Hard Invariants Passed | Flagged Table Scans: `0`)
> **Timestamp (UTC):** `2026-12-25T04:05:43.842Z`

---

## 1. 100K (`v1.3.1`) vs. 200K (`v1.3.1`) Scaling Comparison

| Metric | 100K (`v1.3.1` Reference) | 200K (`v1.3.1` Measured) | Scaling Ratio (200K / 100K) |
| :--- | :---: | :---: | :---: |
| Ingested Memories | `100,000` | `200,000` | `2.00x` |
| Adversarial Air Edges | `10,525` | `21,025` | `2.00x` |
| DB Size (`.db`) | `213.49 MB` | `359.19 MB` | `1.68x` |
| Peak WAL Size (`-wal`) | `11.51 MB` | `12.00 MB` | `1.04x` |
| Peak Working Set (64-bit WinAPI) | `58.41 MiB` | `80.43 MiB` | `1.38x` |
| Void-Pass Phase 1 (`dry_run=True`) p50 | `10.218 ms` (`9388 cand/s`) | `5.731 ms` (`17077 cand/s`) | `0.56x` |
| Void-Pass Phase 2 (`dry_run=False` submit) | `227.3 ops/s` (`4.40 ms/prop`) | `218.5 ops/s` (`4.58 ms/prop`) | `1.04x` |
| Void-Pass Phase 3 (`approve/reject` isolated) | `143.0 ops/s` (`p50 6.21 ms`) | `86.9 ops/s` (`p50 4.60 ms`) | `0.74x` |
| Warm 5D Retrieval (`max_hops=2`) p50 / p95 / p99 | `0.598 / 9.107 / 416.41 ms` | `0.262 / 335.71 / 894.45 ms` | p50 `0.44x` |
| Deep 5D Retrieval (`max_hops=4`) p50 / p95 / p99 | `0.823 / 8.463 / 426.242 ms` | `0.365 / 331.296 / 886.294 ms` | p50 `0.44x` |
| Mixed Load 5D (4R+1W) Combined / Reader p50 | `121.72 ops/s` (`p50 1.55 ms`) | `91.77 ops/s` (`p50 0.823 ms`) | `0.53x` |

## 2. Corpus Build & Live Operational Breakdown
- **Corpus Ingestion (`200,000` memories, `synchronous = FULL`):** `1194.91 s` (`167.38 ops/s`)
- **Air Layer Construction (`21,000` edges, `synchronous = FULL`):** `169.74 s` (`123.72 ops/s`, `p50 4.962 ms`, `p99 86.582 ms`)
- **Memory Footprint:** Peak Working Set `80.43 MiB` | Current Working Set `80.07 MiB` | Private Usage `70.3 MiB`
- **Hard Invariants:** `23/23 PASS` | `0` lock errors | `0` lost writes | `0` false Earth promotions | `0` FK violations | `PRAGMA integrity_check = ok`

## 3. `EXPLAIN QUERY PLAN` Audit Summary (`normal_runtime_no_analyze`)
- `void_pass_water_candidates`: `SEARCH w USING INDEX idx_water_active_timestamp (timestamp>? AND timestamp<?)` (`TEMP B-TREE: False`)
- `void_pass_earth_candidates`: `SEARCH e USING INDEX idx_earth_active_created_at (created_at>? AND created_at<?)` (`TEMP B-TREE: False`)
- Unintended Table Scans across all 6 queries: **`0`** (full verbatim output in `explain_query_plan_200k.txt`)

## 4. Test Environment, Limitations & Reproducibility

> **Important Note:** All timings and throughput numbers in this scorecard were measured on the specific local hardware and Windows/SQLite configuration listed below under `PRAGMA synchronous = FULL` and `WAL`. Other machines (different NVMe/SSD fsync latency, CPU clock speed, OS page cache, or concurrent background load) will yield different absolute numbers.

- **Penteract Version:** `v1.3.1` (`schema_version = 1.3.1`)
- **Python / SQLite:** Python `3.11.8` | SQLite `3.43.1` (100% Python stdlib runtime)
- **Host OS / Hardware:** `Windows-10-10.0.26300-SP0` | CPU: `Intel(R) Core(TM) i7-14700F` (`28` logical cores) | RAM: `63.76 GiB`
- **Durability & Determinism:** `PRAGMA synchronous = FULL`, `PRAGMA journal_mode = WAL`, `seed = 42`
- **Exact Command:** `python -m benchmarks.scaling.void_v131_scaling_ladder --memories 200000 --out benchmarks\results\v1.3.1-scaling\200k --seed 42 --queries 200 --readers 4`

### Verified Schema & Migration Checksums (`v1.3.1`)
- `FROZEN_V1_0_0_SCHEMA_SHA256`: `e28c94a55df408acfe4c6bd6ca86595bf00ac41c59e98eaba8a5d05d6c2dbe7d`
- `BASELINE_1_0_0_MIGRATION`: `e34ef10b7960e8a25e4c5b996450deda60baf2a6da976815b87cc15aab0678d1`
- `MIGRATION_1_0_0_TO_1_1_0`: `a1ba10857b6e7bf65607cfb5b9c664b75c809820f834e8d643b587412bebdf97`
- `MIGRATION_1_1_0_TO_1_2_0`: `100a5852972f55bd298cab8a53808cfca5af2f915535234b4f997b87292c0700`
- `MIGRATION_1_2_0_TO_1_3_0`: `d9f074185946c5b26a8f7d9cb13c1029ce9a154524e4c1bf19ff3cff5402bf2c`
- `MIGRATION_1_3_0_TO_1_3_1`: `bec5d528a85d3279385120a4adc6c891cc0817ea61a0f43abfae7f045065b890`
