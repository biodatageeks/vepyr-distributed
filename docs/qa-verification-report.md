# Distributed QA & Verification Report (`annotate` and `build-cache`)

- **Repository:** `biodatageeks/vepyr-distributed`
- **Initial Commit Under Test:** `ada5d0bad8fd48d67c5b0304a4cd8ea1942d3f24` (`origin/main`, post-PRs `#6`–`#19`, where F-01 through F-08 were identified)
- **Remediation Commits (included in `main` / this branch):**
  - [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21) (`c0bb9cb`) — fixes **F-01** through **F-07**
  - [PR #22](https://github.com/biodatageeks/vepyr-distributed/pull/22) (`5060ed7`, including merged [PR #23](https://github.com/biodatageeks/vepyr-distributed/pull/23)) — fixes **F-08** ([Issue #1](https://github.com/biodatageeks/vepyr-distributed/issues/1) contiguous slot coalescing & [Issue #2](https://github.com/biodatageeks/vepyr-distributed/issues/2) exon-density cost weighting)
- **Date:** 2026-12-18 – 2026-12-21
- **Primary Cluster (`x86_64`):** 5-node GCP cluster (`europe-central2-a`):
  - `master`: `e2-small` (2 vCPU, 2 GiB RAM, coordinator-only, no external IP)
  - `worker-1`..`worker-4`: 4× `n2-highmem-2` (2 vCPU, 16 GiB RAM, 60 GB local SSD `/data` each)
- **Cross-Architecture Host (`arm64`):** Apple M5 (macOS, `cargo test --all-targets` + release binary parity checks)
- **Single-Node Baseline & Validators:** `vepyr 0.11.0` (`datafusion-bio-functions v0.27.1`, `datafusion-bio-formats v1.17.0`), Ensembl VEP 116 GRCh38 `merged` cache, `bcftools`, `bgzip`, `tabix`, `zstd`, `pyarrow` (`24.0.0` on GCP, `25.0.1` on macOS)

---

## Executive Summary

An exhaustive end-to-end verification suite (**110+ distinct scenarios**) was executed against `vepyr_coord` and `vepyr_worker` covering both `annotate` (Groups A–E) and `build-cache` across all **7 Parquet cache entities** (Group K), including synthetic torture fixtures, 1:1 single-node `vepyr 0.11.0` parity checks, fault injection (`SIGKILL`, `SIGINT`, straggler contention, bad inputs), filesystem edge cases, full-genome HG002 (`4,096,123` variants) in `.vcf.zst` and `.vcf.gz`, full-`chr1` 7-entity cache construction (`144.86M` `variation` rows, `22.45M` `translation_sift` rows), and `arm64` vs `x86_64` cross-architecture parity.

### Headline Verdict

- **Core data integrity & correctness: PASS.** Across every valid annotation and cache-build scenario, `vepyr-distributed` exhibited **zero silent data loss**, **zero row/variant ordering errors**, **zero missing Parquet `PageIndex` or `sorting_columns` metadata**, and **100% bit-exact SHA-256 parity** with single-node `vepyr 0.11.0` (and with `arm64` Apple M5).
- **Multisample VCF correctness (`PR #14`): SUPERIOR TO `vepyr 0.11.0`.** On all tested multisample VCFs (3-sample mixed ploidy/variable `FORMAT`, 100-sample, symbolic `<DEL>`/`*` with 2 samples, and 50 samples × 50,861 real `chr22` variants), `vepyr-distributed` produced valid BGZF/tabix/bcftools-verified outputs with 100% genotype preservation, whereas single-node `vepyr 0.11.0` failed `bcftools view` (`Broken VCF record, the number of columns ... does not match the number of samples`).
- **Full-genome HG002 (`4,096,123` variants) & full-`chr1` 7-entity cache: PASS.**
  - Full HG002 from 2 GiB `master` completed in **242.9 s** (`.vcf.zst`, `1.29 GB`, `134.4 MiB` coordinator RSS) and **280.9 s** (`.vcf.gz`, `1.76 GB`, `114.5 MiB` coordinator RSS; `bgzip -t` PASS, `tabix -p vcf` PASS in `72 s`, `bcftools view -H` = `4,096,123` rows), both matching canonical VEP 116 SHA-256 `5fee6224bf135d80075712141cc06194e0730fa253ff8b131a9d25d661647ee9`.
  - Full `chr1` 7-entity build on `M=4` completed cleanly with `worker-1` peak RSS (`VmHWM`) at only **`1,775.0 MiB`** on a 16 GiB VM, with `translation_core` scaling **3.25×** (`48.37 s → 14.89 s`) and `translation_sift` (`22.45M` rows) scaling **3.26×** (`221.00 s → 67.78 s`) across `M=1,2,4` with identical SHA-256.
- **8 actionable findings uncovered** (2 bugs, 4 operational/UX risks, 2 consistency/performance observations), none of which cause silent output corruption. **All 8 findings have since been resolved on `main`:** **F-01 through F-07** in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21) (`c0bb9cb`) and **F-08** in [PR #22](https://github.com/biodatageeks/vepyr-distributed/pull/22) (`5060ed7`).

### Summary of Findings

| ID | Severity | Status | Area | Summary | Code Location (at `ada5d0b`) |
|---|---|---|---|---|---|
| **F-01** | Bug | **Fixed in PR #21** | `annotate` | CSI-only index (`.csi`) accepted by partition planner, falls back to 1 partition (`est_bytes=1`), then crashes workers with `invalid tabix header` | `src/partitioner.rs:65-69, 126-127` |
| **F-02** | Bug | **Fixed in PR #21** | `build-cache` | Non-existent `--chrom` (e.g., `--chrom 999`) silently exits `rc=0` with `rows=0` and creates `reference_policy.json` + empty entity dir, diverging from single-node `vepyr.build_cache` (`ValueError`) and `annotate` (`rc=1`) | `src/cache_build.rs:328-399` |
| **F-03** | Risk (Leak) | **Fixed in PR #21** | `annotate` & `build-cache` | `SIGINT` (`Ctrl+C`) exits immediately without unwinding `TempDirGuard`/`TempFileGuard`, leaking orphan spool dirs (`vepyr_dist_spool_*` / `vepyr_pqspool_*`) in `TMPDIR` (up to `1.3–2.5 GiB` per interrupted large run) | `src/bin/vepyr_coord.rs:231-232` |
| **F-04** | Risk (OOM) | **Fixed in PR #21** | `build-cache` (`M=1`) | Passing 1 worker (`M=1`) runs the entire plan **in-process on the coordinator** (worker receives 0 work), driving coordinator RSS to **4,649.8 MiB** on `chr1 translation` (vs `643.6–730.0 MiB` at `M=2/4`) — guaranteed OOM on a 2 GiB coordinator | `src/lib.rs:215-230` |
| **F-05** | Risk (Recovery) | **Fixed in PR #21** | `build-cache` (`--overwrite`) | `CacheReferencePolicy::preserve` parses Parquet footers of *all* existing `.parquet` shards across all 7 entities (including the target shard being overwritten), so a corrupt shard blocks `--overwrite` recovery until manually removed | `src/cache_metadata.rs:172-192` |
| **F-06** | UX Risk | **Fixed in PR #21** | `annotate` | Unrecognized `--out` extensions (e.g., `.bcf`, `.bz2`) silently fall back to uncompressed plain VCF text instead of rejecting or warning | `src/bin/vepyr_coord.rs:50-58` |
| **F-07** | Consistency | **Fixed in PR #21** | CLI / Planner | Asymmetric validation: `annotate` fails on `M>1, ppt=1` but accepts `--local-workers 0`; `build-cache` silently upgrades `ppt=0` and `ppt=1` to `2` on `M>1`, and only `translation_*` calls `ensure_plan_uses_workers` | `src/bin/vepyr_coord.rs:178, 305`; `src/cache_build.rs:336-344, 532, 667` |
| **F-08** | Perf Note | **Fixed in PR #22** | `annotate` | `P=512` on `chr22` (50,861 variants) stayed bit-exact with bounded FDs but slowed down **26.5×** (`185.27 s` vs `7.00 s` at `P=2`) due to per-partition chromosome context reload; fixed via contiguous slot coalescing (`211.57 s → 6.19 s`, `34.2×` faster) | `src/annotate_exec.rs` |

---

## 1. Detailed Root-Cause Analysis of Findings

### F-01 (Bug): `.csi`-Only Indexed VCF Accepted by Planner, Crashes Workers

- **Test ID:** `C04_csi_only_index`
- **Observed Behavior:** Given a BGZF VCF indexed exclusively with `tabix -C -p vcf` (`.vcf.gz.csi`, no `.tbi`), `vepyr_coord annotate` prints:
  ```text
  INFO vepyr_coord] Planned 1 byte-balanced intra-chromosome partitions across 4 worker nodes in 0.001s
  INFO vepyr_coord]   part 00: 1 region(s) [chr22:None..chr22:None] est_bytes=1
  Error: Shared(Execution("Failed to open indexed VCF: invalid tabix header"))
  ```
- **Root Cause:** `src/partitioner.rs:65-69` calls `discover_vcf_index(vcf_path)` and discards the returned `_fmt` (`IndexFormat::Tbi` vs `IndexFormat::Csi`), then passes `&index_path` unconditionally to `estimate_sizes_from_tbi(&index_path, ...)` (`src/partitioner.rs:126-127`). That function fails to parse CSI and silently falls back to `est_bytes=1`, after which workers fail inside upstream `annotate_vep` when opening the CSI file as tabix. Moreover, the error message on line 67 advertises `(.tbi/.csi)` even though CSI is unsupported.
- **Recommended Fix:** Inspect `_fmt` from `discover_vcf_index`: reject `IndexFormat::Csi` at plan time with an explicit actionable error (`"CSI index '{index_path}' is not supported; create a tabix index with 'tabix -p vcf'"`), and update the missing-index error string to reference `.tbi` only (matching `--help` in `src/bin/vepyr_coord.rs:162`).

### F-02 (Bug): Non-Existent `--chrom` Silently Succeeds (`rc=0`) in `build-cache`

- **Test ID:** `K11e_missing_chrom_999`
- **Observed Behavior:**
  - `vepyr_coord build-cache --entity regulatory --chrom 999 ...` exits **`rc=0`** (`rows: 0`, `file_bytes: 0`), writes `reference_policy.json`, and creates an empty `regulatory/` directory (no `.parquet` shard, no manifest entry).
  - By contrast, single-node `vepyr.build_cache(116, ..., chroms=["999"])` on the exact same raw cache raises:
    ```text
    ValueError: Requested contig(s) not present in raw cache at /data/raw_cache/homo_sapiens_merged/116_GRCh38: 999. Raw cache contains 2 contigs: 1, 22
    ```
  - And `vepyr_coord annotate --chrom chr99` fails cleanly with `rc=1` (`No indexed contigs matched`).
- **Root Cause:** `src/cache_build.rs:328-399` strips the `chr` prefix (`source_chrom`) and passes it into `EnsemblScanConfig` without verifying that `<raw_cache_root>/<source_chrom>` exists. Typographical errors in scripts (e.g., `--chrom chr23`, `--chrom M` vs `MT`) succeed silently.
- **Recommended Fix:** Validate that `Path::new(raw_cache_root).join(&source_chrom).is_dir()` (or check `bio.vep.chromosomes` in `provider_schema` metadata) before calling `preserve_root_metadata`, returning `DataFusionError::Plan` listing available contigs.

### F-03 (Resource Leak): `SIGINT` Leaves Orphan Spool Directories in `TMPDIR`

- **Test IDs:** `D11_sigint_mid_stream` (`annotate`), `K12b_sigint_variation_write_pass` (`build-cache`)
- **Observed Behavior:**
  - Interrupting `vepyr_coord annotate` mid-stream with `SIGINT` exited `-2` (`out_exists=False`), leaving `vepyr_dist_spool_2836_1797633521297815943_1` in `TMPDIR`.
  - Interrupting `vepyr_coord build-cache --entity variation --chrom 22` at `15 s` (during the Parquet chunk write pass) exited `-2` (`parquets=0`), leaving `vepyr_pqspool_6084_1797637592942292796_1` in `TMPDIR`.
  - Note: Normal error exits (including `SIGKILL` of a worker node in `D10`, `K15a`, `K15b`) **did** unwind cleanly and left **0** orphan files/directories.
- **Root Cause:** `src/bin/vepyr_coord.rs:231-232` uses plain `#[tokio::main] async fn main()` without a `tokio::signal::ctrl_c()` handler; OS default `SIGINT` disposition terminates immediately without running `Drop` for `TempDirGuard` or `TempFileGuard`. On full-genome HG002 or `chr1 variation`, each `Ctrl+C` can leak `1.3–2.5 GiB` of disk/tmpfs space.
- **Recommended Fix:** Race command execution against `tokio::signal::ctrl_c()` via `tokio::select!`, drop guards explicitly, and exit with status `130`.

### F-04 (Operational Risk): `M=1` `build-cache` Executes In-Process on Coordinator (`4.65 GiB` RSS)

- **Test ID:** `K14_chr1_translation_scaling_M1` (confirmed via `--show-plan` on `chr22`)
- **Observed Behavior:** When invoked with a single worker (`--workers http://10.186.0.11:9001`), `vepyr_coord build-cache --entity translation --chrom 1` logged:
  ```text
  WARN vepyr_distributed] This plan runs in the coordinator process; the worker receives no work
  ```
  and consumed **`4,649.8 MiB`** peak RSS inside `vepyr_coord`, compared to **`643.6 MiB`** at `M=2` and **`730.0 MiB`** at `M=4`.
- **Root Cause:** `datafusion-distributed` omits `DistributedExec` when `desired_tasks == 1`, and `ensure_plan_uses_workers` (`src/lib.rs:215-230`) permits non-distributed execution when `num_workers == 1` (logging a warning). On a cluster with a lightweight coordinator (`e2-small`, 2 GiB RAM, or a coordinator lacking local raw cache shards), `M=1` will OOM or fail to find local raw cache files even though a healthy remote worker is specified.
- **Recommended Fix:** Document clearly in `docs/cluster-deployment.md` and `README.md` that `M=1` executes locally inside `vepyr_coord` (not on the remote worker) and requires full worker-equivalent RAM and local data paths, or reject `--workers` with a single remote non-local endpoint unless `--allow-local-fallback` is set.

### F-05 (Recovery Edge Case): Corrupt Existing Shard Blocks `build-cache --overwrite`

- **Test ID:** `K15c` (discovered during initial `K15` fault-injection harness)
- **Observed Behavior:** If an output directory already contains a truncated/corrupt file at `<out>/variation/chr22.parquet` (or any other entity's `.parquet` path), running `vepyr_coord build-cache --entity variation --chrom 22 --overwrite` fails before building:
  ```text
  Error: Execution("failed to read Parquet shard schema '.../variation/chr22.parquet': Parquet error: Invalid Parquet file. Corrupt footer")
  ```
- **Root Cause:** `CacheReferencePolicy::preserve` (`src/cache_metadata.rs:172-192`) iterates over every `.parquet` file across all 7 `POLICY_ENTITIES` directories and validates its Parquet schema metadata — even for the exact `<entity>/<chrom>.parquet` shard being replaced under `--overwrite`.
- **Recommended Fix:** When `overwrite == true`, skip reconciling the specific `shard_path` currently being overwritten (while continuing to reconcile all other shards in the cache directory).

### F-06 (UX Risk): Silent Plain-Text VCF Written into Unrecognized Extensions

- **Test ID:** `C09_unknown_extension_bcf`
- **Observed Behavior:** Running `vepyr_coord annotate ... --out test.bcf` exited `rc=0` with `"output_format": "vcf"`, writing uncompressed plain-text VCF into `test.bcf`.
- **Root Cause:** `OutputFormat::from_path` (`src/bin/vepyr_coord.rs:50-58`) matches only `.zst`, `.gz`, and `.bgz`, mapping every other suffix to `OutputFormat::Plain`.
- **Recommended Fix:** Reject known unsupported container/compression extensions (`.bcf`, `.bz2`, `.xz`, `.lz4`, `.parquet`) with a clear CLI error (or restrict accepted extensions to `.vcf`, `.vcf.zst`, `.vcf.gz`, `.vcf.bgz` unless overridden).

### F-07 (Consistency): Asymmetric CLI Validation & Plan Guards (`ppt`, `local-workers`, `ensure_plan_uses_workers`)

- **Test IDs:** `B04`, `B06`, `K06` (all 7 entities + `translation`), `K11f`
- **Observed Behavior:**
  1. `--partitions-per-task 1` with `M=4`: `annotate` fails with `Configuration` error (`rc=1`, `B04`); `build-cache` logs a `WARN` and silently bumps `ppt` to `2` (`rc=0`, all 8 `K06` cases).
  2. `--partitions-per-task 0` with `M=4`: `build-cache` logs a `WARN` and silently bumps `ppt=0` to `2` (`K11f`).
  3. `--local-workers 0`: `annotate` accepts `0` without CLI error (`B06`, `rc=0`, bit-exact `chr22` output; coerced downstream).
  4. `ensure_plan_uses_workers` is called in `annotate`, `TranslationCore`, and `TranslationSift`, but omitted in `Variation` (both warm pass and build pass, `src/cache_build.rs:418, 532`) and `Transcript`/`Exon`/`Regulatory`/`Motif` (`src/cache_build.rs:667`).
- **Recommended Fix:** Reject `--local-workers 0` and `--partitions-per-task 0` in `clap` (`value_parser = clap::value_parser!(usize).range(1..)`), align `M>1, ppt=1` behavior between `annotate` and `build-cache`, and call `ensure_plan_uses_workers` uniformly on every `build-cache` entity plan.

### F-08 (Performance Note — Fixed in [PR #22](https://github.com/biodatageeks/vepyr-distributed/pull/22)): High Partition Count Context-Reload Overhead (`P=512`)

- **Tracking Issue & Fix:** [biodatageeks/vepyr-distributed#1](https://github.com/biodatageeks/vepyr-distributed/issues/1) (*perf: avoid repeating chromosome setup for every partition*) — fixed in [PR #22](https://github.com/biodatageeks/vepyr-distributed/pull/22) (`5060ed7`, also including [Issue #2](https://github.com/biodatageeks/vepyr-distributed/issues/2) / [PR #23](https://github.com/biodatageeks/vepyr-distributed/pull/23) exon-density cost weighting).
- **Test ID:** `B07_partitions_512`
- **Observed Behavior (at `ada5d0b`):** On `chr22` (50,861 variants, `M=4`, `ppt=2`):
  - `P=1`: `11.29 s`
  - `P=2`: `7.00 s`
  - `P=16` (default for `M=4, ppt=2`): `9.80 s`
  - `P=512` (`MAX_PARTITIONS`): **`185.27 s`** (**26.5×** slower than `P=2`)
- **Post-PR #22 Verification (5-node GCP cluster, `M=4`, `ppt=2`, `lw=1`):**
  - `chr22` (`P=512`): **`211.57 s → 6.19 s`** (**34.2× faster**), chromosome setups `512 → 8` (`-98.4%`), sum worker `VmHWM` `12,195 MB → 4,797 MB` (`-60.7%`), exact SHA-256 `19efe3c74723b858…`.
  - `chr1` (`P=16`, 2 interleaved reps): **`30.10 s → 23.33 s`** (`-22.5%`), setups `16 → 8`, sum worker `VmHWM` `-23.3%`, exact SHA-256 `e9703e5e…`.
  - `HG002` WGS (`P=32` / `P=64`): **`244.53 s → 220.55 s`** (`-9.8%`, `53 → 29` setups) and **`254.24 s → 221.21 s`** (`-13.0%`, sum `VmHWM` `-13.4%`); exon-density cost weighting (`β = 0.10`) further cut whole-genome `finish_gap` by `53.5–55.6%` (`33.4 → 15.5 s` at `P=16`, `39.2 → 17.4 s` at `P=32`) and `idle_total` by `30–40%` (`6.26% → 4.41%` / `6.85% → 4.11%`), exact SHA-256 `5fee6224bf135d80…`.
- **Note on upstream scope:** Single-stream peak RSS remains dominated (~95%) by full-chromosome context loading inside upstream `datafusion-bio-functions`, which is separate from `vepyr-distributed`.

---

## 2. `annotate` Verification Matrix (Groups A–E)

### Group A: VCF Formats, Schema, Multisample & Biological Torture Cases (1:1 vs `vepyr 0.11.0`)

All synthetic and real fixtures were validated with `bgzip -t`, BGZF 28-byte EOF marker check, `tabix -p vcf` + region query, `bcftools view -H`, and 1:1 SHA-256 comparison against single-node `vepyr 0.11.0` (`--everything` + HGVS + GRCh38 FASTA).

| ID | Fixture / Scenario | Output Format | Rows | `bcftools` / `bgzip` / `tabix` | Single-Node `vepyr 0.11.0` Parity | Status |
|---|---|---|---|---|---|---|
| `A01` | Sites-only VCF (8 cols, no `FORMAT`/samples) | `.vcf.gz` | 60 | PASS / PASS / PASS | Exact SHA-256 (`2cd4c5fa...`) | **PASS** |
| `A02` | Single-sample (`HG002`) | `.vcf` | 60 | PASS / n/a / n/a | Exact SHA-256 (`f42730ac...`), JSON `body_sha256` match | **PASS** |
| `A03` | Single-sample (`HG002`) | `.vcf.zst` | 60 | PASS / `zstd -t` PASS | Exact SHA-256 (`f42730ac...`) | **PASS** |
| `A04` | Single-sample (`HG002`) | `.vcf.gz` | 60 | PASS / PASS / PASS | Exact SHA-256 (`f42730ac...`) | **PASS** |
| `A05` | Single-sample (`HG002`) | `.vcf.bgz` | 60 | PASS / PASS / PASS | Exact SHA-256 (`f42730ac...`) | **PASS** |
| `A06` | **Multisample (3 samples: `001`, `NA12878-r1.A`, `S_3`)**, mixed ploidy, variable `FORMAT`, `AD`/`PL`, missing `./.` | `.vcf.gz` | 60 | **PASS / PASS / PASS**; 100% GT & names preserved | Single-node `vepyr 0.11.0` **FAILED `bcftools`** (`0 vs 3` cols); dist `c3d352fa...` valid | **PASS** |
| `A07` | **Multisample (100 samples, 109 columns)** | `.vcf.gz` | 200 | **PASS / PASS / PASS**; 109 cols & 100% GTs preserved | Single-node `vepyr 0.11.0` **FAILED `bcftools`** (`0 vs 100` cols); dist `859bf489...` valid | **PASS** |
| `A08a/b` | **Biological & BGZF Torture:** >70 KiB `INFO` line (exceeds 65,536 B BGZF block), 40 KiB incompressible base64 `INFO`, >1 kb deletion, >600 bp insertion, `POS=1`, duplicate `POS`, multi-allelic (5 ALTs), pre-existing `CSQ` | `.vcf.gz`, `.vcf.zst` | 12 | PASS / PASS / PASS; single `##INFO=<ID=CSQ>` header | Exact SHA-256 (`5e9c8d34...`) across both formats | **PASS** |
| `A09` | Symbolic `<DEL>` + spanning deletion `*` (2 samples) | `.vcf.gz` | 3 | **PASS / PASS / PASS**; 100% GTs preserved | Single-node `vepyr 0.11.0` **FAILED `bcftools`** (`0 vs 2` cols); dist `00326aca...` valid | **PASS** |
| `A10a/b/c` | Multi-block `chr22` + 20 Mb empty gap + 1-var `chr21` (`P=16`) | `.vcf`, `.vcf.zst`, `.vcf.gz` | 4,003 | PASS / PASS / PASS (`chr21`, `chr22` in tabix) | Exact SHA-256 (`a7da755a...`) across all 3 formats | **PASS** |
| `A11` | Non-alphabetical contig order (`chr22`, `chr2`, `chr10`) | `.vcf.gz` | 6 | PASS / PASS / PASS; preserved `['chr22','chr2','chr10']` | Exact SHA-256 (`0f25d47e...`) | **PASS** |
| `A12` | Unknown contig (`chrEBV`) absent from cache + `chr22` | `.vcf.gz` | 1 | PASS / PASS / PASS (`chr22` kept, `chrEBV` skipped) | Exact SHA-256 (`4c3212c0...`) — matches upstream | **PASS** |
| `A13` | Empty 0-variant indexed VCF (`HG002` header) | `.vcf.gz` | 0 | PASS / PASS / PASS (valid 0-row BGZF + EOF) | Exact SHA-256 (`e3b0c442...`) | **PASS** |
| `A14a/b` | Single 1-variant VCF on `M=4, P=16` (15 empty partitions) | `.vcf.gz`, `.vcf.zst` | 1 | PASS / PASS / PASS | Exact SHA-256 (`2fb965bf...`) | **PASS** |
| `A15` | `VCFv4.1` header | `.vcf.gz` | 10 | PASS / PASS / PASS (`##fileformat=VCFv4.1` preserved) | Exact SHA-256 (`dd4e0db7...`) | **PASS** |
| `A16` | Windows `CRLF` (`\r\n`) input records | `.vcf.gz` | 10 | PASS / PASS / PASS (0 `\r` in output) | Exact SHA-256 (`dd4e0db7...`) | **PASS** |

### Group B: Cluster Topology, Partitioning, Concurrency & Large Multisample (`chr22`, 50,861 variants)

Canonical `chr22` reference SHA-256 (verified 1:1 against single-node `vepyr 0.11.0` in `REF_B00`, `11.12 s`): `19efe3c74723b8582d0ee9a74cc50342384d85c46c723d3ac52791de7b07843a`.

| ID | Configuration | Rows | Time (s) | Key Verification | Status |
|---|---|---|---|---|---|
| `B01` | Default CLI flags (`M=4, ppt=2, lw=2, P=16`) from `master` | 50,861 | 9.80 | Exact `chr22` SHA; **all 4 workers confirmed active** (`w1`: 32L/8986B, `w2`: 32L/8986B, `w3`: 32L/8986B, `w4`: 25L/6707B) | **PASS** |
| `B02a/b/c` | Scaling invariance: `M=1` (`P=4`), `M=2` (`P=8`), `M=4` (`P=16`) | 50,861 | 15.14 / 11.37 / 10.49 | Exact `chr22` SHA across all 3 cluster sizes | **PASS** |
| `B03` | `M=4, ppt=4` (`P=32`) | 50,861 | 14.81 | Exact `chr22` SHA | **PASS** |
| `B04` | `M=4, ppt=1` (negative guard) | 0 | 0.02 | Rejected (`rc=1`, no output): `"4 workers were given, but this plan would run entirely in the coordinator..."` | **PASS** |
| `B05` | `lw=1`, `lw=2`, `lw=4` (`M=4, P=16`) | 50,861 | 8.67 / 9.01 / 9.41 | Exact `chr22` SHA across all `local-workers` values | **PASS** |
| `B06` | `lw=0` edge case | 50,861 | — | Accepted (`rc=0`), exact `chr22` SHA — see **F-07** | **FINDING** |
| `B07` | `--partitions` boundaries: `0`, `1`, `2`, `512`, `513` | 50,861 | `0`: rc=1; `1`: 11.29; `2`: 7.00; `512`: 185.27; `513`: rc=1 | `0` and `513` rejected cleanly; `1`, `2`, `512` exact `chr22` SHA — see **F-08** | **PASS / PERF** |
| `B08a–d` | `--chrom`: `chr22`, `22`, `chr21,chr22`, `chr99` | 50,861 / 4,003 / rc=1 | 9.52 / 9.28 / 4.97 / 0.01 | Exact SHA matches; missing `chr99` rejected (`rc=1`) | **PASS** |
| `B09` | Repeatability (2 back-to-back `.vcf.gz` runs) | 50,861 | — | Identical body SHA; only 1 header line differs (provenance output path) | **PASS** |
| `B10` | **Large Multisample: 50 samples × 50,861 real `chr22` rows** (`32.1 MB` BGZF, 59 cols) | 50,861 | **13.87** | `bgzip -t` PASS, `tabix -p vcf` PASS, `bcftools` 50,861 rows, head+tail 500 GTs 100% preserved, coord RSS **`120.7 MiB`** | **PASS** |
| `B11` | `TOKIO_WORKER_THREADS=1` on all 4 workers with `ppt=2` | 50,861 | 8.67 | Exact `chr22` SHA, zero deadlock under single-threaded Tokio runtime | **PASS** |

### Group C: Filesystem, Paths, Overwrite & Index Hygiene

| ID | Scenario | Outcome | Status |
|---|---|---|---|
| `C01` | Input & output paths containing spaces + apostrophe (`dir with spaces/s'1/in file.vcf.gz`) | Exact SHA, `bgzip`/`tabix`/`bcftools` PASS (`1.97 s`) | **PASS** |
| `C02` | Cross-filesystem spooling (`TMPDIR=/tmp` → `/data` output, `EXDEV` test) | Exact SHA (`2.09 s`), no cross-device rename failure | **PASS** |
| `C03` | Symlinked input `.vcf.gz` + `.tbi` | Exact SHA (`1.96 s`) | **PASS** |
| `C04` | **CSI-only index (`.vcf.gz.csi`, no `.tbi`)** | Planned 1 partition (`est_bytes=1`), crashed workers with `invalid tabix header` — see **F-01** | **BUG** |
| `C05` | Read-only input directory (`chmod 0555`) | Exact SHA (`1.96 s`) | **PASS** |
| `C06` | Output exists without `--overwrite` | Refused (`rc=1`), original output + `.tbi` untouched | **PASS** |
| `C07` | Smaller `--overwrite` replacing larger `.vcf.gz` with existing `.tbi` | Replaced (`12,609 → 4,592 B`), **stale `.tbi` cleanly removed**, new BGZF valid | **PASS** |
| `C08` | Failed `--overwrite` (missing cache) on existing `.vcf.gz` + `.tbi` | Failed (`rc=1`), **old `.vcf.gz` AND old `.tbi` preserved intact** | **PASS** |
| `C09` | Unknown output extension (`--out test.bcf`) | Exited `rc=0`, silently wrote plain VCF text (`output_format=vcf`) — see **F-06** | **FINDING** |
| `C10` | Non-existent output parent directory | Failed (`rc=1`, `No such file or directory`, `0.016 s`) | **PASS** |

### Group D: Negative Inputs, Fault Injection, Concurrency & Daemon Longevity

| ID | Scenario | Outcome | Status |
|---|---|---|---|
| `D01`–`D06` | Missing VCF, missing `.tbi`, truncated BGZF, samples without `FORMAT`, missing cache dir, missing FASTA | All 6 rejected (`rc=1`, `0.009–0.057 s`), 0 partial outputs | **PASS** |
| `D07` | Unreachable worker (`127.0.0.1:19998`) | Fast-fail (`rc=1`, `0.018 s`, `ConnectionRefused`), 0 partial outputs | **PASS** |
| `D08a/b` | Mixed worker URLs (`host:port,http://host:port/`) & duplicate worker URL (`W1,W1`) | Both `rc=0` with exact `chr22` SHA (`12.33 s` / `23.31 s`) | **PASS** |
| `D09` | Incomplete cache dir (missing `variation/chrom_manifest.json`) | Rejected (`rc=1`), 0 partial outputs | **PASS** |
| `D10` | **`SIGKILL` `worker-4` mid-stream** during `chr1` annotation (from `master`) | Coordinator failed cleanly (`h2 protocol error: broken pipe`), `out_exists=False`, **0 leftover temp/spool dirs** | **PASS** |
| `D11` | **`SIGINT` (`Ctrl+C`) mid-stream** during `chr22` annotation | `rc=-2`, `out_exists=False`, **leaked spool dir `vepyr_dist_spool_*` in `TMPDIR`** — see **F-03** | **FINDING** |
| `D12` | Two concurrent coordinators (`chr22` 50k + `boundary_gap` 4k) sharing all 4 workers | Both `rc=0` (`15.17 s`, `11.34 s`) with exact respective SHA-256 digests (`19efe3c7...`, `a7da755a...`) | **PASS** |
| `D13` | 10 consecutive runs (8 ok + 2 failing) on long-lived `worker-1` daemon | **FDs `10 → 10` (delta `0`)**, 0 leftover spool dirs; RSS `1855.4 → 1840.2 → 2084.0 MiB` (`+228.6 MiB`, `mimalloc` arena retention) | **PASS** |
| `D14` | **Straggler `worker-4`** (4× `yes` CPU-burn loops on 2-vCPU VM) during `chr22` (`P=16`) | Completed cleanly (`24.67 s`), exact `chr22` SHA, coordinator RSS bounded at **`103.3 MiB`** | **PASS** |

### Group E: Production-Scale Annotation (`chr1` 323k & Full Genome HG002 4.1M from `e2-small` `master`)

| ID | Dataset & Format | Config | Rows | Plan (s) | Flight (s) | Assemble (s) | Total (s) | Output Size | Coord RSS | Validators & SHA-256 Parity | Status |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `E01a` | `chr1` plain `.vcf` | `M=4, P=8, lw=1` | 323,430 | 0.08 | 23.60 | 22.02 | **45.73** | 2,414.3 MB | 230.3 MiB | `bcftools` PASS; exact `e9703e5e...` | **PASS** |
| `E01b` | `chr1` `.vcf.zst` | `M=4, P=8, lw=1` | 323,430 | 0.08 | 22.35 | **0.07** | **22.60** | 106.8 MB | 119.1 MiB | `zstd -t` PASS; exact `e9703e5e...` | **PASS** |
| `E01c` | `chr1` `.vcf.gz` (BGZF) | `M=4, P=8, lw=1` | 323,430 | 0.07 | 24.63 | **0.10** | **24.84** | 144.9 MB | 129.7 MiB | `bgzip -t`, `tabix`, `bcftools` PASS; exact `e9703e5e...` | **PASS** |
| `E01d` | `chr1` `.vcf.gz` (`lw=2`) | `M=4, P=8, lw=2` | 323,430 | 0.07 | 27.70 | **0.16** | **27.96** | 144.8 MB | 146.8 MiB | `bgzip -t`, `tabix`, `bcftools` PASS; exact `e9703e5e...` | **PASS** |
| `E02a` | **Full HG002 `.vcf.zst`** | `M=4, P=32, lw=1` | **4,096,123** | 0.11 | 224.85 | 17.94 | **242.94** | 1.29 GB | **134.4 MiB** | `zstd -t` PASS; exact VEP 116 `5fee6224bf135d80...` | **PASS** |
| `E02b` | **Full HG002 `.vcf.gz` (BGZF)** | `M=4, P=32, lw=1` | **4,096,123** | 0.23 | 249.22 | 31.28 | **280.89** | 1.76 GB | **114.5 MiB** | `bgzip -t` PASS, **`tabix -p vcf` PASS (72 s)**, `bcftools` **4,096,123** rows; exact `5fee6224bf135d80...` | **PASS** |

---

## 3. `build-cache` Verification Matrix (Group K — All 7 Entities)

### K00–K05: Full 7-Entity `chr22` Scratch Build vs Single-Node `vepyr 0.11.0` + E2E Annotation

Single-node `vepyr.build_cache` (`vepyr 0.11.0`, `partitions=2`) built all 7 entities for `chr22` in **329.17 s** (`K00`). Distributed `M=4, ppt=2` built all 7 entities into an empty output directory in **65.80 s** sum of entity build times (**5.0× faster**) with **100% parity** on every structural and content invariant:

| Entity (`chr22`, `M=4`) | Rows | Size (MB) | RGs (Dist / Ref) | Sorted & Strict Keys | `sorting_columns` == Ref | `PageIndex` | Warm / Cold Rows | Content SHA-256 == Ref | Coord RSS | Time (s) | Status |
|---|---|---|---|---|---|---|---|---|---|---|---|
| `transcript` | 19,454 | 4.37 | 1 / 1 | PASS | PASS (`[]`) | PASS | n/a | PASS (`230bbd0b...`) | 336.6 MiB | 5.21 | **PASS** |
| `exon` | 173,226 | 1.43 | 4 / 4 | PASS | PASS (`[]`) | PASS | n/a | PASS (`7a17d423...`) | 231.2 MiB | 4.39 | **PASS** |
| `regulatory` | 7,091 | 0.13 | 1 / 1 | PASS | PASS (`[]`) | PASS | n/a | PASS (`22ab4d6f...`) | 85.0 MiB | 0.42 | **PASS** |
| `motif` | 18,874 | 0.53 | 1 / 1 | PASS | PASS (`[]`) | PASS | n/a | PASS (`77826e2a...`) | 129.4 MiB | 0.49 | **PASS** |
| `variation` | **15,148,238** | 398.37 | 24 / 16 | PASS | PASS | PASS | **821,809 / 14,326,429** (exact) | PASS (`4ee4b8e7...`) | 209.1 MiB | 33.30 | **PASS** |
| `translation_core` | 12,708 | 5.43 | 1 / 1 | PASS | PASS (`[]`) | PASS | n/a | PASS (`4879523f...`) | 249.3 MiB | 3.83 | **PASS** |
| `translation_sift` | **5,172,962** | 203.35 | 10 / 6 | PASS (strict) | PASS (`key`) | PASS | n/a | PASS (`0eaa8291...`) | 249.3 MiB | 18.16 | **PASS** |

- **`K02` Cross-entity `transcript_uid` consistency (`chr22`):** **PASS** (`19,454` transcript UIDs, `11,731` distinct SIFT UIDs, **`0` missing**).
- **`K03` Cache-root metadata parity:** **PASS** (`reference_policy.json` exact SHA-256 match, `107 B`, mode `0o644` == single-node `0o644`).
- **`K04` End-to-End Annotation on Freshly Built 7-Entity Distributed Cache (50,861 real `chr22` variants):** **PASS** — `vepyr.annotate()` on single-node cache == `vepyr.annotate()` on distributed cache == `vepyr_coord annotate` on distributed cache (`19efe3c74723b8582d0ee9a74cc50342384d85c46c723d3ac52791de7b07843a`, 100% bit-exact!).
- **`K05` `M=1` vs `M=4` vs single-node (`chr22`):** **PASS** (`translation_core`, `translation_sift`, `variation` exact SHA-256 match).

### K06–K12b & K15: Edge Cases, Resume, Locking, Metadata & Fault Injection

| ID | Scenario | Outcome | Status |
|---|---|---|---|
| `K06` | `M=4, ppt=1` across all 7 entities + `translation` (8 runs) | All 8 logged `WARN` and auto-upgraded `ppt=1 → 2` (`rc=0`, valid shard written) — see **F-07** | **FINDING** |
| `K07` | `--entity translation` resume without `--overwrite` (only `translation_core` exists) | Skipped `translation_core` (`skipped: true`), rebuilt `translation_sift` with exact SHA-256; 2nd run when both exist refused (`rc=1`) | **PASS** |
| `K08` | Conflicting `reference_policy.json` (`--source-type ensembl` into `merged` dir) | Refused (`rc=1`), existing `reference_policy.json` intact | **PASS** |
| `K09` | Concurrent `chr1` + `chr22` `build-cache` into same `--out` dir (`flock` test) | Both `rc=0` (`2.15 s` / `0.84 s`), `chrom_manifest.json` cleanly contains `["chr1", "chr22"]` | **PASS** |
| `K10a` | `chr_synonyms.txt` copy, permissions (`0o640`), and stale removal when rebuilt from raw cache without it | Exact bytes copied, mode `0o640` preserved, stale `chr_synonyms.txt` cleanly deleted on rebuild | **PASS** |
| `K10b` | 0-row overwrite (`motif` on `1-1000000_reg.gz`) over existing `chr22.parquet` + manifest (`chr1`, `chr22`) | `rc=0`, old `chr22.parquet` deleted, `chr22` removed from manifest while `chr1` preserved | **PASS** |
| `K10c` | 0-warm-row `variation` shard (200 cold `chr22` variants, `MAF < 0.01`) vs single-node `vepyr 0.11.0` | `rows=200`, `warm=0`, `cold=200`, sorted, exact SHA-256 match (`0100b916...`) | **PASS** |
| `K11a–d` | `--cache-version 115` on context/variation/translation; unknown `--entity` | All 4 rejected cleanly (`rc=1`, 0 shards written) | **PASS** |
| `K11e` | Missing chromosome `--chrom 999` | Exited `rc=0` with `rows=0` (diverges from single-node `ValueError`) — see **F-02** | **BUG** |
| `K11f` | `--partitions-per-task 0` on `M=4` | Logged `WARN` and auto-upgraded `0 → 2` (`rc=0`) — see **F-07** | **FINDING** |
| `K11g/h` | Cross-FS `TMPDIR=/tmp` (`EXDEV`) & `ppt=4` parity (`regulatory chr22`) | Both `rc=0`, exact SHA-256 (`0.41 s` / `0.46 s`) | **PASS** |
| `K12/K12b` | `SIGINT` during `variation chr22` (at `3 s` warm pass & `15 s` write pass) | `rc=-2`, 0 `.parquet` written; write-pass `SIGINT` leaked `vepyr_pqspool_*` in `TMPDIR` — see **F-03** | **FINDING** |
| `K15a/b` | **`SIGKILL` `worker-4` mid-stream** during `variation` (`12 s`) and `translation_sift` (`6 s`) with valid existing shard + `--overwrite` | Both failed cleanly (`h2 protocol error: broken pipe`), **old valid Parquet shard SHA-256 preserved byte-for-byte**, **0 leftover temp/spool files** | **PASS** |
| `K15c` | `--overwrite` over a corrupt/truncated existing `.parquet` file | Refused in `preserve_root_metadata` (`Corrupt footer`) before build — see **F-05** | **FINDING** |

### K13–K14: Full `chr1` 7-Entity Scale Build (`M=4`) & `translation` Scaling (`M=1, 2, 4`)

| Entity (`chr1`, `M=4, ppt=2`) | Rows | Size (MB) | Row Groups | Sorted & Strict | `sorting_columns` | `PageIndex` | Coord RSS | `worker-1` `VmHWM` | Time (s) | Status |
|---|---|---|---|---|---|---|---|---|---|---|
| `transcript` | 83,024 | 19.1 | 2 | PASS | `[]` | PASS | 900.1 MiB | 550.6 MiB | **16.10** | **PASS** |
| `exon` | 744,856 | 7.4 | 15 | PASS | `[]` | PASS | 308.5 MiB | 550.6 MiB | **17.83** | **PASS** |
| `regulatory` | 35,930 | 0.7 | 1 | PASS | `[]` | PASS | 135.1 MiB | 550.6 MiB | **1.78** | **PASS** |
| `motif` | 91,382 | 2.6 | 2 | PASS | `[]` | PASS | 223.4 MiB | 550.6 MiB | **2.14** | **PASS** |
| `translation_core` | 53,599 | 37.3 | 2 | PASS | `[]` | PASS | 730.0 MiB | 1,775.0 MiB | **14.89** | **PASS** |
| `translation_sift` | **22,451,193** | 893.2 | 27 | PASS (strict) | `[key]` | PASS | 730.0 MiB | **1,775.0 MiB** | **67.78** | **PASS** |
| `variation` | **144,862,602** | 2,501.0 | 152 | PASS | `[tier, start]` | PASS | 708.3 MiB | **1,775.0 MiB** | **257.43** (`68.9` warm + `188.2` write) | **PASS** |

- **`chr1` `variation` tier split:** `5,923,364` warm + `138,939,238` cold = `144,862,602` rows.
- **`chr1` cross-entity `transcript_uid` consistency (`K13`):** **PASS** (`83,024` transcript UIDs, `49,401` distinct SIFT UIDs, **`0` missing**).

#### `chr1` `--entity translation` Horizontal Scaling (`PR #17` / `PR #18`)

| Workers (`M`) | `translation_core` (s) | Speedup (`core`) | `translation_sift` (s) | Speedup (`sift`) | Efficiency (`sift`) | Coord Peak RSS | SHA-256 Parity vs `M=4` |
|---|---|---|---|---|---|---|---|
| `M=1` (in-process coord, see **F-04**) | 48.37 | 1.00× | 221.00 | 1.00× | 100.0% | **4,649.8 MiB** | `core`: exact, `sift`: exact |
| `M=2` (`worker-1..2`) | 26.64 | 1.82× | 122.41 | 1.81× | 90.3% | **643.6 MiB** | `core`: exact, `sift`: exact |
| `M=4` (`worker-1..4`) | **14.89** | **3.25×** | **67.78** | **3.26×** | **81.5%** | **730.0 MiB** | Baseline (`9fa73c9a...` / `a49c7fd4...`) |

---

## 4. Local Cargo Test Suite & Cross-Architecture Parity (`arm64` vs `x86_64`)

- **`cargo test --all-targets` (`arm64` Apple M5, Rust 1.95):** **53/53 PASS** at `ada5d0b` (40 unit + 13 integration, `3.92 s`), expanded to **75/75 PASS** on `main` (`5060ed7`: 53 lib unit + 2 CLI unit + 20 integration) after PR #21 and PR #22.
- **Cross-Architecture Bit-Exact Parity (`arm64` Apple M5 vs `x86_64` GCP):**

| Workload (`chr22`) | Metric | `arm64` (Apple M5) | `x86_64` (GCP Cluster) | Match |
|---|---|---|---|---|
| `annotate` (50,861 HG002 variants) | Uncompressed VCF body SHA-256 | `19efe3c74723b8582d0ee9a74cc50342384d85c46c723d3ac52791de7b07843a` | `19efe3c74723b8582d0ee9a74cc50342384d85c46c723d3ac52791de7b07843a` | **EXACT** |
| `translation_sift` (5,172,962 rows) | Raw Arrow buffer SHA-256 | `1a54ced8ba454119168247db...` | `1a54ced8ba454119168247db...` | **EXACT** |
| `variation` (15,148,238 rows) | Raw Arrow buffer SHA-256 | `54a71a03a84247836eb907a7...` | `54a71a03a84247836eb907a7...` | **EXACT** |
| `translation_core` (12,708 rows) | Raw Arrow buffer SHA-256 | `91cd760e4d15f5d40a09092a...` | `91cd760e4d15f5d40a09092a...` | **EXACT** |

*(Note: Schema-inclusive Parquet hashes differ only in the `bio.vep.chromosomes` metadata key when comparing caches built from a full raw-cache directory vs a 2-contig subset directory; row payloads are bit-for-bit identical.)*

---

## 5. Prioritized Recommendations & Suggested CI Additions

1. **~~Fix F-01~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** `src/partitioner.rs` rejects non-`.tbi` (`.csi`) indexes at plan time with an explicit `tabix -p vcf` message; covered by `partitioner_rejects_csi_only_index`.
2. **~~Fix F-02~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** Workers (`EnsemblCacheScanExec` & `VepVariationBuildExec`) validate that the requested contig directory exists in raw cache and entity directory creation is deferred until write time, keeping thin-coordinator deployments working; covered by `build_cache_rejects_missing_chrom_and_zero_partitions_per_task`.
3. **~~Fix F-03~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** `src/bin/vepyr_coord.rs` catches `tokio::signal::ctrl_c()` and drops `TempDirGuard`/`TempFileGuard` cleanly before exiting with code `130`; covered by `cli_sigint_cleans_up_spool_and_temp_files`.
4. **~~Address F-05~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** `CacheReferencePolicy::preserve` skips reconciling the target shard path when `--overwrite` is enabled; covered by `overwrite_skips_corrupt_target_shard_only` and `build_cache_overwrite_recovers_corrupt_target_shard`.
5. **~~Tighten F-06 & F-07~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** Unsupported `--out` extensions and zero values for `--local-workers`/`--partitions-per-task` are rejected, and `ensure_plan_uses_workers` is invoked uniformly across all 7 cache entities.
6. **~~Address F-04~~ (Fixed in [PR #21](https://github.com/biodatageeks/vepyr-distributed/pull/21)):** Single non-loopback `--workers` (`M = 1`) now requires explicit `--allow-local-exec` and is documented in `docs/cluster-deployment.md`.
7. **~~Track F-08~~ (Fixed in [PR #22](https://github.com/biodatageeks/vepyr-distributed/pull/22), `5060ed7`):** `vep_annotate_scale_up_leaf_node_handler` and `VepAnnotateExec::execute` assign contiguous weight-balanced slots and coalesce adjacent partitions within each slot (cutting `chr22 P=512` from `211.57 s → 6.19 s` and `HG002 P=32` setups from `53 → 29`), and `plan_balanced_vcf_partitions_with_cache` weights multi-contig partitions by exon density (`exon/chrom_manifest.json`); covered by `contiguous_slot_tests`, `two_worker_contiguous_merge_coalesces_adjacent_partitions_bit_exact`, and `two_worker_multi_chrom_coalesced_slot_preserves_order_bit_exact`. *(Upstream region-scoped context loading in `datafusion-bio-functions` remains separate.)*
8. **Additional Lightweight CI Regression Tests (`tests/distributed_integration.rs`):**
   - Multisample VCF (3 samples, mixed ploidy, variable `FORMAT`) + sites-only VCF + symbolic `<DEL>`/`*` + >65 KiB `INFO` line (multi-block BGZF record) + empty 0-variant VCF.
   - `build-cache` concurrent multi-chrom manifest `flock` test.
