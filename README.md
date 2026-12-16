# vepyr-distributed

[![CI](https://github.com/biodatageeks/vepyr-distributed/actions/workflows/ci.yml/badge.svg)](https://github.com/biodatageeks/vepyr-distributed/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.95%2B-orange.svg?logo=rust&logoColor=white)](Cargo.toml)
[![DataFusion](https://img.shields.io/badge/DataFusion-55.2-blue.svg)](https://datafusion.apache.org/)
[![DataFusion Distributed](https://img.shields.io/badge/DataFusion%20Distributed-5.0-24B064.svg)](https://datafusion-contrib.github.io/datafusion-distributed/)

Distributed intra-chromosome variant annotation and Ensembl Parquet cache construction for **[vepyr](https://github.com/biodatageeks/vepyr)**, built on **[Apache DataFusion Distributed](https://datafusion-contrib.github.io/datafusion-distributed/)** over Arrow Flight gRPC.

## Overview

`vepyr-distributed` generalizes VEPYR's single-node **intra-chromosome balanced partitioning** across physically separate cluster nodes using DataFusion's distributed physical planner, custom `ExecutionPlan` extensions, and Arrow Flight transport.

It is the distributed companion to [vepyr](https://github.com/biodatageeks/vepyr), [datafusion-bio-functions](https://github.com/biodatageeks/datafusion-bio-functions), and [datafusion-bio-formats](https://github.com/biodatageeks/datafusion-bio-formats) — reusing their upstream crates directly (`v0.27.1` and `v1.17.0`, pinned to DataFusion `55.2` / Arrow `59` / Parquet `59`) with **zero forks**, zero `bcftools` scatter/gather steps, and bit-exact SHA-256 parity against Ensembl VEP 116.

## Components

| Component | Description | Status |
|-----------|-------------|--------|
| **[vepyr_worker](src/bin/vepyr_worker.rs)** | Stateless Arrow Flight gRPC worker daemon executing remote DataFusion stages decoded via `VepDistributedCodec` | ✅ |
| **[vepyr_coord](src/bin/vepyr_coord.rs)** | Coordinator CLI (`annotate`, `build-cache`) wiring `datafusion-distributed` planner hooks and deterministic assembly | ✅ |
| **[partitioner](src/partitioner.rs)** | Tabix-based intra-chromosome byte-balanced partitioning reusing `estimate_sizes_from_tbi` and `balance_partitions` | ✅ |
| **[annotate_exec](src/annotate_exec.rs)** | `VepAnnotateExec` leaf operator (`annotate_vep(regions)`), zstd wire framing, disk-backed coordinator spooler, RFC 8878 `.vcf.zst` and BGZF `.vcf.gz` passthrough | ✅ |
| **[cache_scan_exec](src/cache_scan_exec.rs)** | `EnsemblCacheScanExec` leaf operator fanning out Storable 1 Mb files and unwrapped BGZF ranges for distributed SQL | ✅ |
| **[variation_build_exec](src/variation_build_exec.rs)** | Single-pass `VepVariationBuildExec` with worker-side `zstd(3)` + `PageIndex` Parquet encoding and coordinator zero-recompression row-group splicing (`append_column`) | ✅ |
| **[codec](src/codec.rs)** | `VepDistributedCodec` (`PhysicalExtensionCodec`) serializing VEPYR leaf plans in a Prost envelope over Arrow Flight | ✅ |

## Documentation

| Document | Contents |
|----------|----------|
| **[Architecture](docs/architecture.md)** | Distributed physical plans, `VepDistributedCodec`, intra-chromosome partitioning, RFC 8878 `.vcf.zst` passthrough, and zero-recompression Parquet splicing |
| **[Cluster Deployment](docs/cluster-deployment.md)** | Multi-node Linux / GCP setup, worker daemon management, CLI flags, and end-to-end SHA-256 parity verification |
| **[Contributing](CONTRIBUTING.md)** | Conventional Commits, formatting, linting, and testing guidelines |

## Features

### Distributed Variant Annotation (`annotate`)

- **Intra-Chromosome Balanced Partitioning**: Splits any indexed VCF — including a single large chromosome like `chr1` or a full human genome `chr1–22` — into byte-balanced 1-based closed genomic intervals using `datafusion-bio-formats`'s `.tbi` estimator and `balance_partitions`
- **No Scatter / Gather Bottleneck**: Eliminates external `bcftools` splitting and merging; workers read only their assigned intervals directly through `annotate_vep()` with `"regions"` row gating
- **~24× Wire Compression**: Workers format VCF body lines and emit independent RFC 8878 `zstd` frames (29.4 GB HG002 genome → 1.20 GiB over Arrow Flight)
- **Zero-Recompression Assembly & Bounded Coordinator Memory**: Coordinator spools frames to disk-backed per-partition files (set `TMPDIR` to disk if `/tmp` is `tmpfs`), verifies chunk sequence order, writes atomically via rename, and concatenates `.vcf.zst` frames or `.vcf.gz` BGZF blocks directly without decompressing or recompressing
- **Bit-Exact Determinism**: Deterministic `partition_idx` ordering produces identical SHA-256 VCF body digests across $M \in \{1, 2, 4\}$ nodes and matches Ensembl VEP 116 bit-for-bit

### Distributed Ensembl Cache Construction (`build-cache`)

- **Context Entities (`transcript`, `exon`, `regulatory`, `motif`, `translation_core`)**: Runs unmodified `build_export_query()` SQL (for `translation_core`, a copy of the single-node translation dedup query, which upstream does not export) over `datafusion-distributed` with multi-stage `NetworkShuffleExec` hash deduplication (`row_number() PARTITION BY chrom, stable_id`, or `transcript_id` for `translation_core`), preserves upstream `ORDER BY` via `DataFrame::select_columns` + `SortPreservingMergeExec`, detects `cache_version` dynamically from raw cache metadata, and writes shards via upstream `ContextParquetShardWriter`
- **`translation_sift`**: Workers encode each translation's SIFT/PolyPhen matrices into position-sliced blobs before the distributed dedup, so only compact rows cross the network; the coordinator merges the `transcript_id`-ordered partitions, which is `key` order, and streams them into the point-lookup shard without a whole-chromosome sort. `--entity translation` builds `translation_core` and `translation_sift`, and prints one JSON report per dataset; without `--overwrite` it resumes, keeping a finished dataset (`"skipped": true` in its report) and building the missing one
- **Cache root files**: Every build writes `reference_policy.json` and `chr_synonyms.txt` as single-node vepyr does, so vepyr accepts a merged or RefSeq cache built here
- **Variation Entity (`variation`)**: Two-stage distributed pipeline over BGZF byte-range partitions of `all_vars.gz` (unwrapping `EnsemblCacheTableProvider`'s local `SortPreservingMergeExec` so all workers scan disjoint BGZF slices):
  - **Stage 1**: Distributed warm-tier frequency discovery (`AF >= 0.01`, ±1 bp radius) with delta+zstd broadcast
  - **Stage 2**: Single-pass worker-side `encode_variation_batch` + `VariationParquetShardWriter` (`zstd(3)`, 4 KiB pages, `ColumnIndex`/`OffsetIndex`) offloaded to blocking threads via `RecordBatchReceiverStreamBuilder`, followed by **zero-recompression Parquet row-group splicing** on the coordinator via `SerializedRowGroupWriter::append_column`
- **Full `PageDir` Compatibility**: Automatically remaps `ColumnIndex` and `OffsetIndex` byte offsets during splicing; preserves logical row content and `(tier, start)` ordering (while exact Parquet byte size varies slightly with $P$ due to row-group boundaries), yielding 100% bit-exact SHA-256 parity with VEP 116 during annotation

## Quick Start

### 1. Build release binaries

```bash
cargo build --release --bins
```

### 2. Start `vepyr_worker` daemons

`vepyr_worker` binds to `127.0.0.1:9001` by default (Arrow Flight gRPC has no built-in TLS/auth). On a private firewalled VPC cluster, pass `--listen 0.0.0.0:9001` (or the private node IP):

```bash
./target/release/vepyr_worker --listen 127.0.0.1:9001
```

### 3. Distributed intra-chromosome annotation

Annotate a single large chromosome (`chr1` split into 8 balanced partitions across 4 nodes):

```bash
./target/release/vepyr_coord annotate \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --vcf /data/input/HG002_normalized.vcf.gz \
  --cache /data/cache_v011_chr1_22 \
  --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
  --out /data/scratch/chr1.vcf.zst \
  --chrom chr1 \
  --partitions 8 \
  --local-workers 1 \
  --partitions-per-task 2 \
  --show-plan
```

Annotate a full human genome (`chr1–22`, 32 balanced partitions, no `bcftools` scatter/gather):

```bash
./target/release/vepyr_coord annotate \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --vcf /data/input/HG002_normalized.vcf.gz \
  --cache /data/cache_v011_chr1_22 \
  --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
  --out /data/scratch/hg002.vcf.zst \
  --partitions 32 \
  --local-workers 1 \
  --partitions-per-task 2
```

Verify canonical VCF body SHA-256 parity:

```bash
zstdcat /data/scratch/hg002.vcf.zst | grep -v '^#' | sha256sum
```

For output that `bcftools` and `tabix` read directly, end `--out` with `.vcf.gz` (or `.vcf.bgz`). Workers then compress their chunks into BGZF blocks (libdeflate level 6, as single-node vepyr writes) and the coordinator concatenates them, so no separate `zstd -dc | bgzip` step is needed. BGZF uses more worker CPU than zstd and sends more bytes over the network; `.vcf.zst` stays the fastest output. Index the result with `tabix -p vcf`.

### 4. Distributed intra-chromosome cache build

Context entity (`transcript` with distributed `NetworkShuffleExec` hash deduplication):

```bash
./target/release/vepyr_coord build-cache \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity transcript \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2 \
  --show-plan
```

Variation entity (BGZF byte-range partitioning + zero-recompression Parquet splicing):

```bash
./target/release/vepyr_coord build-cache \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity variation \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2 \
  --show-plan
```

## Validated Results

All scaling benchmarks were repeated **$n = 5$** times (interleaving $M \in \{1, 2, 4\}$ per repetition; 105 total runs, zero errors) on a 5-node GCP cluster (`master`: `e2-small`, `worker-1..4`: `n2-highmem-2`, 2 vCPU / 16 GiB RAM each, `europe-central2-a`), using HG002 GRCh38 + Ensembl VEP 116 `merged` cache. Raw per-run JSONL records and scripts are archived in [`benchmarks/`](benchmarks/).

| Workload | Rows | $M = 1$ (mean ± SD) | $M = 2$ | $M = 4$ | Speedup ($M = 4$) | Parity |
|----------|-----:|--------------------:|--------:|--------:|------------------:|--------|
| `annotate` full genome (`chr1–22`, 32 parts) | 4,096,123 | 896.9 ± 10.2 s | 491.4 s | **255.5 s** | **3.51×** (87.8% eff.) / **3.67×**\* | 15/15 SHA-256 (`5fee6224…`) |
| `annotate` single chrom (`chr1`, 2/4/8 parts) | 323,430 | 71.3 ± 2.2 s | 40.3 s | **24.7 s** | **2.88×** (72.1% eff.) | 15/15 SHA-256 (`e9703e5e…`) + `--local-workers 2` |
| `build-cache` `transcript chr1` (`NetworkShuffleExec`) | 83,024 | 52.2 ± 0.1 s | 29.6 s | **16.6 s** | **3.14×** (78.5% eff.) | Matches single-node `vepyr 0.11.0` (`96854f86…`, 19.1 MB) |
| `build-cache` `exon chr1` (`NetworkShuffleExec`) | 744,856 | 57.1 ± 0.2 s | 30.3 s | **17.3 s** | **3.30×** (82.5% eff.) | Matches single-node `vepyr 0.11.0` (`8739a1fb…`, exact `7.36 MB`) |
| `build-cache` `regulatory chr1` (`NetworkShuffleExec`) | 35,930 | 6.57 ± 0.04 s | 3.38 s | **1.77 s** | **3.72×** (93.0% eff.) | Matches single-node `vepyr 0.11.0` (`05ebe16d…`, 0.66 MB) |
| `build-cache` `variation chr22` (BGZF + splicing) | 15,148,238 | 87.6 ± 4.0 s | 50.1 s | **29.0 s** | **3.02×** (75.5% eff.) | Matches single-node `vepyr 0.11.0` (`1a7e4932…`) & VEP 116 E2E (`19efe3c7…`) |
| `build-cache` `variation chr1` (BGZF + splicing) | 144,862,602 | 760.2 ± 20.0 s | 475.8 s | **266.6 s** | **2.85×** (71.3% eff.) | Exact rows + `PageDir` (2.50 GB) |

*\*Compared against the single-node native `vepyr 0.11.0` GCP baseline (`938.6 s`, `workers=2` on `n2-highmem-2`, $n = 5$), `vepyr-distributed` at $M = 4$ achieves **3.67×** speedup (91.9% parallel efficiency). Direct single-node `vepyr 0.11.0` content-hash parity checks (`matches_single_node: true` for `transcript`, `exon`, `regulatory` `chr1`, `variation chr22`, and 4-node `annotate chr1 --local-workers 2` SHA-256 `e9703e5e…`) are archived in [`benchmarks/gcp_parity_verification.jsonl`](benchmarks/gcp_parity_verification.jsonl). Re-summarize the 105 $n = 5$ runs anytime with `python3 benchmarks/summarize.py`.*

## Development

### Build

```bash
cargo build --release --bins
```

### Test

```bash
cargo test --all-targets
```

### Format

```bash
cargo fmt --all
```

### Lint

```bash
cargo clippy --all-targets -- -D warnings
```

### Documentation

```bash
cargo doc --no-deps --open
```

## Requirements

- Rust 1.95.0 or later (Edition 2024; required by `datafusion-distributed v5.0.0` `if let` match guards)
- Git (for building upstream crates pinned by git tag)

## Related Projects

- [vepyr](https://github.com/biodatageeks/vepyr) — Rust reimplementation of Ensembl VEP with Python/Polars API
- [datafusion-bio-functions](https://github.com/biodatageeks/datafusion-bio-functions) — DataFusion UDFs and `annotate_vep()` engine
- [datafusion-bio-formats](https://github.com/biodatageeks/datafusion-bio-formats) — DataFusion table providers and partition balancers for bioinformatics formats
- [vepyr-plugins](https://github.com/biodatageeks/vepyr-plugins) — Declarative plugin cache manifests (CADD, SpliceAI, AlphaMissense, ClinVar, dbNSFP)
- [vepyr-diffly](https://github.com/biodatageeks/vepyr-diffly) — Semantic VEP vs VEPYR parity verification and reproducibility suite
- [datafusion-distributed](https://github.com/datafusion-contrib/datafusion-distributed) — Distributed execution layer for Apache DataFusion

## License

Licensed under Apache-2.0. See [LICENSE](LICENSE) for details.

## Contributing

Contributions are welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for commit and PR guidelines.

## Acknowledgments

This project builds upon:
- [Apache DataFusion](https://datafusion.apache.org/) — Extensible query execution engine
- [Apache DataFusion Distributed](https://datafusion-contrib.github.io/datafusion-distributed/) — Arrow Flight distributed physical planner and runtime
- [Apache Arrow / Parquet (arrow-rs)](https://github.com/apache/arrow-rs) — Columnar memory format and low-level `SerializedRowGroupWriter::append_column` splicing
- [BiodataGeeks](https://github.com/biodatageeks) — `vepyr`, `datafusion-bio-formats`, and `datafusion-bio-functions`
