# vepyr-distributed

Distributed variant annotation and Ensembl Parquet cache construction for **VEPYR**, built on top of **[Apache DataFusion Distributed](https://datafusion-contrib.github.io/datafusion-distributed/)** (`v5.0.0`, Arrow Flight gRPC).

Instead of splitting whole chromosomes via external scripts (`bcftools` scatter/gather) or building a custom task queue from scratch, `vepyr-distributed` generalizes VEPYR's existing **intra-chromosome balanced partitioning** across physically separate cluster nodes using DataFusion's distributed physical planner, custom `ExecutionPlan` extensions, and Arrow Flight transport — reusing upstream `datafusion-bio-functions` (`v0.27.1`) and `datafusion-bio-formats` (`v1.17.0`) directly with zero forks.

## Architecture

`vepyr-distributed` compiles to two native Rust binaries:
- `vepyr_worker`: Stateless Arrow Flight gRPC worker daemon executing remote DataFusion stage plans decoded via `VepDistributedCodec`.
- `vepyr_coord`: Coordinator CLI (`annotate` and `build-cache`) wiring `datafusion-distributed` (`with_distributed_planner()`, `with_distributed_user_codec(VepDistributedCodec)`, and custom `DesiredTaskCountHandler` / `ScaleUpLeafNodeHandler` hooks).

### 1. Distributed Intra-Chromosome Variant Annotation (`annotate`)
- **Partitioning (`src/partitioner.rs`)**: Reuses `datafusion_bio_format_vcf::storage::estimate_sizes_from_tbi` and `datafusion_bio_format_core::partition_balancer::balance_partitions` to divide any indexed VCF (either a single chromosome such as `chr1` or a full genome `chr1–22`) into byte-balanced 1-based closed genomic intervals.
- **Distributed execution (`src/annotate_exec.rs`)**: `VepAnnotateExec` distributes balanced partition specs across remote `vepyr_worker` nodes via `DistributedExec -> CoalescePartitionsExec -> NetworkCoalesceExec -> VepAnnotateExec`. Each worker invokes `datafusion-bio-function-vep`'s native `annotate_vep()` UDTF with exact `"regions"` predicates, formats VCF body lines via `batch_to_vcf_lines_for_file_format`, and compresses chunks with `zstd` level 1 (~24× wire reduction) before streaming over Arrow Flight gRPC.
- **O(1) RAM deterministic assembly**: The coordinator spools incoming frames into per-partition temporary files and reassembles them in exact canonical genomic order. When writing `.vcf.zst`, already-valid RFC 8878 zstd frames are concatenated directly with **zero decompression and zero recompression** on the coordinator.

### 2. Distributed Intra-Chromosome Cache Construction (`build-cache`)
- **Context entities (`transcript`, `exon`, `regulatory`, `motif`, `translation`)** (`src/cache_scan_exec.rs`, `src/cache_build.rs`): `EnsemblCacheScanExec` fans out 1 Mb Ensembl Storable region files across workers. Standard DataFusion Distributed SQL (`build_export_query`) executes end-to-end across the cluster, including multi-stage `NetworkShuffleExec` hash partitioning by `(chrom, stable_id)` and distributed `BoundedWindowAggExec(row_number())` deduplication, attaching deterministic `transcript_uid` and VEP cache identity metadata.
- **Variation entity (`variation`)** (`src/variation_build_exec.rs`): Two-stage distributed pipeline over BGZF byte-range partitions of `all_vars.gz` (unwrapping `EnsemblCacheTableProvider`'s local `SortPreservingMergeExec` so every worker scans its own disjoint BGZF range):
  1. **Stage 1 (Warm-tier discovery)**: Distributed SQL over `EnsemblCacheScanExec` pushes allele-frequency filters to workers and collects `warm_starts` (`AF >= 0.01`, ±1 bp radius).
  2. **Stage 2 (Single-pass parallel Parquet build + zero-recompression splicing)**: `VepVariationBuildExec` scans each BGZF slice once, splits rows into `tier = 0` (warm) and `tier = 1` (cold), runs `encode_variation_batch` and `VariationParquetShardWriter` (`zstd(3)`, 4 KiB pages, `ColumnIndex`/`OffsetIndex`) **in parallel on the workers**, and streams finished Parquet bytes over Arrow Flight. The coordinator splices all row groups in `(tier, part_idx)` order via `parquet::file::writer::SerializedRowGroupWriter::append_column` — **zero decompression and zero recompression**, preserving `ColumnIndex` and `OffsetIndex` byte offsets for VEPYR's `PageDir`.

## Building

Requires Rust stable `>= 1.94` (tested with `rustc 1.100.1`, edition 2024):

```bash
cargo build --release --bins
cargo test
```

## Usage

### Start workers (on each worker node)

```bash
./target/release/vepyr_worker --listen 0.0.0.0:9001
```

### Run distributed intra-chromosome annotation

```bash
# Single chromosome (e.g. chr1 split into 8 balanced intra-chromosome partitions across 4 nodes)
./target/release/vepyr_coord annotate \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --vcf /data/input/HG002_normalized.vcf.gz \
  --cache /data/cache_v011_chr1_22 \
  --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
  --out /data/scratch/chr1.vcf.zst \
  --chrom chr1 \
  --partitions 8 \
  --local-workers 1 \
  --partitions-per-task 2

# Full genome chr1-22 (32 balanced intra-chromosome partitions, no scatter/gather)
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

### Run distributed intra-chromosome cache build

```bash
# Context entity (e.g. transcript chr1 with distributed NetworkShuffleExec deduplication)
./target/release/vepyr_coord build-cache \
  --workers http://worker-1:9001,http://worker-2:9001,http://worker-3:9001,http://worker-4:9001 \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity transcript \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2 \
  --show-plan

# Variation entity (BGZF byte-range partitioning + zero-recompression Parquet splicing)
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

## License

Apache-2.0. See [LICENSE](LICENSE).
