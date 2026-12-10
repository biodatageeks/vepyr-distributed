# Architecture

`vepyr-distributed` extends VEPYR from single-node multi-threaded execution to multi-node cluster execution on top of [Apache DataFusion Distributed](https://datafusion-contrib.github.io/datafusion-distributed/) (`v5.0.0`) over Arrow Flight gRPC.

## Design Goals

1. **Zero forks of upstream crates**: Directly consumes `datafusion-bio-functions` (`v0.27.1`) and `datafusion-bio-formats` (`v1.17.0`), matching `datafusion-distributed v5.0.0`'s exact dependency stack (`datafusion 55.2`, `arrow 59`, `parquet 59`, `tonic 0.14`).
2. **Intra-chromosome horizontal scaling**: Generalizes VEPYR's existing byte-balanced intra-chromosome partitioners across cluster nodes so that even a single large chromosome (`chr1`) scales horizontally across $M$ machines.
3. **Constant coordinator memory ($O(1)$ RAM)**: Streams Arrow Flight frames to disk-backed per-partition spools so a lightweight coordinator node (e.g., 2 GiB RAM) can orchestrate full 30 GB whole-genome VCF outputs and 2.5 GB single-chromosome `variation` Parquet shards.
4. **Bit-exact determinism**: Output VCF lines and built Parquet shards are invariant to worker count $M$ and partition count $P$, preserving 100% SHA-256 parity with Ensembl VEP 116.

---

## Planner Integration & Wire Serialization

Both `vepyr_coord` and `vepyr_worker` register a shared `PhysicalExtensionCodec` (`VepDistributedCodec` in `src/codec.rs`) via `with_distributed_user_codec`:

```text
VepExtensionEnvelope (Prost)
 ├── kind = 1  ──► VepAnnotateExec        (JSON config + per-task BalancedPartitionSpec slices)
 ├── kind = 2  ──► EnsemblCacheScanExec   (JSON EnsemblScanConfig)
 └── kind = 3  ──► VepVariationBuildExec  ([4B meta_len][JSON VariationBuildMeta][delta+zstd warm_starts])
```

On the coordinator (`src/lib.rs`), `SessionStateBuilder` registers:
- `StaticWorkerResolver` (`with_distributed_worker_resolver`)
- `with_distributed_planner()`
- `DesiredTaskCountHandler` and `ScaleUpLeafNodeHandler` for each custom leaf operator so `datafusion-distributed` scales leaf stages to `M` remote worker tasks (`partitions_per_task` local concurrent streams per task).

---

## 1. Distributed Variant Annotation (`VepAnnotateExec`)

```text
┌───── DistributedExec (Coordinator)
│ CoalescePartitionsExec               ──► O(1) RAM per-partition spool + RFC 8878 .vcf.zst concat
│   [Stage 1] => NetworkCoalesceExec   ──► Arrow Flight gRPC (zstd level 1, ~24x wire compression)
└──────────────────────────────────────────────────
  ┌───── Stage 1 ── tasks=M, partitions=M*k (vepyr_worker nodes)
  │ CooperativeExec
  │   VepAnnotateExec(vcf, specs=P, local_workers, partitions_per_task=k)
  │     └── annotate_vep(options_json={"regions": [...]}) + batch_to_vcf_lines + zstd(1)
  └──────────────────────────────────────────────────
```

### Partitioning (`src/partitioner.rs`)
- Calls `datafusion_bio_format_vcf::storage::estimate_sizes_from_tbi` and `datafusion_bio_format_core::partition_balancer::balance_partitions` on the input `.vcf.gz` + `.tbi`.
- Produces $P$ globally ordered `BalancedPartitionSpec` intervals (`partition_idx = 0..P-1`) with balanced compressed BGZF byte estimates.
- `vep_annotate_scale_up_leaf_node_handler` distributes specs across $M$ tasks via LPT on `estimated_bytes`, then re-sorts within each task by `partition_idx` to maximize Parquet cache locality.

### Zero-Recompression RFC 8878 `.vcf.zst` Assembly (`src/annotate_exec.rs`)
- Each worker compresses formatted VCF body chunks into standalone RFC 8878 `zstd` level 1 frames (`~24×` smaller than uncompressed VCF: 29.4 GB → 1.20 GiB for HG002).
- When `--out` ends with `.zst`, the coordinator writes the VCF header as one compressed frame and concatenates per-partition spool files directly via `std::io::copy` — **zero decompression and zero recompression** on the coordinator.
- When `--out` ends with `.vcf`, the coordinator decompresses frames on the fly, writes uncompressed VCF, and reports the canonical uncompressed `body_sha256`.

---

## 2. Distributed Cache Construction (`EnsemblCacheScanExec` & `VepVariationBuildExec`)

### Path A: Context Entities (`transcript`, `exon`, `regulatory`, `motif`, `translation`)
Ensembl stores context entities as 1 Mb Perl Storable region files per chromosome. Transcripts spanning 1 Mb boundaries appear in multiple region files and require deterministic deduplication.

```text
┌───── DistributedExec (Coordinator: transcript_uid + Parquet write)
│ CoalescePartitionsExec
│   [Stage 2] => NetworkCoalesceExec
└──────────────────────────────────────────────────
  ┌───── Stage 2 ── tasks=M, partitions=k (vepyr_worker nodes)
  │ FilterExec (row_number = 1)
  │   BoundedWindowAggExec(PARTITION BY chrom, stable_id ORDER BY ...)
  │     SortExec
  │       [Stage 1] => NetworkShuffleExec
  └──────────────────────────────────────────────────
    ┌───── Stage 1 ── tasks=M, partitions=M*k (vepyr_worker nodes)
    │ RepartitionExec(Hash([chrom, stable_id]))
    │   EnsemblCacheScanExec(entity, chrom, total_partitions=M*k)
    └──────────────────────────────────────────────────
```

`vepyr-distributed` runs the unmodified `build_export_query()` SQL from `datafusion-bio-format-ensembl-cache`, letting `datafusion-distributed` automatically plan the multi-stage `NetworkShuffleExec` hash deduplication across all $M$ workers.

### Path B: Variation Entity (`variation`)
Ensembl VEP 110+ tabix caches store an entire chromosome's variants in a single BGZF-compressed `all_vars.gz` file (e.g., 144.86M rows for `chr1`).

#### Key Design Decisions
1. **Unwrapping `SortPreservingMergeExec`**: When `preserve_sort_order=true`, `EnsemblCacheTableProvider::scan` wraps multi-partition `EnsemblCacheExec` in a 1-partition `SortPreservingMergeExec`. Both `EnsemblCacheScanExec` and `VepVariationBuildExec` explicitly unwrap that local wrapper so each remote worker task executes only its own disjoint BGZF byte-range partitions (`global_part = task_index * partitions_per_task + partition`).
2. **Avoiding `SortPreservingMergeExec` over `NetworkCoalesceExec` Deadlocks**: Pulling partitioned streams through `SortPreservingMergeExec` above multiplexed Arrow Flight streams stalls non-head partitions and triggers HTTP/2 backpressure deadlocks. Instead, `VepVariationBuildExec` streams under `CoalescePartitionsExec -> NetworkCoalesceExec` (concurrent drain of all partitions) and orders row groups deterministically by `(tier, part_idx)` at assembly time.
3. **Eliminating Coordinator Parquet Compression Bottleneck**: Writing `VariationParquetShardWriter` (`zstd(3)`, 4 KiB pages, page-level `ColumnIndex`/`OffsetIndex`) single-threaded on the coordinator creates an Amdahl bottleneck (~80% of runtime). Instead, each worker runs `encode_variation_batch` and `VariationParquetShardWriter` locally across its BGZF slices in a **single pass** (producing separate `tier=0` warm and `tier=1` cold Parquet shards), streams the pre-compressed Parquet bytes in 4 MiB chunks over Arrow Flight, and the coordinator splices all row groups into `<chrom>.parquet` via `parquet::file::writer::SerializedRowGroupWriter::append_column` — **zero decompression, zero recompression, and automatic `ColumnIndex`/`OffsetIndex` offset remapping** for VEPYR's `PageDir`.
