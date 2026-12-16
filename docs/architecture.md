# Architecture

`vepyr-distributed` extends VEPYR from single-node multi-threaded execution to multi-node cluster execution on top of [Apache DataFusion Distributed](https://datafusion-contrib.github.io/datafusion-distributed/) (`v5.0.0`) over Arrow Flight gRPC.

## Design Goals

1. **Zero forks of upstream crates**: Directly consumes `datafusion-bio-functions` (`v0.27.1`) and `datafusion-bio-formats` (`v1.17.0`), matching `datafusion-distributed v5.0.0`'s exact dependency stack (`datafusion 55.2`, `arrow 59`, `parquet 59`, `tonic 0.14`).
2. **Intra-chromosome horizontal scaling**: Generalizes VEPYR's existing byte-balanced intra-chromosome partitioners across cluster nodes so that even a single large chromosome (`chr1`) scales horizontally across $M$ machines.
3. **Bounded coordinator memory**:
   - **Distributed annotation (`annotate`)** and **`variation` Phase 2 splicing** stream Arrow Flight frames directly to per-partition spool files under `std::env::temp_dir()` (set `TMPDIR` to a disk-backed volume if `/tmp` is `tmpfs`), keeping coordinator RAM bounded even for 30 GB whole-genome VCF outputs and 2.5 GB `variation` Parquet shards.
   - **Non-transcript context entities** (`exon`, `regulatory`, `motif`, `translation_core`) stream sorted batches directly into `ContextParquetShardWriter` without buffering the whole chromosome in RAM, and `translation_sift` splices Parquet parts written by the workers.
   - **Exceptions by design**: `variation` Phase 1 collects the deduplicated `warm_starts` position set (`BTreeSet<i64>`) on the coordinator before broadcasting it, and `transcript` buffers sorted single-chromosome batches on the coordinator to assign deterministic `transcript_uid` values across all sorted `stable_id`s.
4. **Deterministic outputs & parity**:
   - **Annotation VCF output** is bit-exact (identical uncompressed VCF body SHA-256) across worker counts $M$ and partition counts $P$, matching single-node VEPYR and Ensembl VEP 116.
   - **Context cache shards** (`transcript`, `exon`, `regulatory`, `motif`, `translation_core`) preserve upstream `build_export_query` sort order (`ORDER BY`) and use upstream `ContextParquetShardWriter` (dictionary-enabled, zstd(3), 50k row groups), matching single-node schema, metadata, row ordering, and content.
   - **`translation_sift` shards** match single-node rows in file order (unique `key`), schema, metadata and the declared `key` sort column.
   - **Cache root files** `reference_policy.json` and `chr_synonyms.txt` are written as the single-node build writes them, so vepyr accepts a merged or RefSeq cache built here.
   - **`variation` cache shards** preserve exact `(tier, start)` ordering, `VariationParquetShardWriter` layout, and logical row content across $M$ and $P$ (while exact Parquet byte size varies slightly with $P$ due to per-partition row-group boundaries), yielding bit-exact SHA-256 VCF output during end-to-end annotation.

---

## Planner Integration & Wire Serialization

Both `vepyr_coord` and `vepyr_worker` register a shared `PhysicalExtensionCodec` (`VepDistributedCodec` in `src/codec.rs`) via `with_distributed_user_codec`:

```text
VepExtensionEnvelope (Prost)
 ├── kind = 1  ──► VepAnnotateExec        (JSON config + per-task BalancedPartitionSpec slices)
 ├── kind = 2  ──► EnsemblCacheScanExec   (JSON EnsemblScanConfig)
 ├── kind = 3  ──► VepVariationBuildExec  ([4B meta_len][JSON VariationBuildMeta][delta+zstd warm_starts])
 ├── kind = 4  ──► SiftPositionScanExec   (JSON EnsemblScanConfig + range labels, zstd transcript ids)
 └── kind = 5  ──► SiftShardExec          (JSON shard schema metadata; one input)
```

On the coordinator (`src/lib.rs`), `SessionStateBuilder` registers:
- `StaticWorkerResolver` (`with_distributed_worker_resolver`)
- `with_distributed_planner()`
- `DesiredTaskCountHandler` and `ScaleUpLeafNodeHandler` for each custom leaf operator so `datafusion-distributed` scales leaf stages to `M` remote worker tasks (`partitions_per_task` local concurrent streams per task).

---

## 1. Distributed Variant Annotation (`VepAnnotateExec`)

```text
┌───── DistributedExec (Coordinator)
│ CoalescePartitionsExec               ──► Disk-backed per-partition spool + RFC 8878 .vcf.zst concat
│   [Stage 1] => NetworkCoalesceExec   ──► Arrow Flight gRPC (zstd level 1, ~24x wire compression)
└──────────────────────────────────────────────────
  ┌───── Stage 1 ── tasks=M, partitions=M*k (vepyr_worker nodes)
  │ CooperativeExec
  │   VepAnnotateExec(vcf, specs=P, local_workers, partitions_per_task=k)
  │     └── annotate_vep(options_json={"regions": [...]}) + batch_to_vcf_lines + zstd(1)
  └──────────────────────────────────────────────────
```

### Partitioning (`src/partitioner.rs`)
- Calls `datafusion_bio_format_vcf::storage::estimate_sizes_from_tbi` and `datafusion_bio_format_core::partition_balancer::balance_partitions` on the input `.vcf.gz` + `.tbi`, preserving tabix index contig order (matching VCF record order and `VcfTableProvider`).
- Produces $P$ globally ordered `BalancedPartitionSpec` intervals (`partition_idx = 0..P-1`) with balanced compressed BGZF byte estimates.
- `vep_annotate_scale_up_leaf_node_handler` distributes specs across $M$ tasks via LPT on `estimated_bytes`, then re-sorts within each task by `partition_idx` to maximize Parquet cache locality.

### Zero-Recompression RFC 8878 `.vcf.zst` Assembly (`src/annotate_exec.rs`)
- Each worker streams formatted VCF body chunks via `RecordBatchReceiverStreamBuilder` as each partition completes, compressed into standalone RFC 8878 `zstd` level 1 frames (`~24×` smaller than uncompressed VCF: 29.4 GB → 1.20 GiB for HG002).
- The coordinator validates strictly monotonic `chunk_seq` per `partition_idx`, writes output to an atomic sibling temporary file, and persists via `rename` on completion (refusing to clobber existing outputs unless `--overwrite` is passed).
- When `--out` ends with `.zst`, the coordinator writes the VCF header as one compressed frame and concatenates per-partition spool files directly via `std::io::copy` — **zero decompression and zero recompression** on the coordinator.
- When `--out` ends with `.vcf`, the coordinator decompresses frames on the fly, writes uncompressed VCF, and reports the canonical uncompressed `body_sha256`.
- When `--out` ends with `.gz` or `.bgz`, the plan carries `body_codec = "bgzf"` and each worker compresses its chunks into complete BGZF blocks instead of zstd frames (`src/bgzf.rs`: 65,280 uncompressed bytes per block, libdeflate level 6, as single-node vepyr writes). The coordinator writes the header as BGZF blocks, concatenates the per-partition spool files unchanged, and ends the file with the 28-byte BGZF EOF block. The result is a valid BGZF file that `bcftools` reads and `tabix -p vcf` indexes, again with no decompression or recompression on the coordinator. `body_sha256` is not reported for compressed output; check it with `bgzip -dc | grep -v '^#' | sha256sum`. With `--overwrite`, an existing `.tbi`/`.csi`/`.gzi` of the BGZF output is removed once the new file is complete, just before it replaces the old one; a run that fails earlier leaves the old file and its index untouched. Workers from before this change reject BGZF plans (unknown `body_codec`), so upgrade every worker before writing `.gz`/`.bgz`; `.vcf` and `.vcf.zst` plans are unchanged.

---

## 2. Distributed Cache Construction (`EnsemblCacheScanExec` & `VepVariationBuildExec`)

### Path A: Context Entities (`transcript`, `exon`, `regulatory`, `motif`, `translation_core`)
Ensembl stores context entities as 1 Mb Perl Storable region files per chromosome. Transcripts and exons spanning 1 Mb boundaries appear in multiple region files and require deterministic deduplication and upstream sort ordering.

```text
┌───── DistributedExec (Coordinator: ContextParquetShardWriter + atomic rename)
│ SortPreservingMergeExec              ──► Preserves upstream build_export_query ORDER BY
│   [Stage 2] => NetworkCoalesceExec
└──────────────────────────────────────────────────
  ┌───── Stage 2 ── tasks=M, partitions=k (vepyr_worker nodes)
  │ SortExec (chrom, start  OR  transcript_id, start)
  │   FilterExec (row_number = 1)
  │     BoundedWindowAggExec(PARTITION BY chrom, stable_id ORDER BY ...)
  │       SortExec
  │         [Stage 1] => NetworkShuffleExec
  └──────────────────────────────────────────────────
    ┌───── Stage 1 ── tasks=M, partitions=M*k (vepyr_worker nodes)
    │ RepartitionExec(Hash([chrom, stable_id]))
    │   EnsemblCacheScanExec(entity, chrom, total_partitions=M*k)
    └──────────────────────────────────────────────────
```

`vepyr-distributed` runs the unmodified `build_export_query()` SQL from `datafusion-bio-format-ensembl-cache` and drops build-only columns via `DataFrame::select_columns` (mirroring upstream `plan_export_query`), preserving the query's `ORDER BY` through `SortPreservingMergeExec` while `datafusion-distributed` plans multi-stage `NetworkShuffleExec` hash deduplication across all $M$ workers. Output shards are written using upstream `ContextParquetShardWriter` with dynamically detected `bio.vep.cache_version` metadata.

`translation_core` uses the same plan with the single-node translation dedup query (one row per `(chrom, transcript_id)`, lowest source region first, `ORDER BY chrom, transcript_id`), projected to `translation_core_schema` above the `ORDER BY`, so the SIFT/PolyPhen matrices are pruned at the worker scan. `--entity translation` builds `translation_core` and then `translation_sift`, as `vepyr.build_cache(entity="translation")` does. Without `--overwrite` it keeps a dataset whose shard already exists and builds the missing one, so an interrupted run can be repeated; the run is refused when both exist.

### Path A': `translation_sift`
Single-node vepyr explodes each translation's SIFT/PolyPhen matrices into one row per protein position, keyed by `key = (transcript_uid << 32) | position`, and sorts the whole chromosome by `key` in memory before writing a point-lookup shard. Here the workers do all of that for one contiguous key range per partition, and the coordinator only splices their Parquet parts:

```text
┌───── DistributedExec (Coordinator: spool + splice parts in range order, key order check)
│ CoalescePartitionsExec
│   [Stage 2] => NetworkCoalesceExec
└──────────────────────────────────────────────────
  ┌───── Stage 2 ── tasks=M, partitions=k (vepyr_worker nodes)
  │ SiftShardExec ── keep one copy per transcript, sort the range, write Parquet (zstd, page index)
  │   [Stage 1] => NetworkShuffleExec
  └──────────────────────────────────────────────────
    ┌───── Stage 1 ── tasks=M, partitions=M*k (vepyr_worker nodes)
    │ RepartitionExec(Hash([range_label]))
    │   SiftPositionScanExec ── EnsemblCacheScanExec(translation, chrom)
    │     prediction matrices → sift_positions: List<(position, v2 sift blob, v2 poly blob)>
    └──────────────────────────────────────────────────
```

1. `transcript_uid` is the rank of the chromosome's sorted unique transcript `stable_id`s, from a distributed `SELECT DISTINCT stable_id` over the transcript entity (as the transcript shard assigns it). The coordinator broadcasts the sorted ids, zstd-compressed, in the plan.
2. The ids are cut into `M*k` contiguous ranges of equal transcript counts. `datafusion-distributed` shuffles by hash only, so each range gets a label chosen to hash to its own partition. The labels affect only the balance, never the result.
3. `SiftPositionScanExec` wraps the translation scan. It replaces `sift_predictions` + `polyphen_predictions` with `sift_positions`, one entry per protein position in the single-node v2 blob layout, which is about a tenth of the raw lists. It scans 256 rows per batch: with DataFusion's 8192 the scan builds multi-GB prediction lists and spends a third of its CPU copying them as they grow.
4. `SiftShardExec` picks the same copy of a duplicated transcript as the single-node dedup SQL, and writes each range as a Parquet part with the single-node writer properties (`point_lookup_writer_properties`, `key` as the sort column). `ParquetChunkSink` sends the part while it is being written.
5. The coordinator splices the parts in range order without decompressing them. Keys must strictly increase within a part and across row groups; anything else is an error, never an unsorted shard.

The rows equal the single-node shard in file order. Row group boundaries differ, as each range starts a new row group.

### Cache Root Files
Before writing any shard, every build refreshes `reference_policy.json` (`schema_version`, `cache_source_type`, `cache_version`, `bam_edited` from the raw cache's `info.txt`) and copies `chr_synonyms.txt` into the output root, mirroring the single-node `CacheReferencePolicy::preserve` and `preserve_chromosome_synonyms`: an existing policy from a different native cache, or an existing shard whose metadata contradicts it, stops the build; a raw cache without `chr_synonyms.txt` removes a stale copy.

### Path B: Variation Entity (`variation`)
Ensembl VEP 110+ tabix caches store an entire chromosome's variants in a single BGZF-compressed `all_vars.gz` file (e.g., 144.86M rows for `chr1`).

#### Key Design Decisions
1. **Unwrapping `SortPreservingMergeExec`**: When `preserve_sort_order=true`, `EnsemblCacheTableProvider::scan` wraps multi-partition `EnsemblCacheExec` in a 1-partition `SortPreservingMergeExec`. Both `EnsemblCacheScanExec` and `VepVariationBuildExec` explicitly unwrap that local wrapper so each remote worker task executes only its own disjoint BGZF byte-range partitions (`global_part = task_index * partitions_per_task + partition`), failing explicitly if `actual_parts > total_partitions`.
2. **Avoiding `SortPreservingMergeExec` over `NetworkCoalesceExec` on Multi-GB Streams**: Streaming 145M variation rows through `SortPreservingMergeExec` above multiplexed Arrow Flight streams stalls non-head partitions and adds coordinator compression overhead. Instead, `VepVariationBuildExec` streams pre-compressed Parquet shards under `CoalescePartitionsExec -> NetworkCoalesceExec` (concurrent drain of all partitions) and orders row groups deterministically by `(tier, part_idx)` at assembly time.
3. **Eliminating Coordinator Parquet Compression Bottleneck**: Writing `VariationParquetShardWriter` (`zstd(3)`, 4 KiB pages, page-level `ColumnIndex`/`OffsetIndex`) single-threaded on the coordinator creates an Amdahl bottleneck (~80% of runtime). Instead, each worker runs BGZF scanning asynchronously while offloading `encode_variation_batch` + `VariationParquetShardWriter` to Tokio's blocking thread pool via `RecordBatchReceiverStreamBuilder::spawn_blocking` (propagating panics and aborting cleanly on cancellation), streams the pre-compressed Parquet bytes in 4 MiB chunks over Arrow Flight, and the coordinator validates monotonic `seq` + row counts and splices all row groups into `<chrom>.parquet` via `parquet::file::writer::SerializedRowGroupWriter::append_column` — **zero decompression, zero recompression, and automatic `ColumnIndex`/`OffsetIndex` offset remapping** for VEPYR's `PageDir`.

---

## Security Model

`vepyr_worker` executes Arrow Flight gRPC plans without built-in TLS or authentication. Any client able to reach the worker port can submit arbitrary DataFusion plans and read files accessible to the worker process (e.g., `vcf_path`, `cache_dir`, `raw_cache_root`, or standard DataFusion file scans). Accordingly, `vepyr_worker` binds to **`127.0.0.1:9001` by default**. Multi-node deployments passing `--listen 0.0.0.0:9001` (or a private interface IP) **must** run inside an isolated private VPC protected by host/network firewall rules restricting port `9001` strictly to the coordinator, preferably as an unprivileged user with read-only data mounts.

Wire compatibility between coordinator and workers is guarded by `protocol_version` in `VepExtensionEnvelope` and `#[serde(deny_unknown_fields)]` on serialized operator configs.
