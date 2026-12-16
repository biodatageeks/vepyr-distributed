//! Distributed single-pass variation cache build operator (`VepVariationBuildExec`)
//! on top of `datafusion-distributed` with **zero-recompression Parquet row-group
//! splicing** (`SerializedRowGroupWriter::append_column`).
//!
//! Splits a chromosome's `all_vars.gz` via `EnsemblCacheTableProvider`'s BGZF
//! byte-range partitioner across remote Arrow Flight workers. Each worker:
//! 1. Scans its contiguous BGZF partitions in a **single pass** (not two passes).
//! 2. Splits each batch into `tier = 0` (warm) and `tier = 1` (cold) using the
//!    compressed `warm_starts` set broadcast in the plan payload.
//! 3. Runs `encode_variation_batch` AND full `VariationParquetShardWriter`
//!    (`zstd(3)` compression, 4 KiB page splitting, `ColumnIndex`/`OffsetIndex`
//!    statistics) **locally in parallel across all worker vCPUs**.
//! 4. Streams the pre-compressed Parquet shard bytes in 4 MiB frames
//!    `(part_idx, tier, seq, rows, pq_chunk)` over Arrow Flight gRPC.
//!
//! The coordinator drains all worker streams concurrently via
//! `CoalescePartitionsExec -> NetworkCoalesceExec` (zero head-of-line deadlock,
//! O(1) RAM) and then splices `(tier=0, part 0..P-1)` followed by
//! `(tier=1, part 0..P-1)` into a single valid `<chrom>.parquet` file using
//! `parquet::file::writer::SerializedRowGroupWriter::append_column` — **zero
//! decompression and zero recompression**, automatically remapping all
//! `ColumnIndex` / `OffsetIndex` byte offsets so VEPYR's `PageDir` works with
//! 100% bit-exact parity.

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Int8Array, Int64Array, RecordBatch, UInt32Array,
};
use arrow::compute::{cast, filter_record_batch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_bio_format_ensembl_cache::{
    EnsemblCacheOptions, EnsemblCacheTableProvider, EnsemblEntityKind,
};
use datafusion_bio_function_vep::cache::schema::{
    VARIATION_FORBIDDEN_COLUMNS, VARIATION_OPTIONAL_COLUMNS, VARIATION_REQUIRED_COLUMNS,
    validate_variation_schema, with_cache_identity_metadata, with_cache_source_metadata,
};
use datafusion_bio_function_vep::parquet_cache::write::{
    VariationParquetShardWriter, encode_variation_batch, variation_output_schema,
    variation_writer_properties,
};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedTaskContext,
    ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::{self, Formatter};
use std::fs::File;
use std::io::{BufWriter, Cursor, Read, Write};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::cache_scan_exec::parse_cache_source_type;
use crate::{TempDirGuard, TempFileGuard, unique_temp_suffix};

const STREAM_CHUNK_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VariationBuildMeta {
    pub raw_cache_root: String,
    pub cache_source_type: String,
    pub cache_version: String,
    pub chrom: String,
    pub desired_tasks: usize,
    pub partitions_per_task: usize,
    pub total_partitions: usize,
}

#[derive(Debug, Clone)]
pub struct VariationBuildConfig {
    pub meta: VariationBuildMeta,
    /// zstd-compressed little-endian delta-encoded sorted `i64` warm positions.
    pub warm_starts_zstd: Vec<u8>,
}

pub fn variation_chunk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part_idx", DataType::UInt32, false),
        Field::new("tier", DataType::Int8, false),
        Field::new("seq", DataType::UInt32, false),
        Field::new("rows", DataType::UInt32, false),
        Field::new("pq_chunk", DataType::Binary, false),
    ]))
}

pub fn compress_warm_starts(warm: &BTreeSet<i64>) -> Result<Vec<u8>> {
    let mut raw = Vec::with_capacity(warm.len() * 8);
    let mut prev: i64 = 0;
    for &pos in warm {
        let delta = pos.wrapping_sub(prev);
        prev = pos;
        raw.extend_from_slice(&delta.to_le_bytes());
    }
    zstd::bulk::compress(&raw, 1)
        .map_err(|e| DataFusionError::Execution(format!("zstd compress warm_starts failed: {e}")))
}

/// Decode delta+zstd warm positions into a compact strictly-increasing `Vec<i64>`
/// (8 B/entry instead of ~24 B/entry for a `HashSet`).
pub fn decompress_warm_starts(zstd_bytes: &[u8]) -> Result<Vec<i64>> {
    if zstd_bytes.is_empty() {
        return Ok(Vec::new());
    }
    let raw = zstd::stream::decode_all(Cursor::new(zstd_bytes))
        .map_err(|e| DataFusionError::Execution(format!("zstd decode warm_starts failed: {e}")))?;
    if raw.len() % 8 != 0 {
        return Err(DataFusionError::Execution(
            "Corrupt warm_starts payload length".into(),
        ));
    }
    let count = raw.len() / 8;
    let mut vec = Vec::with_capacity(count);
    let mut cur: i64 = 0;
    for (idx, chunk) in raw.as_chunks::<8>().0.iter().enumerate() {
        let delta = i64::from_le_bytes(*chunk);
        let next = cur.wrapping_add(delta);
        if idx > 0 && next <= cur {
            return Err(DataFusionError::Execution(
                "Corrupt warm_starts payload: positions are not strictly increasing".into(),
            ));
        }
        cur = next;
        vec.push(cur);
    }
    Ok(vec)
}

#[derive(Debug, Clone)]
pub struct VepVariationBuildExec {
    pub config: VariationBuildConfig,
    schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
    /// Shared decompressed warm-start array reused across all local partitions on this worker.
    warm_starts_cache: Arc<std::sync::Mutex<Option<Arc<Vec<i64>>>>>,
}

impl VepVariationBuildExec {
    pub fn new(config: VariationBuildConfig) -> Self {
        let schema = variation_chunk_schema();
        let local_parts = config.meta.partitions_per_task.max(1);
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(local_parts),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            config,
            schema,
            plan_properties,
            warm_starts_cache: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    fn get_or_decompress_warm_starts(
        cache: &std::sync::Mutex<Option<Arc<Vec<i64>>>>,
        zstd_bytes: &[u8],
    ) -> Result<Arc<Vec<i64>>> {
        let mut guard = cache
            .lock()
            .map_err(|_| DataFusionError::Execution("warm_starts cache mutex poisoned".into()))?;
        if let Some(existing) = guard.as_ref() {
            return Ok(Arc::clone(existing));
        }
        let decoded = Arc::new(decompress_warm_starts(zstd_bytes)?);
        *guard = Some(Arc::clone(&decoded));
        Ok(decoded)
    }

    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        let meta_json = serde_json::to_vec(&self.config.meta)
            .map_err(|e| proto_error(format!("Serialize VariationBuildMeta failed: {e}")))?;
        let mut out = Vec::with_capacity(4 + meta_json.len() + self.config.warm_starts_zstd.len());
        out.extend_from_slice(&(meta_json.len() as u32).to_le_bytes());
        out.extend_from_slice(&meta_json);
        out.extend_from_slice(&self.config.warm_starts_zstd);
        Ok(out)
    }

    pub fn decode_payload(buf: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
        if buf.len() < 4 {
            return Err(proto_error("Truncated VepVariationBuildExec payload"));
        }
        let meta_len = u32::from_le_bytes(buf[..4].try_into().unwrap()) as usize;
        if buf.len() < 4 + meta_len {
            return Err(proto_error("Truncated VariationBuildMeta payload"));
        }
        let meta: VariationBuildMeta = serde_json::from_slice(&buf[4..4 + meta_len])
            .map_err(|e| proto_error(format!("Deserialize VariationBuildMeta failed: {e}")))?;
        let warm_starts_zstd = buf[4 + meta_len..].to_vec();
        Ok(Arc::new(Self::new(VariationBuildConfig {
            meta,
            warm_starts_zstd,
        })))
    }
}

impl DisplayAs for VepVariationBuildExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "VepVariationBuildExec(chrom={}, total_partitions={}, tasks={}, partitions_per_task={})",
            self.config.meta.chrom,
            self.config.meta.total_partitions,
            self.config.meta.desired_tasks,
            self.config.meta.partitions_per_task
        )
    }
}

impl ExecutionPlan for VepVariationBuildExec {
    fn name(&self) -> &str {
        "VepVariationBuildExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let dist_ctx = DistributedTaskContext::from_ctx(&context);
        crate::cache_scan_exec::check_task_layout(
            "VepVariationBuildExec",
            dist_ctx.task_count,
            self.config.meta.desired_tasks,
        )?;
        let global_part =
            dist_ctx.task_index * self.config.meta.partitions_per_task.max(1) + partition;
        let cfg = self.config.clone();
        let out_schema = Arc::clone(&self.schema);

        let mut builder = RecordBatchReceiverStreamBuilder::new(out_schema, 4);
        let out_tx = builder.tx();
        let (batch_tx, mut batch_rx) = mpsc::channel::<Result<RecordBatch>>(4);
        let (schema_tx, schema_rx) =
            tokio::sync::oneshot::channel::<Option<(SchemaRef, SchemaRef)>>();

        // Async stage: discover and scan only this worker's disjoint BGZF slice.
        // Spawned via RecordBatchReceiverStreamBuilder so panics propagate as
        // DataFusionError and stream cancellation aborts the task cleanly.
        let scan_cfg = cfg.clone();
        let scan_err_tx = out_tx.clone();
        builder.spawn(async move {
            if let Err(e) =
                scan_variation_worker_partition(scan_cfg, global_part, schema_tx, batch_tx).await
            {
                let _ = scan_err_tx.send(Err(e)).await;
            }
            Ok(())
        });

        // Blocking stage: CPU-heavy tier splitting, AF encoding, zstd(3) Parquet
        // compression, and disk I/O run on Tokio's blocking thread pool rather
        // than starving async worker threads.
        let write_cfg = cfg;
        let warm_cache = Arc::clone(&self.warm_starts_cache);
        builder.spawn_blocking(move || {
            let Some((out_schema, target_proj_schema)) = schema_rx.blocking_recv().ok().flatten()
            else {
                return Ok(());
            };
            let warm_starts =
                Self::get_or_decompress_warm_starts(&warm_cache, &write_cfg.warm_starts_zstd)?;
            let tmp_base = std::env::temp_dir().join(format!(
                "vepyr_wvar_{}_p{:04}",
                unique_temp_suffix(),
                global_part
            ));
            let warm_guard = TempFileGuard::new(tmp_base.with_extension("t0.parquet"));
            let cold_guard = TempFileGuard::new(tmp_base.with_extension("t1.parquet"));

            let mut warm_writer: Option<VariationParquetShardWriter> = None;
            let mut cold_writer: Option<VariationParquetShardWriter> = None;
            let mut warm_cursor = 0usize;
            let mut last_pos: Option<i64> = None;

            while let Some(batch_res) = batch_rx.blocking_recv() {
                let batch = batch_res?;
                if batch.num_rows() == 0 {
                    continue;
                }
                let (warm_opt, cold_opt) = split_variation_tiers_single_pass(
                    &batch,
                    &target_proj_schema,
                    &warm_starts,
                    &mut warm_cursor,
                    &mut last_pos,
                )?;

                if let Some(sub) = warm_opt
                    && sub.num_rows() > 0
                {
                    let encoded = encode_variation_batch(&sub, &out_schema)?;
                    let w = match warm_writer.as_mut() {
                        Some(w) => w,
                        None => {
                            warm_writer = Some(VariationParquetShardWriter::create(
                                warm_guard.path(),
                                Arc::clone(&out_schema),
                            )?);
                            warm_writer.as_mut().unwrap()
                        }
                    };
                    w.write(&encoded)?;
                }
                if let Some(sub) = cold_opt
                    && sub.num_rows() > 0
                {
                    let encoded = encode_variation_batch(&sub, &out_schema)?;
                    let w = match cold_writer.as_mut() {
                        Some(w) => w,
                        None => {
                            cold_writer = Some(VariationParquetShardWriter::create(
                                cold_guard.path(),
                                Arc::clone(&out_schema),
                            )?);
                            cold_writer.as_mut().unwrap()
                        }
                    };
                    w.write(&encoded)?;
                }
            }

            let chunk_schema = variation_chunk_schema();
            for (tier_idx, writer_opt, guard) in [
                (0i8, warm_writer, warm_guard),
                (1i8, cold_writer, cold_guard),
            ] {
                let Some(w) = writer_opt else {
                    continue;
                };
                let rows_written = w.finish()?;
                if rows_written == 0 {
                    continue;
                }
                let mut f = File::open(guard.path()).map_err(|e| {
                    DataFusionError::Execution(format!("Open worker Parquet shard failed: {e}"))
                })?;
                let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
                let mut seq = 0u32;
                loop {
                    let n = f.read(&mut buf).map_err(|e| {
                        DataFusionError::Execution(format!("Read worker Parquet shard failed: {e}"))
                    })?;
                    if n == 0 {
                        break;
                    }
                    let out_batch = RecordBatch::try_new(
                        Arc::clone(&chunk_schema),
                        vec![
                            Arc::new(UInt32Array::from(vec![global_part as u32])),
                            Arc::new(Int8Array::from(vec![tier_idx])),
                            Arc::new(UInt32Array::from(vec![seq])),
                            Arc::new(UInt32Array::from(vec![if seq == 0 {
                                rows_written as u32
                            } else {
                                0u32
                            }])),
                            Arc::new(BinaryArray::from(vec![&buf[..n]])),
                        ],
                    )?;
                    seq += 1;
                    if out_tx.blocking_send(Ok(out_batch)).is_err() {
                        return Ok(());
                    }
                }
            }

            Ok(())
        });

        Ok(builder.build())
    }
}

async fn scan_variation_worker_partition(
    cfg: VariationBuildConfig,
    global_part: usize,
    schema_tx: tokio::sync::oneshot::Sender<Option<(SchemaRef, SchemaRef)>>,
    batch_tx: mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    if cfg.meta.cache_version.is_empty() || cfg.meta.cache_version == "unknown" {
        return Err(DataFusionError::Execution(
            "VepVariationBuildExec requires a valid non-empty cache_version".into(),
        ));
    }
    let source_type = parse_cache_source_type(&cfg.meta.cache_source_type)?;
    let mut opts = EnsemblCacheOptions::new(&cfg.meta.raw_cache_root)
        .with_cache_source_type(source_type)
        .with_expected_cache_version(&cfg.meta.cache_version);
    opts.target_partitions = Some(cfg.meta.total_partitions.max(1));
    opts.preserve_sort_order = Some(true);
    let provider = EnsemblCacheTableProvider::for_entity(EnsemblEntityKind::Variation, opts)
        .map_err(|e| {
            DataFusionError::Execution(format!("EnsemblCacheTableProvider failed: {e}"))
        })?;

    let full_schema = provider.schema();
    let forbidden: HashSet<&str> = VARIATION_FORBIDDEN_COLUMNS.iter().copied().collect();
    let mut proj_indices: Vec<usize> = Vec::new();
    for &name in VARIATION_REQUIRED_COLUMNS {
        if forbidden.contains(name) {
            continue;
        }
        if let Ok(idx) = full_schema.index_of(name) {
            proj_indices.push(idx);
        }
        if name == "clin_sig_allele" {
            for &opt in VARIATION_OPTIONAL_COLUMNS {
                if let Ok(idx) = full_schema.index_of(opt) {
                    proj_indices.push(idx);
                }
            }
        }
    }

    let local_cfg = SessionConfig::new().with_target_partitions(cfg.meta.total_partitions.max(1));
    let local_ctx = SessionContext::new_with_config(local_cfg);
    let state = local_ctx.state();
    let source_chrom = cfg
        .meta
        .chrom
        .strip_prefix("chr")
        .unwrap_or(&cfg.meta.chrom)
        .to_string();
    let filters = vec![col("chrom").eq(lit(source_chrom))];
    let scanned_plan = provider
        .scan(&state, Some(&proj_indices), &filters, None)
        .await?;
    // `EnsemblCacheTableProvider::scan` wraps multi-partition `EnsemblCacheExec`
    // in a local `SortPreservingMergeExec` (1 output partition) when
    // `preserve_sort_order=true`. Unwrap it so each remote worker executes only
    // its own disjoint BGZF byte-range partition `global_part`!
    let inner_plan: Arc<dyn ExecutionPlan> = if scanned_plan
        .downcast_ref::<SortPreservingMergeExec>()
        .is_some()
        && scanned_plan.children().len() == 1
    {
        Arc::clone(scanned_plan.children()[0])
    } else {
        scanned_plan
    };
    let actual_parts = inner_plan.properties().partitioning.partition_count();
    if actual_parts == 1 && cfg.meta.total_partitions > 1 && global_part == 0 {
        log::warn!(
            "VepVariationBuildExec({}): provider exposed only 1 partition (requested {}); execution will not scale across tasks",
            cfg.meta.chrom,
            cfg.meta.total_partitions
        );
    }
    log::info!(
        "VepVariationBuildExec: chrom={} global_part={} actual_parts={} requested={}",
        cfg.meta.chrom,
        global_part,
        actual_parts,
        cfg.meta.total_partitions
    );
    if actual_parts > cfg.meta.total_partitions.max(1) {
        let _ = schema_tx.send(None);
        return Err(DataFusionError::Execution(format!(
            "VepVariationBuildExec partition count mismatch: provider created {actual_parts} partitions, exceeding total_partitions={}",
            cfg.meta.total_partitions
        )));
    }
    if global_part >= actual_parts {
        let _ = schema_tx.send(None);
        return Ok(());
    }

    let projected =
        variation_output_schema(inner_plan.schema().as_ref(), &cfg.meta.cache_source_type)?;
    let out_schema = Arc::new(with_cache_identity_metadata(
        projected.as_ref(),
        &cfg.meta.cache_source_type,
        &cfg.meta.cache_version,
    ));
    let target_proj_schema = Arc::new(variation_projected_schema(
        inner_plan.schema().as_ref(),
        &cfg.meta.cache_source_type,
    )?);

    if schema_tx
        .send(Some((out_schema, target_proj_schema)))
        .is_err()
    {
        return Ok(());
    }

    let mut inner_stream = inner_plan.execute(global_part, local_ctx.task_ctx())?;
    while let Some(batch_res) = inner_stream.next().await {
        if batch_tx.send(batch_res).await.is_err() {
            return Ok(());
        }
    }

    Ok(())
}

pub fn variation_projected_schema(source_schema: &Schema, source_type: &str) -> Result<Schema> {
    let mut fields = Vec::new();
    let forbidden: HashSet<&str> = VARIATION_FORBIDDEN_COLUMNS.iter().copied().collect();
    for &name in VARIATION_REQUIRED_COLUMNS {
        if forbidden.contains(name) {
            continue;
        }
        let (_, field) = source_schema.column_with_name(name).ok_or_else(|| {
            DataFusionError::Execution(format!("variation source batch missing column {name}"))
        })?;
        if name == "start" || name == "end" {
            fields.push(Field::new(name, DataType::UInt32, field.is_nullable()));
        } else {
            fields.push(field.as_ref().clone());
        }
        if name == "clin_sig_allele" {
            for &optional_name in VARIATION_OPTIONAL_COLUMNS {
                if let Some((_, optional_field)) = source_schema.column_with_name(optional_name) {
                    fields.push(Field::new(
                        optional_name,
                        optional_field.data_type().clone(),
                        true,
                    ));
                }
            }
        }
    }
    fields.push(Field::new("tier", DataType::Int8, false));
    let projected = Schema::new_with_metadata(fields, source_schema.metadata().clone());
    let target_schema = with_cache_source_metadata(&projected, source_type);
    validate_variation_schema(&target_schema)?;
    Ok(target_schema)
}

/// Split a single source variation batch into `(warm_batch, cold_batch)` in ONE pass.
/// Check whether `pos` is in strictly-increasing `warm_starts`, maintaining a
/// persistent cursor across batches. Jumps via `partition_point` on the first
/// row (or out-of-order rows) and uses exponential gallop + `partition_point`
/// for monotone forward steps.
pub(crate) fn warm_cursor_contains(
    warm_starts: &[i64],
    pos: i64,
    cursor: &mut usize,
    prev_pos: &mut Option<i64>,
) -> bool {
    if warm_starts.is_empty() {
        return false;
    }
    if prev_pos.is_none_or(|p| pos < p) {
        *cursor = warm_starts.partition_point(|&w| w < pos);
    } else if *cursor < warm_starts.len() && warm_starts[*cursor] < pos {
        let mut step = 1usize;
        let mut lo = *cursor + 1;
        let mut hi = (lo + step).min(warm_starts.len());
        while hi < warm_starts.len() && warm_starts[hi] < pos {
            lo = hi + 1;
            step = step.saturating_mul(2);
            hi = lo.saturating_add(step).min(warm_starts.len());
        }
        *cursor = lo + warm_starts[lo..hi].partition_point(|&w| w < pos);
    }
    *prev_pos = Some(pos);
    *cursor < warm_starts.len() && warm_starts[*cursor] == pos
}

fn split_variation_tiers_single_pass(
    batch: &RecordBatch,
    target_schema: &SchemaRef,
    warm_starts: &[i64],
    cursor: &mut usize,
    prev_pos: &mut Option<i64>,
) -> Result<(Option<RecordBatch>, Option<RecordBatch>)> {
    let schema = batch.schema();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    let forbidden: HashSet<&str> = VARIATION_FORBIDDEN_COLUMNS.iter().copied().collect();

    for &name in VARIATION_REQUIRED_COLUMNS {
        if forbidden.contains(name) {
            continue;
        }
        let (index, _) = schema.column_with_name(name).ok_or_else(|| {
            DataFusionError::Execution(format!("variation source batch missing column {name}"))
        })?;
        if name == "start" || name == "end" {
            columns.push(
                cast(batch.column(index).as_ref(), &DataType::UInt32).map_err(|e| {
                    DataFusionError::Execution(format!("cast {name} to UInt32 failed: {e}"))
                })?,
            );
        } else {
            columns.push(batch.column(index).clone());
        }
        if name == "clin_sig_allele" {
            for &optional_name in VARIATION_OPTIONAL_COLUMNS {
                if let Some((optional_index, _)) = schema.column_with_name(optional_name) {
                    columns.push(batch.column(optional_index).clone());
                }
            }
        }
    }

    let (start_index, _) = schema.column_with_name("start").ok_or_else(|| {
        DataFusionError::Execution("variation source batch missing column start".into())
    })?;
    let start_i64 = cast(batch.column(start_index).as_ref(), &DataType::Int64)
        .map_err(|e| DataFusionError::Execution(format!("cast start to Int64 failed: {e}")))?;
    let start = start_i64
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Execution("variation start must be Int64".into()))?;

    let n = batch.num_rows();
    let mut tier_values = Vec::with_capacity(n);
    let mut warm_mask = Vec::with_capacity(n);
    let mut cold_mask = Vec::with_capacity(n);
    let mut warm_count = 0usize;
    let mut cold_count = 0usize;

    for row in 0..n {
        let is_warm = !start.is_null(row)
            && warm_cursor_contains(warm_starts, start.value(row), cursor, prev_pos);
        if is_warm {
            tier_values.push(0i8);
            warm_mask.push(true);
            cold_mask.push(false);
            warm_count += 1;
        } else {
            tier_values.push(1i8);
            warm_mask.push(false);
            cold_mask.push(true);
            cold_count += 1;
        }
    }
    columns.push(Arc::new(Int8Array::from(tier_values)) as ArrayRef);
    let full = RecordBatch::try_new(Arc::clone(target_schema), columns)?;

    let warm_opt = if warm_count == 0 {
        None
    } else if warm_count == n {
        Some(full.clone())
    } else {
        Some(
            filter_record_batch(&full, &BooleanArray::from(warm_mask))
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        )
    };

    let cold_opt = if cold_count == 0 {
        None
    } else if cold_count == n {
        Some(full)
    } else {
        Some(
            filter_record_batch(&full, &BooleanArray::from(cold_mask))
                .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
        )
    };

    Ok((warm_opt, cold_opt))
}

#[derive(Debug)]
pub struct VepVariationBuildTableProvider {
    config: VariationBuildConfig,
    schema: SchemaRef,
}

impl VepVariationBuildTableProvider {
    pub fn new(config: VariationBuildConfig) -> Self {
        Self {
            config,
            schema: variation_chunk_schema(),
        }
    }
}

#[async_trait]
impl TableProvider for VepVariationBuildTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(VepVariationBuildExec::new(self.config.clone())))
    }
}

pub fn variation_build_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let exec = ev.plan.downcast_ref::<VepVariationBuildExec>()?;
    let desired = exec.config.meta.desired_tasks.max(1);
    let nz = std::num::NonZeroUsize::new(desired)?;
    Some(Ok(DesiredTaskCountEventResponse::exact(nz, desired as f64)))
}

pub fn variation_build_scale_up_leaf_node_handler(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<VepVariationBuildExec>()?;
    let mut cfg = exec.config.clone();
    cfg.meta.desired_tasks = ev.task_count.max(1);
    cfg.meta.total_partitions = cfg.meta.desired_tasks * cfg.meta.partitions_per_task.max(1);
    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        VepVariationBuildExec::new(cfg),
    ))))
}

/// Drain the distributed `VepVariationBuildExec` Arrow Flight stream into per-
/// `(tier, part_idx)` Parquet shard files, then **zero-recompression splice**
/// every row group in deterministic `(tier, part_idx)` order into the final
/// `<chrom>.parquet` file using `SerializedRowGroupWriter::append_column`.
pub async fn collect_variation_chunks_to_parquet(
    mut stream: SendableRecordBatchStream,
    shard_path: &Path,
    out_schema: SchemaRef,
) -> Result<(usize, u64)> {
    let spool_guard = TempDirGuard::create("vepyr_var_pqspool")?;
    let spool_dir = spool_guard.path();

    let mut spool_files: BTreeMap<(i8, u32), (std::path::PathBuf, BufWriter<File>)> =
        BTreeMap::new();
    let mut expected_seq: BTreeMap<(i8, u32), u32> = BTreeMap::new();
    let mut declared_rows: BTreeMap<(i8, u32), usize> = BTreeMap::new();
    let mut wire_bytes: u64 = 0;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        let part_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| DataFusionError::Execution("part_idx column missing".into()))?;
        let tier_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| DataFusionError::Execution("tier column missing".into()))?;
        let seq_col = batch
            .column(2)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| DataFusionError::Execution("seq column missing".into()))?;
        let rows_col = batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| DataFusionError::Execution("rows column missing".into()))?;
        let pq_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Execution("pq_chunk column missing".into()))?;

        for row in 0..batch.num_rows() {
            let p = part_col.value(row);
            let t = tier_col.value(row);
            let seq = seq_col.value(row);
            let rows_val = rows_col.value(row) as usize;
            let payload = pq_col.value(row);

            let exp = expected_seq.entry((t, p)).or_insert(0);
            if seq != *exp {
                return Err(DataFusionError::Execution(format!(
                    "Out-of-order or missing variation chunk for tier={t} part={p}: expected seq={}, got seq={seq}",
                    *exp
                )));
            }
            *exp += 1;
            if seq == 0 {
                declared_rows.insert((t, p), rows_val);
            }

            wire_bytes += payload.len() as u64;
            let entry = match spool_files.entry((t, p)) {
                std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::btree_map::Entry::Vacant(v) => {
                    let path = spool_dir.join(format!("t{t}_p{p:05}.parquet"));
                    let f = File::create(&path).map_err(|e| {
                        DataFusionError::Execution(format!(
                            "Failed to create variation parquet spool file '{}': {e}",
                            path.display()
                        ))
                    })?;
                    v.insert((path, BufWriter::with_capacity(1024 * 1024, f)))
                }
            };
            entry
                .1
                .write_all(payload)
                .map_err(|e| DataFusionError::Execution(format!("spool write failed: {e}")))?;
        }
    }

    let mut ordered_paths: Vec<(i8, u32, std::path::PathBuf)> =
        Vec::with_capacity(spool_files.len());
    for ((t, p), (path, mut bw)) in spool_files {
        bw.flush()
            .map_err(|e| DataFusionError::Execution(format!("spool flush failed: {e}")))?;
        drop(bw);
        ordered_paths.push((t, p, path));
    }
    ordered_paths.sort_by_key(|&(t, p, _)| (t, p));

    let out_tmp = TempFileGuard::sibling_of(shard_path);

    if ordered_paths.is_empty() {
        // Mirror context entities & upstream: do not write a 0-row shard.
        // Caller updates chrom_manifest.json first, then removes any stale shard.
        return Ok((0, wire_bytes));
    }

    // Read schema & Arrow key-value metadata from the first pre-compressed worker shard
    let first_file = File::open(&ordered_paths[0].2)
        .map_err(|e| DataFusionError::Execution(format!("open first shard failed: {e}")))?;
    let first_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&first_file)
        .map_err(|e| DataFusionError::Execution(format!("parse first shard metadata: {e}")))?;
    let pq_schema = first_meta.file_metadata().schema_descr().root_schema_ptr();
    let kv_meta = first_meta.file_metadata().key_value_metadata().cloned();
    let base_props = variation_writer_properties(&out_schema);
    let mut props_builder = WriterProperties::builder()
        .set_sorting_columns(base_props.sorting_columns().map(|s| s.to_vec()));
    if let Some(kv) = kv_meta {
        props_builder = props_builder.set_key_value_metadata(Some(kv));
    }
    let props = Arc::new(props_builder.build());

    let out_file = File::create(out_tmp.path())
        .map_err(|e| DataFusionError::Execution(format!("create output shard failed: {e}")))?;
    let out_buf = BufWriter::with_capacity(4 * 1024 * 1024, out_file);
    let mut file_writer = SerializedFileWriter::new(out_buf, pq_schema, props)
        .map_err(|e| DataFusionError::Execution(format!("SerializedFileWriter init: {e}")))?;

    let mut total_rows: usize = 0;
    for (t, p, path) in ordered_paths {
        let src_file = File::open(&path)
            .map_err(|e| DataFusionError::Execution(format!("open shard failed: {e}")))?;
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&src_file)
            .map_err(|e| DataFusionError::Execution(format!("parse shard metadata: {e}")))?;
        let col_indexes = meta.column_index();
        let off_indexes = meta.offset_index();

        let mut shard_rows: usize = 0;
        for (rg_idx, rg) in meta.row_groups().iter().enumerate() {
            let rg_ci = col_indexes.and_then(|ci| ci.get(rg_idx));
            let rg_oi = off_indexes.and_then(|oi| oi.get(rg_idx));
            let mut rg_out = file_writer
                .next_row_group()
                .map_err(|e| DataFusionError::Execution(format!("next_row_group: {e}")))?;
            for (col_idx, column) in rg.columns().iter().enumerate() {
                let result = ColumnCloseResult {
                    bytes_written: column.compressed_size() as u64,
                    rows_written: rg.num_rows() as u64,
                    metadata: column.clone(),
                    bloom_filter: None,
                    column_index: rg_ci.and_then(|r| r.get(col_idx)).cloned(),
                    offset_index: rg_oi.and_then(|r| r.get(col_idx)).cloned(),
                };
                rg_out
                    .append_column(&src_file, result)
                    .map_err(|e| DataFusionError::Execution(format!("append_column: {e}")))?;
            }
            rg_out
                .close()
                .map_err(|e| DataFusionError::Execution(format!("rg_out close: {e}")))?;
            shard_rows += rg.num_rows() as usize;
        }
        if let Some(&expected) = declared_rows.get(&(t, p))
            && shard_rows != expected
        {
            return Err(DataFusionError::Execution(format!(
                "Variation shard row count mismatch for tier={t} part={p}: declared {expected}, spliced {shard_rows}"
            )));
        }
        total_rows += shard_rows;
        let _ = std::fs::remove_file(&path);
    }

    file_writer
        .close()
        .map_err(|e| DataFusionError::Execution(format!("SerializedFileWriter close: {e}")))?;
    out_tmp.persist(shard_path)?;

    Ok((total_rows, wire_bytes))
}
