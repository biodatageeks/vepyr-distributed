//! Distributed intra-chromosome Ensembl cache builder driven by
//! `datafusion-distributed` over Arrow Flight gRPC.

use arrow::array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_ensembl_cache::{EnsemblEntityKind, build_export_query};
use datafusion_bio_function_vep::cache::manifest::{
    ChromDatasetEntry, ChromManifest, canonical_chrom_label,
};
use datafusion_bio_function_vep::cache::schema::with_cache_identity_metadata;
use datafusion_bio_function_vep::parquet_cache::write::{
    point_lookup_writer_properties, variation_output_schema,
};
use datafusion_distributed::display_plan_ascii;
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use std::collections::BTreeSet;
use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use crate::build_coordinator_context;
use crate::cache_scan_exec::{
    DistributedEnsemblTableProvider, EnsemblScanConfig, parse_entity_kind,
};
use crate::variation_build_exec::{
    VariationBuildConfig, VariationBuildMeta, VepVariationBuildTableProvider,
    collect_variation_chunks_to_parquet, compress_warm_starts,
};

const UNPERSISTED_BUILD_COLUMNS: &[&str] = &["raw_object_json", "object_hash", "_rn"];
const WARM_AF_THRESHOLD: f64 = 0.01;
const WARM_POSITION_RADIUS: i64 = 1;

#[derive(Debug, Clone)]
pub struct DistributedCacheBuildResult {
    pub entity: String,
    pub chrom: String,
    pub rows: usize,
    pub file_bytes: u64,
    pub total_s: f64,
    pub warm_pass_s: f64,
    pub write_pass_s: f64,
    pub output_path: String,
}

/// Build one chromosome Parquet shard using `datafusion-distributed` to fan out
/// `EnsemblCacheScanExec` intra-chromosome partitions (`bgzf_partitions` for
/// `variation`, 1 Mb Storable files for `transcript`/`exon`/`regulatory`/`motif`)
/// across all `worker_urls` over Arrow Flight gRPC.
#[allow(clippy::too_many_arguments)]
pub async fn build_distributed_cache_chrom(
    worker_urls: &[String],
    raw_cache_root: &str,
    output_dir: &str,
    entity: &str,
    cache_source_type: &str,
    chrom: &str,
    partitions_per_task: usize,
    show_plan: bool,
) -> Result<DistributedCacheBuildResult> {
    let t0 = Instant::now();
    let kind = parse_entity_kind(entity)?;
    let source_chrom = chrom.strip_prefix("chr").unwrap_or(chrom).to_string();
    let manifest_chrom = canonical_chrom_label(chrom);
    let desired_tasks = worker_urls.len().max(1);
    let total_partitions = desired_tasks * partitions_per_task.max(1);

    let entity_dir = PathBuf::from(output_dir).join(entity);
    std::fs::create_dir_all(&entity_dir).map_err(|e| {
        DataFusionError::Execution(format!("Failed to create '{}': {e}", entity_dir.display()))
    })?;
    let file_name = format!("{manifest_chrom}.parquet");
    let shard_path = entity_dir.join(&file_name);

    let scan_cfg = EnsemblScanConfig {
        raw_cache_root: raw_cache_root.to_string(),
        entity_kind: entity.to_string(),
        cache_source_type: cache_source_type.to_string(),
        chrom_filter: Some(source_chrom.clone()),
        desired_tasks,
        partitions_per_task: partitions_per_task.max(1),
        total_partitions,
        projection: None,
        preserve_sort_order: matches!(kind, EnsemblEntityKind::Variation),
    };

    let ctx = build_coordinator_context(worker_urls, partitions_per_task.max(1))?;
    let provider = DistributedEnsemblTableProvider::try_new(scan_cfg)?;
    let provider_schema = provider.schema();
    let table_name = "ensembl_src";
    ctx.register_table(table_name, Arc::new(provider))?;

    let mut warm_pass_s = 0.0;
    let mut write_start = Instant::now();

    let rows = match kind {
        EnsemblEntityKind::Variation => {
            // 1. Distributed warm-starts pass via DataFusion SQL over Arrow Flight:
            //    workers filter out null-AF rows locally and stream only candidate
            //    frequency rows across Arrow Flight.
            let tw = Instant::now();
            let warm_sql = format!(
                "SELECT start, minor_allele_freq, \"AF\", \"gnomADg\", \"gnomADe\" \
                 FROM {table_name} \
                 WHERE minor_allele_freq >= {WARM_AF_THRESHOLD} \
                    OR \"AF\" IS NOT NULL \
                    OR \"gnomADg\" IS NOT NULL \
                    OR \"gnomADe\" IS NOT NULL"
            );
            let warm_df = ctx.sql(&warm_sql).await?;
            if show_plan {
                let p = warm_df.clone().create_physical_plan().await?;
                println!(
                    "=== Distributed Warm-Tier SQL Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(p.as_ref(), false)
                );
            }
            let mut warm_starts: BTreeSet<i64> = BTreeSet::new();
            let mut warm_stream = warm_df.execute_stream().await?;
            while let Some(b) = warm_stream.next().await {
                let batch = b?;
                let starts = batch.column(0).as_any().downcast_ref::<Int64Array>();
                let mafs = batch.column(1).as_any().downcast_ref::<Float64Array>();
                let afs = batch.column(2).as_any().downcast_ref::<StringArray>();
                let gnomadg = batch.column(3).as_any().downcast_ref::<StringArray>();
                let gnomade = batch.column(4).as_any().downcast_ref::<StringArray>();
                if let Some(starts) = starts {
                    for row in 0..batch.num_rows() {
                        if starts.is_null(row) {
                            continue;
                        }
                        let mut max_af = mafs
                            .and_then(|a| (!a.is_null(row)).then(|| a.value(row)))
                            .filter(|v| v.is_finite())
                            .unwrap_or(0.0);
                        for col_opt in [afs, gnomadg, gnomade] {
                            if let Some(arr) = col_opt
                                && !arr.is_null(row)
                            {
                                max_af = max_af.max(max_af_from_pairs(arr.value(row)));
                            }
                        }
                        if max_af >= WARM_AF_THRESHOLD {
                            let pos = starts.value(row);
                            for d in -WARM_POSITION_RADIUS..=WARM_POSITION_RADIUS {
                                warm_starts.insert(pos + d);
                            }
                        }
                    }
                }
            }
            warm_pass_s = tw.elapsed().as_secs_f64();
            write_start = Instant::now();

            // 2. Single-pass distributed variation build over Arrow Flight:
            //    Workers scan their contiguous BGZF slices ONCE, split into
            //    warm/cold tiers, run `encode_variation_batch`, and stream
            //    zstd-compressed Arrow IPC chunks via `NetworkCoalesceExec ->
            //    CoalescePartitionsExec` (concurrent drain -> zero deadlock).
            let warm_zstd = compress_warm_starts(&warm_starts)?;
            let projected = variation_output_schema(provider_schema.as_ref(), cache_source_type)?;
            let out_schema = Arc::new(with_cache_identity_metadata(
                projected.as_ref(),
                cache_source_type,
                "116",
            ));

            let build_cfg = VariationBuildConfig {
                meta: VariationBuildMeta {
                    raw_cache_root: raw_cache_root.to_string(),
                    cache_source_type: cache_source_type.to_string(),
                    chrom: source_chrom.clone(),
                    desired_tasks,
                    partitions_per_task: partitions_per_task.max(1),
                    total_partitions,
                },
                warm_starts_zstd: warm_zstd,
            };
            let build_ctx = build_coordinator_context(worker_urls, partitions_per_task.max(2))?;
            build_ctx.register_table(
                "var_build",
                Arc::new(VepVariationBuildTableProvider::new(build_cfg)),
            )?;
            let df = build_ctx
                .sql("SELECT part_idx, tier, seq, rows, pq_chunk FROM var_build")
                .await?;
            let plan = df.create_physical_plan().await?;
            if show_plan {
                println!(
                    "=== Distributed Variation Build Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }
            let stream = datafusion::physical_plan::execute_stream(plan, build_ctx.task_ctx())?;
            let (total_rows, _wire_bytes) =
                collect_variation_chunks_to_parquet(stream, &shard_path, out_schema).await?;
            total_rows
        }
        _ => {
            // Context entities: transcript, exon, regulatory, motif
            let base_query = build_export_query(
                kind,
                table_name,
                Some(&source_chrom),
                Some(provider_schema.as_ref()),
            );
            let df = ctx.sql(&base_query).await?;
            let schema_fields: Vec<String> = df
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .filter(|n| !UNPERSISTED_BUILD_COLUMNS.contains(&n.as_str()))
                .map(|n| format!("\"{}\"", n.replace('"', "\"\"")))
                .collect();
            let pruned_sql = format!(
                "SELECT {} FROM ({base_query}) AS _q",
                schema_fields.join(", ")
            );
            let pruned_df = ctx.sql(&pruned_sql).await?;
            let plan = pruned_df.create_physical_plan().await?;
            if show_plan {
                println!(
                    "=== Distributed Cache Export Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }
            let base_schema = plan.schema();
            let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;

            let mut batches: Vec<RecordBatch> = Vec::new();
            while let Some(batch_res) = stream.next().await {
                let batch = batch_res?;
                if batch.num_rows() > 0 {
                    batches.push(batch);
                }
            }

            let (out_schema, final_batches): (SchemaRef, Vec<RecordBatch>) =
                if kind == EnsemblEntityKind::Transcript {
                    let sid_idx = base_schema.index_of("stable_id")?;
                    let mut ids: Vec<String> = Vec::new();
                    for b in &batches {
                        let col = b.column(sid_idx);
                        if let Some(s) = col.as_any().downcast_ref::<StringArray>() {
                            for r in 0..b.num_rows() {
                                if !s.is_null(r) {
                                    ids.push(s.value(r).to_string());
                                }
                            }
                        } else if let Some(s) =
                            col.as_any().downcast_ref::<arrow::array::StringViewArray>()
                        {
                            for r in 0..b.num_rows() {
                                if !s.is_null(r) {
                                    ids.push(s.value(r).to_string());
                                }
                            }
                        }
                    }
                    ids.sort_unstable();
                    ids.dedup();
                    let uid_map: std::collections::HashMap<String, u32> = ids
                        .into_iter()
                        .enumerate()
                        .map(|(i, id)| (id, i as u32))
                        .collect();

                    let mut fields: Vec<Field> = base_schema
                        .fields()
                        .iter()
                        .map(|f| f.as_ref().clone())
                        .collect();
                    fields.push(Field::new("transcript_uid", DataType::UInt32, false));
                    let with_meta = with_cache_identity_metadata(
                        &Schema::new_with_metadata(fields, base_schema.metadata().clone()),
                        cache_source_type,
                        "116",
                    );
                    let out_s = Arc::new(with_meta);
                    let mut out_b = Vec::with_capacity(batches.len());
                    for b in batches {
                        let col = b.column(sid_idx);
                        let mut uids = Vec::with_capacity(b.num_rows());
                        if let Some(s) = col.as_any().downcast_ref::<StringArray>() {
                            for r in 0..b.num_rows() {
                                uids.push(*uid_map.get(s.value(r)).unwrap_or(&0));
                            }
                        } else if let Some(s) =
                            col.as_any().downcast_ref::<arrow::array::StringViewArray>()
                        {
                            for r in 0..b.num_rows() {
                                uids.push(*uid_map.get(s.value(r)).unwrap_or(&0));
                            }
                        }
                        let mut cols = b.columns().to_vec();
                        cols.push(Arc::new(UInt32Array::from(uids)) as ArrayRef);
                        out_b.push(RecordBatch::try_new(Arc::clone(&out_s), cols)?);
                    }
                    (out_s, out_b)
                } else {
                    let with_meta =
                        with_cache_identity_metadata(base_schema.as_ref(), cache_source_type, "116");
                    let out_s = Arc::new(with_meta);
                    let out_b = batches
                        .into_iter()
                        .map(|b| RecordBatch::try_new(Arc::clone(&out_s), b.columns().to_vec()))
                        .collect::<std::result::Result<Vec<_>, _>>()?;
                    (out_s, out_b)
                };

            let props = point_lookup_writer_properties(&out_schema, &["start"]);
            let file = File::create(&shard_path).map_err(|e| {
                DataFusionError::Execution(format!("Failed to create '{}': {e}", shard_path.display()))
            })?;
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&out_schema), Some(props))
                .map_err(|e| DataFusionError::Execution(format!("ArrowWriter init failed: {e}")))?;

            let mut total_rows = 0usize;
            for batch in final_batches {
                total_rows += batch.num_rows();
                writer.write(&batch).map_err(|e| {
                    DataFusionError::Execution(format!("ArrowWriter write failed: {e}"))
                })?;
            }
            writer
                .close()
                .map_err(|e| DataFusionError::Execution(format!("ArrowWriter close failed: {e}")))?;
            total_rows
        }
    };

    let write_pass_s = write_start.elapsed().as_secs_f64();
    let file_bytes = std::fs::metadata(&shard_path).map(|m| m.len()).unwrap_or(0);

    // Update entity manifest deterministically
    let manifest = ChromManifest::new(vec![ChromDatasetEntry::new(manifest_chrom, file_name, rows)]);
    manifest.merge_write_to_entity_dir(&entity_dir)?;

    Ok(DistributedCacheBuildResult {
        entity: entity.to_string(),
        chrom: chrom.to_string(),
        rows,
        file_bytes,
        total_s: t0.elapsed().as_secs_f64(),
        warm_pass_s,
        write_pass_s,
        output_path: shard_path.display().to_string(),
    })
}

fn max_af_from_pairs(raw: &str) -> f64 {
    let mut best = 0.0f64;
    for item in raw.split('&') {
        let val_str = item.rsplit(':').next().unwrap_or(item);
        if let Ok(v) = val_str.parse::<f64>()
            && v.is_finite()
        {
            best = best.max(v);
        }
    }
    best
}
