//! Distributed intra-chromosome Ensembl cache builder driven by
//! `datafusion-distributed` over Arrow Flight gRPC.

use arrow::array::{
    Array, ArrayRef, Float64Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, UInt32Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_ensembl_cache::{
    EnsemblEntityKind, VEP_CACHE_VERSION_METADATA_KEY, build_export_query,
};
use datafusion_bio_function_vep::cache::manifest::{
    CHROM_MANIFEST_FILE, ChromDatasetEntry, ChromManifest, canonical_chrom_label,
};
use datafusion_bio_function_vep::cache::schema::with_cache_identity_metadata;
use datafusion_bio_function_vep::parquet_cache::scan::ContextParquetShardWriter;
use datafusion_bio_function_vep::parquet_cache::write::variation_output_schema;
use datafusion_distributed::display_plan_ascii;
use futures::StreamExt;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use crate::cache_scan_exec::{
    DistributedEnsemblTableProvider, EnsemblScanConfig, parse_entity_kind,
};
use crate::variation_build_exec::{
    VariationBuildConfig, VariationBuildMeta, VepVariationBuildTableProvider,
    collect_variation_chunks_to_parquet, compress_warm_starts,
};
use crate::{TempFileGuard, build_coordinator_context};

const UNPERSISTED_BUILD_COLUMNS: &[&str] = &["raw_object_json", "object_hash", "_rn"];
const WARM_AF_THRESHOLD: f64 = 0.01;
const WARM_POSITION_RADIUS: i64 = 1;

#[derive(Debug, Clone)]
pub struct DistributedCacheBuildResult {
    pub entity: String,
    pub chrom: String,
    pub cache_version: String,
    pub rows: usize,
    pub file_bytes: u64,
    pub total_s: f64,
    pub warm_pass_s: f64,
    pub write_pass_s: f64,
    pub output_path: String,
}

/// Extract a string value at `row` from `Utf8`, `Utf8View`, or `LargeUtf8`.
/// Returns an explicit error if the column has an unexpected Arrow data type.
fn string_col_value<'a>(col: &'a dyn Array, col_name: &str, row: usize) -> Result<Option<&'a str>> {
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return Ok((!a.is_null(row)).then(|| a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
        return Ok((!a.is_null(row)).then(|| a.value(row)));
    }
    if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
        return Ok((!a.is_null(row)).then(|| a.value(row)));
    }
    if matches!(col.data_type(), DataType::Null) {
        return Ok(None);
    }
    Err(DataFusionError::Execution(format!(
        "Unexpected Arrow type {:?} for string column '{col_name}'",
        col.data_type()
    )))
}

/// Detect the Ensembl cache release version from the provider schema metadata,
/// optionally validating it against `expected_cache_version`.
fn detect_cache_version(
    provider_schema: &Schema,
    raw_cache_root: &str,
    expected_cache_version: Option<&str>,
) -> Result<String> {
    let detected = provider_schema
        .metadata()
        .get(VEP_CACHE_VERSION_METADATA_KEY)
        .filter(|v| !v.is_empty() && v.as_str() != "unknown")
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "Raw Ensembl cache '{raw_cache_root}' has no usable {VEP_CACHE_VERSION_METADATA_KEY}; \
                 add cache_version/version to info.txt or use a canonical <release>_<assembly> root name"
            ))
        })?
        .to_string();

    if let Some(expected) = expected_cache_version
        && detected != expected
    {
        return Err(DataFusionError::Execution(format!(
            "Raw Ensembl cache '{raw_cache_root}' declares version '{detected}', \
             which does not match requested --cache-version '{expected}'"
        )));
    }

    Ok(detected)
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
    expected_cache_version: Option<&str>,
    overwrite: bool,
    show_plan: bool,
) -> Result<DistributedCacheBuildResult> {
    let t0 = Instant::now();
    let kind = parse_entity_kind(entity)?;
    let source_chrom = chrom.strip_prefix("chr").unwrap_or(chrom).to_string();
    let manifest_chrom = canonical_chrom_label(chrom);
    let desired_tasks = worker_urls.len().max(1);
    // With one partition per task the plan's leaf has a single output
    // partition, so DataFusion needs no `CoalescePartitionsExec` above it and
    // the distributed planner inserts no network boundary: the whole plan
    // runs on the coordinator as task 0 of 1, and only task 0's share of the
    // chromosome would be built. Two partitions per task keep the boundary.
    let partitions_per_task = if desired_tasks > 1 && partitions_per_task < 2 {
        log::warn!(
            "partitions_per_task={partitions_per_task} with {desired_tasks} workers would run \
             on the coordinator alone; using 2 partitions per task"
        );
        2
    } else {
        partitions_per_task.max(1)
    };
    let total_partitions = desired_tasks * partitions_per_task;

    let entity_dir = PathBuf::from(output_dir).join(entity);
    std::fs::create_dir_all(&entity_dir).map_err(|e| {
        DataFusionError::Execution(format!("Failed to create '{}': {e}", entity_dir.display()))
    })?;
    let file_name = format!("{manifest_chrom}.parquet");
    let shard_path = entity_dir.join(&file_name);

    if shard_path.exists() && !overwrite {
        return Err(DataFusionError::Execution(format!(
            "Parquet shard '{}' already exists and --overwrite is not set",
            shard_path.display()
        )));
    }

    let mut scan_cfg = EnsemblScanConfig {
        raw_cache_root: raw_cache_root.to_string(),
        entity_kind: entity.to_string(),
        cache_source_type: cache_source_type.to_string(),
        expected_cache_version: expected_cache_version.map(str::to_string),
        chrom_filter: Some(source_chrom.clone()),
        desired_tasks,
        partitions_per_task: partitions_per_task.max(1),
        total_partitions,
        projection: None,
        preserve_sort_order: matches!(kind, EnsemblEntityKind::Variation),
    };

    let ctx = build_coordinator_context(worker_urls, partitions_per_task.max(1))?;
    let probe_provider = DistributedEnsemblTableProvider::try_new(scan_cfg.clone())?;
    let provider_schema = probe_provider.schema();
    let cache_version = detect_cache_version(
        provider_schema.as_ref(),
        raw_cache_root,
        expected_cache_version,
    )?;
    // Pin the detected cache_version on the distributed scan config so every
    // remote worker validates its local raw cache against the exact same release.
    scan_cfg.expected_cache_version = Some(cache_version.clone());
    let provider = DistributedEnsemblTableProvider::try_new(scan_cfg)?;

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
                let start_arr = cast(batch.column(0).as_ref(), &DataType::Int64).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Warm-tier pass: failed to cast 'start' ({:?}) to Int64: {e}",
                        batch.column(0).data_type()
                    ))
                })?;
                let starts = start_arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| {
                        DataFusionError::Execution(
                            "Warm-tier pass: 'start' column cast did not yield Int64Array".into(),
                        )
                    })?;

                let maf_arr = if matches!(batch.column(1).data_type(), DataType::Null) {
                    None
                } else {
                    Some(
                        cast(batch.column(1).as_ref(), &DataType::Float64).map_err(|e| {
                            DataFusionError::Execution(format!(
                                "Warm-tier pass: failed to cast 'minor_allele_freq' ({:?}) to Float64: {e}",
                                batch.column(1).data_type()
                            ))
                        })?,
                    )
                };
                let mafs = maf_arr
                    .as_ref()
                    .map(|a| {
                        a.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                            DataFusionError::Execution(
                                "Warm-tier pass: 'minor_allele_freq' cast did not yield Float64Array"
                                    .into(),
                            )
                        })
                    })
                    .transpose()?;

                let af_cols = [
                    (batch.column(2).as_ref(), "AF"),
                    (batch.column(3).as_ref(), "gnomADg"),
                    (batch.column(4).as_ref(), "gnomADe"),
                ];

                for row in 0..batch.num_rows() {
                    if starts.is_null(row) {
                        continue;
                    }
                    let mut max_af = mafs
                        .and_then(|a| (!a.is_null(row)).then(|| a.value(row)))
                        .filter(|v| v.is_finite())
                        .unwrap_or(0.0);
                    for &(col_arr, col_name) in &af_cols {
                        if let Some(raw) = string_col_value(col_arr, col_name, row)? {
                            max_af = max_af.max(max_af_from_pairs(raw));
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
            warm_pass_s = tw.elapsed().as_secs_f64();
            write_start = Instant::now();

            // 2. Single-pass distributed variation build over Arrow Flight:
            //    Workers scan their contiguous BGZF slices ONCE, split into
            //    warm/cold tiers, run `encode_variation_batch` +
            //    `VariationParquetShardWriter`, and stream pre-compressed Parquet
            //    chunks via `NetworkCoalesceExec -> CoalescePartitionsExec`.
            let warm_zstd = compress_warm_starts(&warm_starts)?;
            let projected = variation_output_schema(provider_schema.as_ref(), cache_source_type)?;
            let out_schema = Arc::new(with_cache_identity_metadata(
                projected.as_ref(),
                cache_source_type,
                &cache_version,
            ));

            let build_cfg = VariationBuildConfig {
                meta: VariationBuildMeta {
                    raw_cache_root: raw_cache_root.to_string(),
                    cache_source_type: cache_source_type.to_string(),
                    cache_version: cache_version.clone(),
                    chrom: source_chrom.clone(),
                    desired_tasks,
                    partitions_per_task: partitions_per_task.max(1),
                    total_partitions,
                },
                warm_starts_zstd: warm_zstd,
            };
            let build_ctx = build_coordinator_context(worker_urls, partitions_per_task.max(1))?;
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
            // Context entities: transcript, exon, regulatory, motif, translation.
            // Mirror upstream `plan_export_query`: apply column pruning via
            // `DataFrame::select_columns` ABOVE the query's own ORDER BY so the
            // shard preserves exact upstream sort order while pushing down
            // dropped columns to the Ensembl scan.
            let schema_for_query = if kind == EnsemblEntityKind::Transcript {
                Some(provider_schema.as_ref())
            } else {
                None
            };
            let base_query =
                build_export_query(kind, table_name, Some(&source_chrom), schema_for_query);
            let frame = ctx.sql(&base_query).await?;
            let produced = frame.schema().fields().len();
            let keep: Vec<String> = frame
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .filter(|n| !UNPERSISTED_BUILD_COLUMNS.contains(&n.as_str()))
                .collect();
            let frame = if keep.len() == produced {
                frame
            } else {
                let keep_refs: Vec<&str> = keep.iter().map(String::as_str).collect();
                frame.select_columns(&keep_refs)?
            };
            let plan = frame.create_physical_plan().await?;
            if show_plan {
                println!(
                    "=== Distributed Cache Export Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }
            let base_schema = plan.schema();
            let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;

            let tmp_guard = TempFileGuard::sibling_of(&shard_path);

            if kind == EnsemblEntityKind::Transcript {
                // Collect ordered transcript batches on coordinator to assign
                // deterministic `transcript_uid` across all sorted `stable_id`s
                // (matching upstream `load_transcript_uid_map`).
                let mut batches: Vec<RecordBatch> = Vec::new();
                while let Some(batch_res) = stream.next().await {
                    let batch = batch_res?;
                    if batch.num_rows() > 0 {
                        batches.push(batch);
                    }
                }

                let sid_idx = base_schema.index_of("stable_id").map_err(|_| {
                    DataFusionError::Execution("transcript batch missing stable_id column".into())
                })?;
                let mut ids: Vec<String> = Vec::new();
                for b in &batches {
                    let col = b.column(sid_idx);
                    for r in 0..b.num_rows() {
                        let Some(id) = string_col_value(col.as_ref(), "stable_id", r)? else {
                            return Err(DataFusionError::Execution(
                                "transcript stable_id is null".into(),
                            ));
                        };
                        ids.push(id.to_string());
                    }
                }
                ids.sort_unstable();
                ids.dedup();
                let uid_map: HashMap<String, u32> = ids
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
                let out_schema = Arc::new(with_cache_identity_metadata(
                    &Schema::new_with_metadata(fields, base_schema.metadata().clone()),
                    cache_source_type,
                    &cache_version,
                ));

                let mut writer: Option<ContextParquetShardWriter> = None;
                let mut rows_written = 0usize;
                for b in batches {
                    let col = b.column(sid_idx);
                    let mut uids = Vec::with_capacity(b.num_rows());
                    for r in 0..b.num_rows() {
                        let Some(id) = string_col_value(col.as_ref(), "stable_id", r)? else {
                            return Err(DataFusionError::Execution(
                                "transcript stable_id is null".into(),
                            ));
                        };
                        let uid = *uid_map.get(id).ok_or_else(|| {
                            DataFusionError::Execution(format!(
                                "transcript stable_id '{id}' missing from uid map"
                            ))
                        })?;
                        uids.push(uid);
                    }
                    let mut cols = b.columns().to_vec();
                    cols.push(Arc::new(UInt32Array::from(uids)) as ArrayRef);
                    let out_batch = RecordBatch::try_new(Arc::clone(&out_schema), cols)?;
                    let w = match writer.as_mut() {
                        Some(w) => w,
                        None => {
                            writer = Some(ContextParquetShardWriter::create(
                                tmp_guard.path(),
                                Arc::clone(&out_schema),
                            )?);
                            writer.as_mut().unwrap()
                        }
                    };
                    w.write(&out_batch)?;
                    rows_written += out_batch.num_rows();
                }
                if let Some(w) = writer {
                    w.finish()?;
                    tmp_guard.persist(&shard_path)?;
                }
                rows_written
            } else {
                // Stream directly into upstream `ContextParquetShardWriter`
                // (dictionary-enabled, zstd(3), 50k row groups, no false
                // sorting_columns) without buffering all batches in RAM.
                let out_schema = Arc::new(with_cache_identity_metadata(
                    base_schema.as_ref(),
                    cache_source_type,
                    &cache_version,
                ));
                let mut writer: Option<ContextParquetShardWriter> = None;
                let mut rows_written = 0usize;
                while let Some(batch_res) = stream.next().await {
                    let batch = batch_res?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let out_batch =
                        RecordBatch::try_new(Arc::clone(&out_schema), batch.columns().to_vec())?;
                    let w = match writer.as_mut() {
                        Some(w) => w,
                        None => {
                            writer = Some(ContextParquetShardWriter::create(
                                tmp_guard.path(),
                                Arc::clone(&out_schema),
                            )?);
                            writer.as_mut().unwrap()
                        }
                    };
                    w.write(&out_batch)?;
                    rows_written += out_batch.num_rows();
                }
                if let Some(w) = writer {
                    w.finish()?;
                    tmp_guard.persist(&shard_path)?;
                }
                rows_written
            }
        }
    };

    let write_pass_s = write_start.elapsed().as_secs_f64();

    // Update entity manifest atomically under an advisory file lock BEFORE
    // deleting any stale 0-row shard so `chrom_manifest.json` never points to
    // a missing file even if the process crashes between the two steps.
    let entry_opt = (rows > 0).then(|| ChromDatasetEntry::new(&manifest_chrom, &file_name, rows));
    update_manifest_atomic(&entity_dir, &manifest_chrom, entry_opt)?;

    if rows == 0 && shard_path.exists() {
        std::fs::remove_file(&shard_path).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to remove stale shard '{}' after 0-row rebuild: {e}",
                shard_path.display()
            ))
        })?;
    }

    let file_bytes = if rows > 0 {
        std::fs::metadata(&shard_path).map(|m| m.len()).unwrap_or(0)
    } else {
        0
    };

    Ok(DistributedCacheBuildResult {
        entity: entity.to_string(),
        chrom: chrom.to_string(),
        cache_version,
        rows,
        file_bytes,
        total_s: t0.elapsed().as_secs_f64(),
        warm_pass_s,
        write_pass_s,
        output_path: shard_path.display().to_string(),
    })
}

/// Atomically upsert or remove `chrom` in `<entity_dir>/chrom_manifest.json`
/// under an advisory file lock (`File::lock`), preventing lost updates under
/// concurrent multi-chromosome builds and truncated JSON on crash.
fn update_manifest_atomic(
    entity_dir: &std::path::Path,
    chrom: &str,
    entry_opt: Option<ChromDatasetEntry>,
) -> Result<()> {
    let lock_path = entity_dir.join(".chrom_manifest.lock");
    let lock_file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to open manifest lock '{}': {e}",
                lock_path.display()
            ))
        })?;
    lock_file.lock().map_err(|e| {
        DataFusionError::Execution(format!(
            "Failed to lock manifest '{}': {e}",
            lock_path.display()
        ))
    })?;

    let manifest_path = entity_dir.join(CHROM_MANIFEST_FILE);
    let mut entries = if manifest_path.exists() {
        ChromManifest::read_from_entity_dir(entity_dir)?.entries
    } else {
        Vec::new()
    };

    match entry_opt {
        Some(entry) => match entries.iter_mut().find(|e| e.chrom == entry.chrom) {
            Some(slot) => *slot = entry,
            None => entries.push(entry),
        },
        None => {
            entries.retain(|e| e.chrom != chrom);
        }
    }

    let json = serde_json::to_vec_pretty(&entries)
        .map_err(|e| DataFusionError::Execution(format!("Serialize chrom manifest failed: {e}")))?;
    let tmp_guard = TempFileGuard::sibling_of(&manifest_path);
    {
        use std::io::Write;
        let mut tmp_file = std::fs::File::create(tmp_guard.path()).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to create temporary manifest '{}': {e}",
                tmp_guard.path().display()
            ))
        })?;
        tmp_file.write_all(&json).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to write temporary manifest '{}': {e}",
                tmp_guard.path().display()
            ))
        })?;
        tmp_file.sync_all().map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to sync temporary manifest '{}': {e}",
                tmp_guard.path().display()
            ))
        })?;
    }
    tmp_guard.persist(&manifest_path)?;
    // `lock_file` unlocks on drop.
    Ok(())
}

/// Mirror upstream `datafusion_bio_function_vep::cache_common::max_af_from_pairs`:
/// Ensembl variation AF strings (`AF`, `gnomADg`, `gnomADe`) are comma-separated
/// `allele:freq` pairs (e.g. `A:0.45,G:0.001`).
pub(crate) fn max_af_from_pairs(raw: &str) -> f64 {
    raw.split(',')
        .filter_map(|item| {
            let val_str = item
                .rsplit_once(':')
                .map(|(_, freq)| freq)
                .unwrap_or(item)
                .trim();
            val_str.parse::<f64>().ok().filter(|v| v.is_finite())
        })
        .fold(0.0f64, f64::max)
}
