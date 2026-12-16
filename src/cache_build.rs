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
    EnsemblEntityKind, VEP_CACHE_REGION_SIZE_BP, VEP_CACHE_VERSION_METADATA_KEY,
    build_export_query, translation_core_schema,
};
use datafusion_bio_function_vep::cache::manifest::{
    CHROM_MANIFEST_FILE, ChromDatasetEntry, ChromManifest, canonical_chrom_label,
};
use datafusion_bio_function_vep::cache::schema::with_cache_identity_metadata;
use datafusion_bio_function_vep::parquet_cache::scan::ContextParquetShardWriter;
use datafusion_bio_function_vep::parquet_cache::write::{
    point_lookup_writer_properties, variation_output_schema,
};
use datafusion_distributed::display_plan_ascii;
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use crate::cache_metadata::preserve_root_metadata;
use crate::cache_scan_exec::{
    DistributedEnsemblTableProvider, EnsemblScanConfig, parse_cache_source_type,
};
use crate::translation_sift::{
    SIFT_POSITIONS_COLUMN, SiftPositionTableProvider, explode_sift_positions,
    translation_sift_output_schema,
};
use crate::variation_build_exec::{
    VariationBuildConfig, VariationBuildMeta, VepVariationBuildTableProvider,
    collect_variation_chunks_to_parquet, compress_warm_starts,
};
use crate::{TempFileGuard, build_coordinator_context, ensure_plan_uses_workers};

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
    /// The shard already existed and was kept; nothing was built.
    pub skipped: bool,
}

/// Rows per batch of the `translation_sift` plan. A row holds every position of
/// one translation (tens of KB, up to about 3 MB for TTN), so DataFusion's
/// default of 8192 rows would put hundreds of MB in each coordinator batch.
const SIFT_BATCH_ROWS: usize = 256;

/// A Parquet dataset written by `build-cache`, one directory per entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheEntity {
    Variation,
    Transcript,
    Exon,
    Regulatory,
    Motif,
    TranslationCore,
    TranslationSift,
}

impl CacheEntity {
    /// Output directory and `--entity` name.
    pub fn name(self) -> &'static str {
        match self {
            Self::Variation => "variation",
            Self::Transcript => "transcript",
            Self::Exon => "exon",
            Self::Regulatory => "regulatory",
            Self::Motif => "motif",
            Self::TranslationCore => "translation_core",
            Self::TranslationSift => "translation_sift",
        }
    }

    /// The raw Ensembl entity the dataset is built from.
    pub fn source_kind(self) -> EnsemblEntityKind {
        match self {
            Self::Variation => EnsemblEntityKind::Variation,
            Self::Transcript => EnsemblEntityKind::Transcript,
            Self::Exon => EnsemblEntityKind::Exon,
            Self::Regulatory => EnsemblEntityKind::RegulatoryFeature,
            Self::Motif => EnsemblEntityKind::MotifFeature,
            Self::TranslationCore | Self::TranslationSift => EnsemblEntityKind::Translation,
        }
    }

    /// `EnsemblScanConfig::entity_kind` of the raw scan, as workers parse it.
    fn source_name(self) -> &'static str {
        match self {
            Self::TranslationCore | Self::TranslationSift => "translation",
            other => other.name(),
        }
    }

    /// Resolve an `--entity` value. `translation` writes both translation
    /// datasets, as `vepyr.build_cache(entity="translation")` does.
    pub fn resolve(entity: &str) -> Result<Vec<Self>> {
        Ok(match entity.to_ascii_lowercase().as_str() {
            "variation" => vec![Self::Variation],
            "transcript" => vec![Self::Transcript],
            "exon" => vec![Self::Exon],
            "regulatory" => vec![Self::Regulatory],
            "motif" => vec![Self::Motif],
            "translation_core" => vec![Self::TranslationCore],
            "translation_sift" => vec![Self::TranslationSift],
            "translation" => vec![Self::TranslationCore, Self::TranslationSift],
            other => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported cache entity '{other}'; expected one of variation, transcript, \
                     exon, regulatory, motif, translation, translation_core, translation_sift"
                )));
            }
        })
    }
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

/// Build every dataset an `--entity` value names for one chromosome: one for
/// most entities, `translation_core` then `translation_sift` for `translation`.
///
/// Without `overwrite`, an entity naming several datasets builds the missing
/// ones and keeps the rest (`skipped` in the result), so an interrupted
/// `translation` build can be resumed. When every shard exists there is nothing
/// to build, and the call fails as it does for a single dataset.
#[allow(clippy::too_many_arguments)]
pub async fn build_distributed_cache(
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
) -> Result<Vec<DistributedCacheBuildResult>> {
    let targets = CacheEntity::resolve(entity)?;
    let exists = |target: &CacheEntity| {
        output_dir_and_shard(output_dir, target.name(), chrom)
            .1
            .exists()
    };
    let resume = !overwrite && !targets.iter().all(exists);
    let mut results = Vec::new();
    for target in targets {
        if resume && exists(&target) {
            results.push(keep_existing_shard(output_dir, target, chrom)?);
            continue;
        }
        results.push(
            build_distributed_cache_chrom(
                worker_urls,
                raw_cache_root,
                output_dir,
                target.name(),
                cache_source_type,
                chrom,
                partitions_per_task,
                expected_cache_version,
                overwrite,
                show_plan,
            )
            .await?,
        );
    }
    Ok(results)
}

/// `<output_dir>/<entity>` and the path of the `chrom` shard in it.
fn output_dir_and_shard(output_dir: &str, entity: &str, chrom: &str) -> (PathBuf, PathBuf) {
    let entity_dir = PathBuf::from(output_dir).join(entity);
    let shard_path = entity_dir.join(format!("{}.parquet", canonical_chrom_label(chrom)));
    (entity_dir, shard_path)
}

/// Report a finished shard that a resumed build keeps. Shards are renamed into
/// place complete, but the run may have stopped before it recorded this one, so
/// the manifest entry is written again. The dataset built in the same run
/// checks the shard's source, release and BAM policy (`preserve_root_metadata`).
fn keep_existing_shard(
    output_dir: &str,
    target: CacheEntity,
    chrom: &str,
) -> Result<DistributedCacheBuildResult> {
    let t0 = Instant::now();
    let (entity_dir, shard_path) = output_dir_and_shard(output_dir, target.name(), chrom);
    let unreadable = |e: String| {
        DataFusionError::Execution(format!(
            "Cannot keep the existing shard '{}': {e}; use --overwrite to rebuild it",
            shard_path.display()
        ))
    };
    let file = std::fs::File::open(&shard_path).map_err(|e| unreadable(e.to_string()))?;
    let file_bytes = file
        .metadata()
        .map_err(|e| unreadable(e.to_string()))?
        .len();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| unreadable(e.to_string()))?;
    let rows = usize::try_from(reader.metadata().file_metadata().num_rows())
        .map_err(|e| unreadable(e.to_string()))?;
    let cache_version = reader
        .schema()
        .metadata()
        .get(VEP_CACHE_VERSION_METADATA_KEY)
        .cloned()
        .ok_or_else(|| unreadable(format!("no {VEP_CACHE_VERSION_METADATA_KEY} metadata")))?;

    let manifest_chrom = canonical_chrom_label(chrom);
    let file_name = format!("{manifest_chrom}.parquet");
    let entry = ChromDatasetEntry::new(&manifest_chrom, &file_name, rows);
    update_manifest_atomic(&entity_dir, &manifest_chrom, Some(entry))?;
    log::info!("Keeping the existing shard '{}'", shard_path.display());

    Ok(DistributedCacheBuildResult {
        entity: target.name().to_string(),
        chrom: chrom.to_string(),
        cache_version,
        rows,
        file_bytes,
        total_s: t0.elapsed().as_secs_f64(),
        warm_pass_s: 0.0,
        write_pass_s: 0.0,
        output_path: shard_path.display().to_string(),
        skipped: true,
    })
}

/// Build one chromosome Parquet shard using `datafusion-distributed` to fan out
/// `EnsemblCacheScanExec` intra-chromosome partitions (`bgzf_partitions` for
/// `variation`, 1 Mb Storable files for the other entities) across all
/// `worker_urls` over Arrow Flight gRPC.
///
/// `entity` names one output dataset; use [`build_distributed_cache`] for
/// `translation`, which writes two.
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
    let target = match CacheEntity::resolve(entity)?.as_slice() {
        [one] => *one,
        _ => {
            return Err(DataFusionError::Plan(format!(
                "entity '{entity}' writes several datasets; build translation_core and \
                 translation_sift separately or use build_distributed_cache"
            )));
        }
    };
    let entity = target.name();
    let kind = target.source_kind();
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

    let (entity_dir, shard_path) = output_dir_and_shard(output_dir, entity, chrom);
    let file_name = format!("{manifest_chrom}.parquet");

    if shard_path.exists() && !overwrite {
        return Err(DataFusionError::Execution(format!(
            "Parquet shard '{}' already exists and --overwrite is not set",
            shard_path.display()
        )));
    }

    let mut scan_cfg = EnsemblScanConfig {
        raw_cache_root: raw_cache_root.to_string(),
        entity_kind: target.source_name().to_string(),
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

    // Root metadata first, like the single-node build: a destination converted
    // from another native cache is refused before any shard is touched.
    preserve_root_metadata(
        provider_schema.as_ref(),
        std::path::Path::new(raw_cache_root),
        std::path::Path::new(output_dir),
    )?;
    std::fs::create_dir_all(&entity_dir).map_err(|e| {
        DataFusionError::Execution(format!("Failed to create '{}': {e}", entity_dir.display()))
    })?;

    let table_name = "ensembl_src";
    if target == CacheEntity::TranslationSift {
        ctx.register_table(
            table_name,
            Arc::new(SiftPositionTableProvider::try_new(scan_cfg.clone())?),
        )?;
    } else {
        ctx.register_table(
            table_name,
            Arc::new(DistributedEnsemblTableProvider::try_new(scan_cfg.clone())?),
        )?;
    }

    let mut warm_pass_s = 0.0;
    let mut write_start = Instant::now();

    let rows = match target {
        CacheEntity::Variation => {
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
        CacheEntity::TranslationCore => {
            // Upstream `build_parquet_translation_core_chrom`: the dedup query,
            // projected to `translation_core_schema`. Selecting the target
            // columns above the query's ORDER BY keeps its row order and prunes
            // the prediction matrices at the worker scan.
            let target_schema = translation_core_schema(
                false,
                parse_cache_source_type(cache_source_type)?,
                &cache_version,
            );
            let columns: Vec<&str> = target_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            let frame = ctx
                .sql(&translation_dedup_query(table_name, &source_chrom))
                .await?
                .select_columns(&columns)?;
            let plan = frame.create_physical_plan().await?;
            // A plan that stayed in the coordinator would scan only task 0's
            // share of the Storable partitions and lose rows silently.
            ensure_plan_uses_workers(&plan, worker_urls.len())?;
            if show_plan {
                println!(
                    "=== Distributed Cache Export Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }
            // Upstream `project_batch_to_schema` + `attach_schema_metadata_to_batch`:
            // source metadata, then the target schema's, then the cache identity.
            let mut metadata = plan.schema().metadata().clone();
            metadata.extend(target_schema.metadata().clone());
            let out_schema = Arc::new(with_cache_identity_metadata(
                &Schema::new_with_metadata(target_schema.fields().clone(), metadata),
                cache_source_type,
                &cache_version,
            ));
            let stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
            write_context_stream(stream, out_schema, &shard_path).await?
        }
        CacheEntity::TranslationSift => {
            // Same uid map as the transcript shard: rank of the sorted unique
            // transcript `stable_id`s of this chromosome.
            let uid_map = distributed_transcript_uid_map(
                &ctx,
                &scan_cfg,
                &source_chrom,
                worker_urls.len(),
                show_plan,
                chrom,
            )
            .await?;
            {
                let state = ctx.state_ref();
                let mut state = state.write();
                let config = state.config().clone().with_batch_size(SIFT_BATCH_ROWS);
                *state.config_mut() = config;
            }
            let frame = ctx
                .sql(&translation_dedup_query(table_name, &source_chrom))
                .await?
                .select_columns(&["transcript_id", SIFT_POSITIONS_COLUMN])?;
            let plan = frame.create_physical_plan().await?;
            ensure_plan_uses_workers(&plan, worker_urls.len())?;
            if show_plan {
                println!(
                    "=== Distributed Cache Export Plan ({entity} {chrom}) ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }
            let out_schema = translation_sift_output_schema(
                plan.schema().metadata(),
                cache_source_type,
                &cache_version,
            );
            let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
            let tmp_guard = TempFileGuard::sibling_of(&shard_path);
            let mut writer: Option<ArrowWriter<std::fs::File>> = None;
            let mut last_key = None;
            let mut rows_written = 0usize;
            while let Some(batch) = stream.next().await {
                let out = explode_sift_positions(&batch?, &uid_map, &out_schema, &mut last_key)?;
                if out.num_rows() == 0 {
                    continue;
                }
                let w = match writer.as_mut() {
                    Some(w) => w,
                    None => {
                        // Upstream `write_sift_parquet`: no dictionary, page
                        // index, `key` declared as the sort column.
                        let props = point_lookup_writer_properties(&out_schema, &["key"]);
                        let file = std::fs::File::create(tmp_guard.path()).map_err(|e| {
                            DataFusionError::Execution(format!(
                                "create parquet '{}': {e}",
                                tmp_guard.path().display()
                            ))
                        })?;
                        writer.insert(ArrowWriter::try_new(
                            file,
                            Arc::clone(&out_schema),
                            Some(props),
                        )?)
                    }
                };
                w.write(&out)?;
                rows_written += out.num_rows();
            }
            if let Some(w) = writer {
                w.close()?;
                tmp_guard.persist(&shard_path)?;
            }
            rows_written
        }
        CacheEntity::Transcript
        | CacheEntity::Exon
        | CacheEntity::Regulatory
        | CacheEntity::Motif => {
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

            if kind == EnsemblEntityKind::Transcript {
                let tmp_guard = TempFileGuard::sibling_of(&shard_path);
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
                let uid_map = assign_transcript_uids(ids);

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
                        None => writer.insert(ContextParquetShardWriter::create(
                            tmp_guard.path(),
                            Arc::clone(&out_schema),
                        )?),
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
                write_context_stream(stream, out_schema, &shard_path).await?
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
        skipped: false,
    })
}

/// Stream query batches into upstream `ContextParquetShardWriter` (dictionary
/// encoding, zstd(3), 50k-row groups, no declared sort order) under
/// `out_schema`, through a temporary file renamed into place. Writes nothing
/// and returns 0 when the query yields no rows.
async fn write_context_stream(
    mut stream: datafusion::execution::SendableRecordBatchStream,
    out_schema: Arc<Schema>,
    shard_path: &std::path::Path,
) -> Result<usize> {
    let tmp_guard = TempFileGuard::sibling_of(shard_path);
    let mut writer: Option<ContextParquetShardWriter> = None;
    let mut rows_written = 0usize;
    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        if batch.num_rows() == 0 {
            continue;
        }
        let out_batch = RecordBatch::try_new(Arc::clone(&out_schema), batch.columns().to_vec())?;
        let w = match writer.as_mut() {
            Some(w) => w,
            None => writer.insert(ContextParquetShardWriter::create(
                tmp_guard.path(),
                Arc::clone(&out_schema),
            )?),
        };
        w.write(&out_batch)?;
        rows_written += out_batch.num_rows();
    }
    if let Some(w) = writer {
        w.finish()?;
        tmp_guard.persist(shard_path)?;
    }
    Ok(rows_written)
}

/// Dense `transcript_uid` per transcript `stable_id`: its rank among the sorted
/// unique ids (upstream `assign_transcript_uids` over `load_transcript_uid_map`).
fn assign_transcript_uids(mut ids: Vec<String>) -> HashMap<String, u32> {
    ids.sort_unstable();
    ids.dedup();
    ids.into_iter()
        .enumerate()
        .map(|(i, id)| (id, i as u32))
        .collect()
}

/// The `transcript_uid` map of one chromosome, from a distributed scan of the
/// transcript entity (`SELECT DISTINCT stable_id`), so `translation_sift` keys
/// agree with the `transcript_uid` column of the transcript shard.
async fn distributed_transcript_uid_map(
    ctx: &datafusion::prelude::SessionContext,
    translation_scan: &EnsemblScanConfig,
    source_chrom: &str,
    num_workers: usize,
    show_plan: bool,
    chrom: &str,
) -> Result<HashMap<String, u32>> {
    let mut tx_cfg = translation_scan.clone();
    tx_cfg.entity_kind = CacheEntity::Transcript.source_name().to_string();
    tx_cfg.projection = None;
    tx_cfg.preserve_sort_order = false;
    ctx.register_table(
        "transcript_ids",
        Arc::new(DistributedEnsemblTableProvider::try_new(tx_cfg)?),
    )?;
    let frame = ctx
        .sql(&format!(
            "SELECT DISTINCT stable_id FROM transcript_ids WHERE chrom = '{}'",
            sql_escape_literal(source_chrom)
        ))
        .await?;
    let plan = frame.create_physical_plan().await?;
    // A missing transcript would fail the build; a plan left in the coordinator
    // would miss most of them, so refuse it up front with a clear message.
    ensure_plan_uses_workers(&plan, num_workers)?;
    if show_plan {
        println!(
            "=== Distributed Transcript UID Plan (translation_sift {chrom}) ===\n{}",
            display_plan_ascii(plan.as_ref(), false)
        );
    }
    let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let col = batch.column(0);
        for row in 0..batch.num_rows() {
            if let Some(id) = string_col_value(col.as_ref(), "stable_id", row)? {
                ids.push(id.to_string());
            }
        }
    }
    Ok(assign_transcript_uids(ids))
}

fn sql_escape_literal(value: &str) -> String {
    value.replace('\'', "''")
}

/// Upstream `datafusion-bio-function-vep` translation dedup query
/// (`cache::build::build_translation_dedup_query_with_where_clause`, private
/// there), for one chromosome.
///
/// Ensembl VEP keeps the first copy of a transcript duplicated across 1 Mb
/// cache regions over a region-ordered feature list, so the lowest source
/// region wins; the start-region preference is the fallback for source names
/// that do not parse. The outer ORDER BY gives the shard a total order (one row
/// per `(chrom, transcript_id)`), which the distributed plan keeps with a
/// sort-preserving merge.
fn translation_dedup_query(table_name: &str, source_chrom: &str) -> String {
    let region_start = format!(
        "(CAST(FLOOR((start - 1) / {VEP_CACHE_REGION_SIZE_BP}.0) AS BIGINT) * {VEP_CACHE_REGION_SIZE_BP} + 1)"
    );
    let region_end = format!("({region_start} + {VEP_CACHE_REGION_SIZE_BP} - 1)");
    let source_pref = format!(
        "CASE WHEN source_file LIKE CONCAT('%/', CAST({region_start} AS VARCHAR), '-', CAST({region_end} AS VARCHAR), '.gz') THEN 0 ELSE 1 END"
    );
    let source_region_start =
        "TRY_CAST(REGEXP_REPLACE(source_file, '^.*/([0-9]+)-[0-9]+\\.gz$', '$1') AS BIGINT)";
    let chrom = sql_escape_literal(source_chrom);
    format!(
        "SELECT * FROM (\
            SELECT *, ROW_NUMBER() OVER (\
                PARTITION BY chrom, transcript_id \
                ORDER BY {source_region_start} NULLS LAST, {source_pref}, cdna_coding_start NULLS LAST, source_file\
            ) AS _rn \
            FROM {table_name} WHERE chrom = '{chrom}'\
        ) WHERE _rn = 1 \
        ORDER BY chrom, transcript_id"
    )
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translation_expands_to_both_translation_datasets() {
        assert_eq!(
            CacheEntity::resolve("translation").unwrap(),
            vec![CacheEntity::TranslationCore, CacheEntity::TranslationSift]
        );
        for entity in [CacheEntity::TranslationCore, CacheEntity::TranslationSift] {
            assert_eq!(CacheEntity::resolve(entity.name()).unwrap(), vec![entity]);
            assert_eq!(entity.source_kind(), EnsemblEntityKind::Translation);
            // Workers parse the raw scan kind, so it stays `translation`.
            assert_eq!(entity.source_name(), "translation");
        }
        assert!(CacheEntity::resolve("translations").is_err());
    }

    #[test]
    fn transcript_uids_rank_sorted_unique_ids() {
        let uids = assign_transcript_uids(vec!["ENST2".into(), "ENST10".into(), "ENST2".into()]);
        assert_eq!(uids.len(), 2);
        // Byte order, as DataFusion's ORDER BY transcript_id sorts.
        assert_eq!(uids["ENST10"], 0);
        assert_eq!(uids["ENST2"], 1);
    }

    #[test]
    fn translation_dedup_query_is_chrom_scoped_and_ordered() {
        let sql = translation_dedup_query("tl", "2'2");
        assert!(sql.contains("FROM tl WHERE chrom = '2''2'"), "{sql}");
        assert!(sql.ends_with("ORDER BY chrom, transcript_id"), "{sql}");
        assert!(sql.contains("PARTITION BY chrom, transcript_id"), "{sql}");
    }
}
