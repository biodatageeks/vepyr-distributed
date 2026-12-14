//! Distributed `ExecutionPlan` for intra-chromosome balanced VEPYR annotation
//! on top of `datafusion-distributed`.
//!
//! Each remote worker receives one or more byte-balanced genomic sub-regions
//! computed by `balance_partitions` from the VCF's `.tbi` index, invokes
//! `datafusion-bio-function-vep`'s `annotate_vep()` with the exact `regions`
//! restriction, formats VCF body chunks on the worker, and streams them back to
//! the coordinator over Arrow Flight gRPC.

use arrow::array::{Array, BinaryArray, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_bio_format_core::metadata::{
    VCF_FORMAT_KEYS_COLUMN, VCF_INFO_KEYS_COLUMN, VCF_RAW_INFO_COLUMN, VCF_SAMPLE_NAMES_KEY,
};
use datafusion_bio_format_vcf::header_builder::{build_vcf_column_header, header_file_format};
use datafusion_bio_format_vcf::serializer::batch_to_vcf_lines_for_file_format;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_function_vep::register_vep_functions;

const VEP_SOURCE_FIELD_NAME_KEY: &str = "bio.vep.source_field_name";

fn source_field_name(field: &Field) -> &str {
    field
        .metadata()
        .get(VEP_SOURCE_FIELD_NAME_KEY)
        .map(String::as_str)
        .unwrap_or_else(|| field.name().as_str())
}
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedTaskContext,
    ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Formatter};
use std::sync::Arc;

use crate::TempDirGuard;
use crate::bgzf::{BGZF_LEVEL, BgzfEncoder};
use crate::partitioner::BalancedPartitionSpec;

/// Nested FORMAT column `VcfTableProvider` uses for multisample input.
const GENOTYPES_COLUMN: &str = "genotypes";

/// Output schema for `VepAnnotateExec`: pre-formatted VCF body chunks tagged
/// with `(partition_idx, chunk_seq)` for deterministic reassembly on the
/// coordinator over Arrow Flight gRPC.
pub fn vcf_chunk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("partition_idx", DataType::UInt32, false),
        Field::new("chunk_seq", DataType::UInt32, false),
        Field::new("vcf_body", DataType::Binary, false),
        Field::new("row_count", DataType::UInt64, false),
    ]))
}

/// How workers compress the VCF body chunks they send to the coordinator.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BodyCodec {
    /// One zstd frame per chunk (level 1). Used for `.vcf.zst` and plain `.vcf`
    /// output.
    #[default]
    Zstd,
    /// Complete BGZF blocks per chunk, so the coordinator can write `.vcf.gz`
    /// by concatenation.
    Bgzf,
}

impl BodyCodec {
    fn is_zstd(&self) -> bool {
        *self == BodyCodec::Zstd
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VepAnnotateConfig {
    pub vcf_path: String,
    pub cache_dir: String,
    pub fasta_path: Option<String>,
    pub options_json: String,
    /// Number of local engine workers (`workers` inside `annotate_vep`) per partition execution.
    pub local_workers: usize,
    /// Desired number of distributed tasks (= cluster nodes) for `datafusion-distributed`.
    pub desired_tasks: usize,
    /// How many concurrent partitions each remote task executes.
    pub partitions_per_task: usize,
    /// Compression of the VCF body chunks sent to the coordinator. Left out of
    /// the plan when it is the default, so plans for `.vcf` and `.vcf.zst`
    /// output keep their earlier shape.
    #[serde(default, skip_serializing_if = "BodyCodec::is_zstd")]
    pub body_codec: BodyCodec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct VepAnnotatePayload {
    config: VepAnnotateConfig,
    /// `tasks[task_idx][local_partition]` -> list of balanced partitions handled by that slot.
    tasks: Vec<Vec<Vec<BalancedPartitionSpec>>>,
}

/// Custom leaf `ExecutionPlan` distributed by `datafusion-distributed`.
#[derive(Debug, Clone)]
pub struct VepAnnotateExec {
    pub config: VepAnnotateConfig,
    /// Before `scale_up_leaf_node`, holds all balanced partitions in `all_partitions`.
    pub all_partitions: Vec<BalancedPartitionSpec>,
    /// Populated by `scale_up_leaf_node`: `tasks[task_idx][local_part] = Vec<BalancedPartitionSpec>`.
    pub tasks: Vec<Vec<Vec<BalancedPartitionSpec>>>,
    plan_properties: Arc<PlanProperties>,
}

impl VepAnnotateExec {
    pub fn new(config: VepAnnotateConfig, all_partitions: Vec<BalancedPartitionSpec>) -> Self {
        let local_parts = config.partitions_per_task.max(1);
        let default_tasks = vec![split_round_robin(&all_partitions, local_parts)];
        let schema = vcf_chunk_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(local_parts),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            config,
            all_partitions,
            tasks: default_tasks,
            plan_properties,
        }
    }

    pub fn with_scaled_tasks(
        config: VepAnnotateConfig,
        tasks: Vec<Vec<Vec<BalancedPartitionSpec>>>,
    ) -> Self {
        let local_parts = tasks.first().map(|t| t.len()).unwrap_or(1).max(1);
        let schema = vcf_chunk_schema();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(local_parts),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            config,
            all_partitions: Vec::new(),
            tasks,
            plan_properties,
        }
    }

    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        let payload = VepAnnotatePayload {
            config: self.config.clone(),
            tasks: self.tasks.clone(),
        };
        serde_json::to_vec(&payload)
            .map_err(|e| proto_error(format!("Failed to serialize VepAnnotateExec: {e}")))
    }

    pub fn decode_payload(buf: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
        let payload: VepAnnotatePayload = serde_json::from_slice(buf)
            .map_err(|e| proto_error(format!("Failed to deserialize VepAnnotateExec: {e}")))?;
        Ok(Arc::new(Self::with_scaled_tasks(
            payload.config,
            payload.tasks,
        )))
    }
}

fn split_round_robin(
    items: &[BalancedPartitionSpec],
    buckets: usize,
) -> Vec<Vec<BalancedPartitionSpec>> {
    let n = buckets.max(1);
    let mut out: Vec<Vec<BalancedPartitionSpec>> = (0..n).map(|_| Vec::new()).collect();
    for (i, item) in items.iter().enumerate() {
        out[i % n].push(item.clone());
    }
    out
}

impl DisplayAs for VepAnnotateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        let total_specs: usize = if !self.all_partitions.is_empty() {
            self.all_partitions.len()
        } else {
            self.tasks
                .iter()
                .flat_map(|t| t.iter())
                .map(|s| s.len())
                .sum()
        };
        write!(
            f,
            "VepAnnotateExec(vcf={}, tasks={}, partitions_per_task={}, specs={}, local_workers={})",
            self.config.vcf_path,
            self.tasks.len(),
            self.config.partitions_per_task,
            total_specs,
            self.config.local_workers
        )
    }
}

impl ExecutionPlan for VepAnnotateExec {
    fn name(&self) -> &str {
        "VepAnnotateExec"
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
        let task_idx = dist_ctx.task_index;
        let task_slots = self.tasks.get(task_idx).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "VepAnnotateExec task_index {task_idx} out of range (tasks={})",
                self.tasks.len()
            ))
        })?;
        let specs = task_slots
            .get(partition)
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "VepAnnotateExec partition {partition} out of range for task {task_idx} (slots={})",
                    task_slots.len()
                ))
            })?
            .clone();
        let config = self.config.clone();
        let out_schema = vcf_chunk_schema();

        let mut builder = RecordBatchReceiverStreamBuilder::new(out_schema, 4);
        let tx = builder.tx();

        // Stream each batch's compressed VCF chunk as soon as `annotate_vep`
        // produces it (true per-batch pipelining, O(batch) worker RAM, panic
        // propagation, and clean cancellation on consumer drop).
        builder.spawn(async move {
            for spec in specs {
                if let Err(e) = annotate_one_partition(&config, &spec, &tx).await {
                    let _ = tx.send(Err(e)).await;
                    return Ok(());
                }
                if tx.is_closed() {
                    return Ok(());
                }
            }
            Ok(())
        });

        Ok(builder.build())
    }
}

/// TableProvider wrapper so `VepAnnotateExec` can be planned via a standard
/// `SessionContext::read_table(...)` / SQL query in `datafusion-distributed`.
#[derive(Debug)]
pub struct VepAnnotateTableProvider {
    config: VepAnnotateConfig,
    partitions: Vec<BalancedPartitionSpec>,
}

impl VepAnnotateTableProvider {
    pub fn new(config: VepAnnotateConfig, partitions: Vec<BalancedPartitionSpec>) -> Self {
        Self { config, partitions }
    }
}

#[async_trait]
impl TableProvider for VepAnnotateTableProvider {
    fn schema(&self) -> SchemaRef {
        vcf_chunk_schema()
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
        Ok(Arc::new(VepAnnotateExec::new(
            self.config.clone(),
            self.partitions.clone(),
        )))
    }
}

/// `datafusion-distributed` desired task-count handler for `VepAnnotateExec`.
pub fn vep_annotate_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let exec = ev.plan.downcast_ref::<VepAnnotateExec>()?;
    let desired = exec.config.desired_tasks.max(1);
    let nz = std::num::NonZeroUsize::new(desired)?;
    Some(Ok(DesiredTaskCountEventResponse::exact(nz, desired as f64)))
}

/// `datafusion-distributed` scale-up handler: distributes the balanced
/// intra-chromosome partitions across `ev.task_count` remote tasks using
/// greedy byte-balanced assignment (so every remote node gets an equal byte
/// budget, and within each task partitions are spread across `partitions_per_task`).
pub fn vep_annotate_scale_up_leaf_node_handler(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<VepAnnotateExec>()?;
    let task_count = ev.task_count.max(1);
    let per_task = exec.config.partitions_per_task.max(1);

    // Greedy load-balanced assignment of balanced partitions across tasks
    // (preserves global `partition_idx` in each spec for exact deterministic ordering).
    let mut task_loads: Vec<u64> = vec![0; task_count];
    let mut per_task_specs: Vec<Vec<BalancedPartitionSpec>> =
        (0..task_count).map(|_| Vec::new()).collect();

    let mut sorted = if !exec.all_partitions.is_empty() {
        exec.all_partitions.clone()
    } else {
        // Fallback when re-scaling an already-scaled or decoded node whose
        // `all_partitions` was cleared; never silently drop scheduled partitions.
        exec.tasks
            .iter()
            .flat_map(|slots| slots.iter().flat_map(|slot| slot.iter().cloned()))
            .collect()
    };
    sorted.sort_by_key(|a| std::cmp::Reverse(a.estimated_bytes));

    for spec in sorted {
        let min_t = task_loads
            .iter()
            .enumerate()
            .min_by_key(|&(_, load)| load)
            .map(|(i, _)| i)
            .unwrap_or(0);
        task_loads[min_t] += spec.estimated_bytes.max(1);
        per_task_specs[min_t].push(spec);
    }

    // Within each task, sort by `partition_idx` so same-contig ranges stay
    // adjacent (maximizing Parquet cache & transcript context locality!), then
    // distribute across `partitions_per_task` local execution streams.
    let tasks: Vec<Vec<Vec<BalancedPartitionSpec>>> = per_task_specs
        .into_iter()
        .map(|mut specs| {
            specs.sort_by_key(|s| s.partition_idx);
            let mut slots: Vec<Vec<BalancedPartitionSpec>> =
                (0..per_task).map(|_| Vec::new()).collect();
            let chunk = specs.len().div_ceil(per_task).max(1);
            for (idx, s) in specs.into_iter().enumerate() {
                let slot = (idx / chunk).min(per_task - 1);
                slots[slot].push(s);
            }
            slots
        })
        .collect();

    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        VepAnnotateExec::with_scaled_tasks(exec.config.clone(), tasks),
    ))))
}

/// Run `datafusion-bio-function-vep`'s `annotate_vep()` on a remote worker for
/// one balanced partition spec (exact `regions` filter), format VCF body bytes,
/// and stream compressed Arrow `RecordBatch` chunks immediately via `tx`.
async fn annotate_one_partition(
    config: &VepAnnotateConfig,
    spec: &BalancedPartitionSpec,
    tx: &tokio::sync::mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    let mut opts: Value = serde_json::from_str(&config.options_json).map_err(|e| {
        DataFusionError::Execution(format!("Invalid options_json in VepAnnotateExec: {e}"))
    })?;
    let obj = opts
        .as_object_mut()
        .ok_or_else(|| DataFusionError::Execution("options_json must be a JSON object".into()))?;

    obj.insert("cache_format".to_string(), json!("parquet"));
    obj.insert("workers".to_string(), json!(config.local_workers.max(1)));
    if let Some(ref fasta) = config.fasta_path {
        obj.insert("reference_fasta_path".to_string(), json!(fasta));
    }

    let regions_json: Vec<Value> = spec
        .regions
        .iter()
        .map(|r| {
            let mut m = serde_json::Map::new();
            m.insert("chrom".to_string(), json!(r.chrom));
            if let Some(s) = r.start {
                m.insert("start".to_string(), json!(s));
            }
            if let Some(e) = r.end {
                m.insert("end".to_string(), json!(e));
            }
            Value::Object(m)
        })
        .collect();
    obj.insert("regions".to_string(), Value::Array(regions_json));
    let final_options_json = serde_json::to_string(&opts)
        .map_err(|e| DataFusionError::Execution(format!("Serialize options_json failed: {e}")))?;

    let local_cfg = SessionConfig::new().with_target_partitions(config.local_workers.max(1));
    let ctx = SessionContext::new_with_config(local_cfg);
    register_vep_functions(&ctx);

    let preserve_record_layout = opts
        .get("preserve_record_layout")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let vcf_provider = VcfTableProvider::new(config.vcf_path.clone(), None, None, None, false)?;
    let vcf_provider = match vcf_provider.with_record_layout() {
        Ok(p) => p,
        Err(e) if preserve_record_layout => {
            return Err(DataFusionError::Execution(format!(
                "Failed to enable preserve_record_layout on '{}': {e}",
                config.vcf_path
            )));
        }
        Err(e) => {
            log::warn!(
                "with_record_layout() unavailable for '{}' ({e}); falling back to standard VCF layout",
                config.vcf_path
            );
            VcfTableProvider::new(config.vcf_path.clone(), None, None, None, false)?
        }
    };
    let vcf_schema = vcf_provider.schema();
    ctx.register_table("vcf", Arc::new(vcf_provider))?;

    // Derive VCF info/format/sample field lists from input VCF schema metadata
    // identically to `vcf_sink.rs`.
    let core_cols: HashSet<&str> = [
        "chrom",
        "start",
        "end",
        "id",
        "ref",
        "alt",
        "qual",
        "filter",
        VCF_RAW_INFO_COLUMN,
        VCF_INFO_KEYS_COLUMN,
        VCF_FORMAT_KEYS_COLUMN,
    ]
    .into_iter()
    .collect();

    let sample_names = input_sample_names(&vcf_schema)?;

    let mut info_fields: Vec<String> = Vec::new();
    let mut format_fields: Vec<String> = Vec::new();
    let mut seen_format: HashSet<String> = HashSet::new();

    for field in vcf_schema.fields() {
        let name = field.name().as_str();
        if core_cols.contains(name) {
            continue;
        }
        match field
            .metadata()
            .get("bio.vcf.field.field_type")
            .map(String::as_str)
        {
            Some("INFO") => {
                if name != "CSQ" {
                    info_fields.push(name.to_string());
                }
            }
            Some("FORMAT") => {
                let tag = field
                    .metadata()
                    .get("bio.vcf.field.format_id")
                    .cloned()
                    .unwrap_or_else(|| name.to_string());
                if seen_format.insert(tag.clone()) {
                    format_fields.push(tag);
                }
            }
            _ => {}
        }
    }

    // Multisample inputs keep FORMAT data in a nested `genotypes` struct (one
    // child per FORMAT tag, a list per sample) instead of top-level FORMAT
    // columns. The serializer reads it from there given the tags, so project
    // the struct and take the tags from its children; without this every
    // sample column is dropped.
    let genotypes_column = vcf_schema
        .field_with_name(GENOTYPES_COLUMN)
        .ok()
        .and_then(|field| match field.data_type() {
            DataType::Struct(children) => Some(children.clone()),
            _ => None,
        });
    if let Some(children) = &genotypes_column {
        for child in children {
            if seen_format.insert(child.name().clone()) {
                format_fields.push(child.name().clone());
            }
        }
    }

    // The coordinator's `#CHROM` line declares FORMAT and the samples whenever
    // the input names samples. Without FORMAT fields to write (no
    // `##FORMAT` declarations), records would silently lose those columns.
    if !sample_names.is_empty() && format_fields.is_empty() {
        return Err(DataFusionError::Execution(format!(
            "'{}' names {} sample(s) but declares no FORMAT fields, so its sample columns \
             cannot be written; add the ##FORMAT header lines",
            config.vcf_path,
            sample_names.len()
        )));
    }

    let file_format = header_file_format(&vcf_schema);
    let coord_zero_based = vcf_schema
        .metadata()
        .get("bio.coordinate_system_zero_based")
        .is_some_and(|v| v == "true");

    let annotate_call = format!(
        "annotate_vep('vcf', '{}', 'parquet', '{}')",
        config.cache_dir.replace('\'', "''"),
        final_options_json.replace('\'', "''"),
    );

    // Inspect schema from annotate_vep() to map renamed input fields back
    let probe_df = ctx.sql(&format!("SELECT * FROM {annotate_call}")).await?;
    let probe_schema = probe_df.schema().as_arrow().clone();

    let engine_names: HashMap<String, String> = probe_schema
        .fields()
        .iter()
        .filter(|f| f.metadata().contains_key(VEP_SOURCE_FIELD_NAME_KEY))
        .map(|f| (source_field_name(f).to_string(), f.name().clone()))
        .collect();
    let engine_name = |name: &str| {
        engine_names
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_string())
    };

    let mut projection: Vec<String> = Vec::new();
    for c in [
        "chrom", "start", "end", "id", "ref", "alt", "qual", "filter",
    ] {
        if probe_schema.index_of(c).is_ok() {
            projection.push(c.to_string());
        }
    }
    for c in [
        VCF_RAW_INFO_COLUMN,
        VCF_INFO_KEYS_COLUMN,
        VCF_FORMAT_KEYS_COLUMN,
    ] {
        if probe_schema.index_of(c).is_ok() {
            projection.push(c.to_string());
        }
    }
    for f in &info_fields {
        let en = engine_name(f);
        if probe_schema.index_of(&en).is_ok() && !projection.contains(&en) {
            projection.push(en);
        }
    }
    for field in vcf_schema.fields() {
        if field
            .metadata()
            .get("bio.vcf.field.field_type")
            .map(String::as_str)
            == Some("FORMAT")
        {
            let en = engine_name(field.name());
            if probe_schema.index_of(&en).is_ok() && !projection.contains(&en) {
                projection.push(en);
            }
        }
    }
    if genotypes_column.is_some() {
        let en = engine_name(GENOTYPES_COLUMN);
        if probe_schema.index_of(&en).is_ok() && !projection.contains(&en) {
            projection.push(en);
        }
    }
    if probe_schema.index_of("CSQ").is_ok() && !projection.iter().any(|p| p == "CSQ") {
        projection.push("CSQ".to_string());
    }

    let select_list = projection
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {annotate_call}");

    let mut vcf_info_fields = info_fields;
    vcf_info_fields.push("CSQ".to_string());

    let df = ctx.sql(&sql).await?;
    let mut stream = df.execute_stream().await?;

    let mut chunk_seq: u32 = 0;
    let out_schema = vcf_chunk_schema();
    let mut bgzf_encoder =
        match config.body_codec {
            BodyCodec::Zstd => None,
            BodyCodec::Bgzf => Some(BgzfEncoder::new(BGZF_LEVEL).map_err(|e| {
                DataFusionError::Execution(format!("Create BGZF encoder failed: {e}"))
            })?),
        };

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = restore_input_columns(batch)?;
        let row_count = batch.num_rows() as u64;
        let lines = batch_to_vcf_lines_for_file_format(
            &batch,
            &vcf_info_fields,
            &format_fields,
            &sample_names,
            coord_zero_based,
            &file_format,
        )?;
        let mut bytes = Vec::with_capacity(lines.iter().map(|l| l.line.len() + 1).sum());
        for l in &lines {
            bytes.extend_from_slice(l.line.as_bytes());
            bytes.push(b'\n');
        }
        // Compress the VCF body chunk before sending it over Arrow Flight gRPC
        // to cut network traffic and coordinator memory: zstd level 1 frames
        // (~20x, >2 GB/s), or BGZF blocks the coordinator concatenates as-is.
        let compressed = match bgzf_encoder.as_mut() {
            None => zstd::bulk::compress(&bytes, 1).map_err(|e| {
                DataFusionError::Execution(format!("zstd compress VCF chunk failed: {e}"))
            })?,
            Some(encoder) => {
                let mut out = Vec::new();
                encoder.encode(&bytes, &mut out).map_err(|e| {
                    DataFusionError::Execution(format!("BGZF compress VCF chunk failed: {e}"))
                })?;
                out
            }
        };
        let chunk_batch = RecordBatch::try_new(
            Arc::clone(&out_schema),
            vec![
                Arc::new(UInt32Array::from(vec![spec.partition_idx])),
                Arc::new(UInt32Array::from(vec![chunk_seq])),
                Arc::new(BinaryArray::from_vec(vec![compressed.as_slice()])),
                Arc::new(UInt64Array::from(vec![row_count])),
            ],
        )?;
        chunk_seq += 1;
        if tx.send(Ok(chunk_batch)).await.is_err() {
            return Ok(());
        }
    }

    Ok(())
}

/// Restore original VCF input column names (if `annotate_vep()` prefixed a
/// colliding input field name) and strip any pre-existing `CSQ` entry from
/// `VCF_INFO_KEYS_COLUMN`.
fn restore_input_columns(batch: RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
    let mut cols: Vec<Arc<dyn Array>> = Vec::with_capacity(batch.num_columns());
    let mut changed = false;

    for (idx, field) in schema.fields().iter().enumerate() {
        let col = Arc::clone(batch.column(idx));
        if field.metadata().contains_key(VEP_SOURCE_FIELD_NAME_KEY) {
            let orig = source_field_name(field).to_string();
            let mut new_field = (**field).clone().with_name(orig);
            let mut meta = new_field.metadata().clone();
            meta.remove(VEP_SOURCE_FIELD_NAME_KEY);
            new_field = new_field.with_metadata(meta);
            fields.push(Arc::new(new_field));
            cols.push(col);
            changed = true;
        } else if field.name() == VCF_INFO_KEYS_COLUMN {
            if let Some(keys) = col.as_any().downcast_ref::<StringArray>() {
                let has_csq = keys
                    .iter()
                    .flatten()
                    .any(|s| s.split(';').any(|k| k == "CSQ"));
                if has_csq {
                    let stripped: StringArray = keys
                        .iter()
                        .map(|opt| {
                            opt.map(|s| {
                                s.split(';')
                                    .filter(|k| *k != "CSQ")
                                    .collect::<Vec<_>>()
                                    .join(";")
                            })
                        })
                        .collect();
                    fields.push(Arc::clone(field));
                    cols.push(Arc::new(stripped));
                    changed = true;
                    continue;
                }
            }
            fields.push(Arc::clone(field));
            cols.push(col);
        } else {
            fields.push(Arc::clone(field));
            cols.push(col);
        }
    }

    if !changed {
        return Ok(batch);
    }
    let new_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new(new_schema, cols)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Sample names of an input VCF, from its `VcfTableProvider` schema metadata.
/// An input without samples has none; metadata that is present but not a JSON
/// list of names is an error, so the header and records cannot disagree.
pub fn input_sample_names(schema: &Schema) -> Result<Vec<String>> {
    match schema.metadata().get(VCF_SAMPLE_NAMES_KEY) {
        None => Ok(Vec::new()),
        Some(json) => serde_json::from_str(json).map_err(|e| {
            DataFusionError::Execution(format!(
                "Invalid VCF sample names metadata ({VCF_SAMPLE_NAMES_KEY}): {e}"
            ))
        }),
    }
}

/// Build the output VCF header text: the source header lines from
/// `annotation_header_lines`, then the `CSQ` declaration, then the `#CHROM`
/// column line (with `FORMAT` and the sample names when the input has
/// samples), each ending in a newline.
///
/// `annotation_header_lines` returns only `##` meta lines; the upstream VCF
/// writer adds the column line itself, so it is built here the same way.
pub fn build_output_header(
    header_lines: &[String],
    csq_description: &str,
    sample_names: &[String],
) -> Vec<u8> {
    let mut column_line: Option<&str> = None;
    let mut out = String::new();
    for line in header_lines {
        if line.starts_with("#CHROM") {
            column_line = Some(line);
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push_str(&format!(
        "##INFO=<ID=CSQ,Number=.,Type=String,Description=\"{csq_description}\">\n"
    ));
    match column_line {
        Some(line) => out.push_str(line),
        None => out.push_str(&build_vcf_column_header(sample_names)),
    }
    out.push('\n');
    out.into_bytes()
}

/// Stream zstd-compressed VCF body chunks arriving from Arrow Flight workers
/// directly into per-partition temporary files (O(1) coordinator RAM even for a
/// 30 GB whole-genome VCF!), then replay in exact `(partition_idx, chunk_seq)`
/// order into `writer` while computing the canonical SHA-256 of uncompressed
/// VCF body lines.
#[derive(Debug)]
pub struct StreamVcfStats {
    pub total_rows: u64,
    pub body_bytes: u64,
    pub wire_zstd_bytes: u64,
    pub body_sha256: Option<String>,
    pub flight_exec_s: f64,
    pub assemble_s: f64,
}

/// Stream remote Arrow Flight `VepAnnotateExec` batches (`zstd`-compressed VCF
/// body chunks) directly into per-partition temporary files (O(1) coordinator
/// RAM even for a 30 GB whole-genome VCF!), then replay in exact `partition_idx`
/// order into `writer`.
///
/// When `zstd_passthrough` is `true`, each worker's already-valid RFC 8878 zstd
/// frames are concatenated directly into `writer` with **zero decompression and
/// zero recompression** on the coordinator.
pub async fn stream_vcf_chunks_to_writer<W: std::io::Write + ?Sized>(
    mut stream: SendableRecordBatchStream,
    writer: &mut W,
    zstd_passthrough: bool,
) -> Result<StreamVcfStats> {
    use std::collections::BTreeMap;
    use std::fs::{self, File};
    use std::io::{BufWriter, Write};
    use std::time::Instant;

    let t_flight = Instant::now();
    let spool_guard = TempDirGuard::create("vepyr_dist_spool")?;
    let tmp_dir = spool_guard.path();

    let mut part_files: BTreeMap<u32, BufWriter<File>> = BTreeMap::new();
    let mut expected_seq: BTreeMap<u32, u32> = BTreeMap::new();
    let mut total_rows: u64 = 0;
    let mut total_compressed_bytes: u64 = 0;

    while let Some(batch_res) = stream.next().await {
        let batch = batch_res?;
        let pids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| DataFusionError::Execution("expected UInt32 partition_idx".into()))?;
        let seqs = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| DataFusionError::Execution("expected UInt32 chunk_seq".into()))?;
        let bodies = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| DataFusionError::Execution("expected Binary vcf_body".into()))?;
        let rows = batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| DataFusionError::Execution("expected UInt64 row_count".into()))?;

        for i in 0..batch.num_rows() {
            let pid = pids.value(i);
            let seq = seqs.value(i);
            let exp = expected_seq.entry(pid).or_insert(0);
            if seq != *exp {
                return Err(DataFusionError::Execution(format!(
                    "Out-of-order or missing VCF chunk for partition_idx={pid}: expected chunk_seq={}, got {seq}",
                    *exp
                )));
            }
            *exp += 1;

            let comp = bodies.value(i);
            total_rows += rows.value(i);
            total_compressed_bytes += comp.len() as u64;

            let w = match part_files.get_mut(&pid) {
                Some(existing) => existing,
                None => {
                    let p = tmp_dir.join(format!("part_{pid:06}.zst"));
                    let f = File::create(&p).map_err(|e| {
                        DataFusionError::Execution(format!("Create spool file failed: {e}"))
                    })?;
                    part_files.insert(pid, BufWriter::with_capacity(256 * 1024, f));
                    part_files.get_mut(&pid).unwrap()
                }
            };
            if !zstd_passthrough {
                let len = u32::try_from(comp.len()).map_err(|_| {
                    DataFusionError::Execution(format!(
                        "Compressed VCF chunk length {} exceeds u32::MAX",
                        comp.len()
                    ))
                })?;
                w.write_all(&len.to_le_bytes()).map_err(|e| {
                    DataFusionError::Execution(format!("Write spool len failed: {e}"))
                })?;
            }
            w.write_all(comp)
                .map_err(|e| DataFusionError::Execution(format!("Write spool data failed: {e}")))?;
        }
    }

    let ordered_pids: Vec<u32> = part_files.keys().copied().collect();
    for mut w in part_files.into_values() {
        w.flush()
            .map_err(|e| DataFusionError::Execution(format!("Flush spool failed: {e}")))?;
    }
    let flight_exec_s = t_flight.elapsed().as_secs_f64();

    let t_asm = Instant::now();
    let spool_paths: Vec<std::path::PathBuf> = ordered_pids
        .iter()
        .map(|pid| tmp_dir.join(format!("part_{pid:06}.zst")))
        .collect();
    let (body_bytes, body_sha256) = if zstd_passthrough {
        for p in &spool_paths {
            let mut f = File::open(p)
                .map_err(|e| DataFusionError::Execution(format!("Open spool failed: {e}")))?;
            std::io::copy(&mut f, writer).map_err(|e| {
                DataFusionError::Execution(format!("Copy zstd spool frame failed: {e}"))
            })?;
            let _ = fs::remove_file(p);
        }
        (0, None)
    } else {
        let (bytes, sha256) = write_plain_body(&spool_paths, writer)?;
        (bytes, Some(sha256))
    };
    drop(spool_guard);
    let assemble_s = t_asm.elapsed().as_secs_f64();

    Ok(StreamVcfStats {
        total_rows,
        body_bytes,
        wire_zstd_bytes: total_compressed_bytes,
        body_sha256,
        flight_exec_s,
        assemble_s,
    })
}

/// Decompressed chunks each stage of [`write_plain_body`] may have waiting.
const PLAIN_BODY_QUEUE: usize = 2;

/// Decompress length-prefixed zstd frames from `spool_paths`, in order, into
/// `writer`. Returns the plain body size and its SHA-256.
///
/// Hashing and writing dominate the cost, and both need the body in order, so
/// decompression, hashing and writing each run on their own thread over the same
/// ordered chunks. The bounded queues keep only a few chunks in memory.
fn write_plain_body<W: std::io::Write + ?Sized>(
    spool_paths: &[std::path::PathBuf],
    writer: &mut W,
) -> Result<(u64, String)> {
    use sha2::{Digest, Sha256};
    use std::sync::mpsc::sync_channel;

    std::thread::scope(|scope| {
        let (hash_tx, hash_rx) = sync_channel::<Arc<Vec<u8>>>(PLAIN_BODY_QUEUE);
        let (write_tx, write_rx) = sync_channel::<Arc<Vec<u8>>>(PLAIN_BODY_QUEUE);

        let decoder = scope.spawn(move || {
            for path in spool_paths {
                let done = decode_spool_file(path, |plain| {
                    let plain = Arc::new(plain);
                    // A send fails only when a later stage has already stopped.
                    hash_tx.send(Arc::clone(&plain)).is_ok() && write_tx.send(plain).is_ok()
                })?;
                if !done {
                    break;
                }
                let _ = std::fs::remove_file(path);
            }
            Ok::<(), DataFusionError>(())
        });
        let hasher = scope.spawn(move || {
            let mut hasher = Sha256::new();
            for plain in hash_rx {
                hasher.update(plain.as_slice());
            }
            hex::encode(hasher.finalize())
        });

        let mut bytes = 0u64;
        let mut written = Ok(());
        for plain in &write_rx {
            written = writer.write_all(&plain);
            if written.is_err() {
                break;
            }
            bytes += plain.len() as u64;
        }
        // Unblock the decoder if writing stopped early.
        drop(write_rx);

        let decoded = decoder
            .join()
            .map_err(|_| DataFusionError::Execution("VCF decoder thread panicked".into()))?;
        let sha256 = hasher
            .join()
            .map_err(|_| DataFusionError::Execution("VCF hasher thread panicked".into()))?;
        written.map_err(|e| DataFusionError::Execution(format!("Write VCF failed: {e}")))?;
        decoded?;
        Ok((bytes, sha256))
    })
}

/// Pass each decompressed frame of one spool file to `emit`, in order. Stops and
/// returns `false` when `emit` does.
fn decode_spool_file(
    path: &std::path::Path,
    mut emit: impl FnMut(Vec<u8>) -> bool,
) -> Result<bool> {
    use std::io::Read;

    let f = std::fs::File::open(path)
        .map_err(|e| DataFusionError::Execution(format!("Open spool failed: {e}")))?;
    let mut r = std::io::BufReader::with_capacity(1024 * 1024, f);
    let mut len_buf = [0u8; 4];
    loop {
        match r.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(true),
            Err(e) => {
                return Err(DataFusionError::Execution(format!(
                    "Read spool len failed: {e}"
                )));
            }
        }
        let mut comp = vec![0u8; u32::from_le_bytes(len_buf) as usize];
        r.read_exact(&mut comp)
            .map_err(|e| DataFusionError::Execution(format!("Read spool frame failed: {e}")))?;
        let plain = zstd::decode_all(comp.as_slice())
            .map_err(|e| DataFusionError::Execution(format!("zstd decode failed: {e}")))?;
        if !emit(plain) {
            return Ok(false);
        }
    }
}
