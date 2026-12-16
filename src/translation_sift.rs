//! Distributed `translation_sift` build: SIFT/PolyPhen blobs are encoded on the
//! workers, then deduplicated, ordered and keyed for the coordinator's writer.
//!
//! Upstream single-node `build_parquet_translation_sift_chrom` reads every
//! translation row with its raw `sift_predictions` / `polyphen_predictions`
//! lists, keeps one copy per transcript, explodes the matrices into one row per
//! protein position, and then sorts the whole chromosome by
//! `key = (transcript_uid << 32) | position` in memory.
//!
//! Shipping the raw prediction lists between workers would move roughly ten
//! times the bytes of the encoded output, so the work is split differently here:
//!
//! 1. [`SiftPositionScanExec`] wraps [`EnsemblCacheScanExec`] on the workers and
//!    replaces the two prediction lists of each translation row with one
//!    `sift_positions` list: one `(position, sift, poly)` entry per protein
//!    position, already in the upstream v2 blob layout and in position order.
//! 2. The coordinator runs the upstream translation dedup SQL over that compact
//!    table. `datafusion-distributed` shuffles rows by `(chrom, transcript_id)`
//!    across the workers, keeps one copy per transcript there, sorts each
//!    partition by `transcript_id` and merges the sorted partitions.
//! 3. [`explode_sift_positions`] turns the merged rows into `(key, sift, poly)`
//!    rows on the coordinator. `transcript_uid` is the rank of the transcript
//!    `stable_id` in byte order, so `transcript_id` order is `key` order: the
//!    merged stream is already globally sorted by `key` and is written as it
//!    arrives, with a strict-increase check instead of a whole-chromosome sort.

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Float32Array, Int32Array, ListArray, RecordBatch,
    StringArray, StringViewArray, StructArray, UInt32Array, UInt64Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_bio_function_vep::cache::schema::with_cache_identity_metadata;
use datafusion_bio_function_vep::transcript_consequence::{CachedPredictions, CompactPrediction};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, ScaleUpLeafNodeEvent,
    ScaleUpLeafNodeEventResponse,
};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use std::collections::HashMap;
use std::fmt::{self, Formatter};
use std::sync::Arc;

use crate::cache_scan_exec::{
    EnsemblCacheScanExec, EnsemblScanConfig, build_local_ensembl_provider, chrom_eq_filter_matches,
};

/// Column replacing `sift_predictions` + `polyphen_predictions` in
/// [`SiftPositionScanExec`] output.
pub const SIFT_POSITIONS_COLUMN: &str = "sift_positions";

/// Translation columns the dedup query and the encoder read. Every other column
/// is pruned at the Storable scan.
const SIFT_SCAN_COLUMNS: &[&str] = &[
    "chrom",
    "start",
    "source_file",
    "transcript_id",
    "cdna_coding_start",
    "sift_predictions",
    "polyphen_predictions",
];

/// Columns passed through from the scan unchanged; `sift_positions` follows them.
const SIFT_PASSTHROUGH_COLUMNS: &[&str] = &[
    "chrom",
    "start",
    "source_file",
    "transcript_id",
    "cdna_coding_start",
];

/// Flush a worker output batch once it holds this many position entries, so a
/// batch of long proteins does not become one huge Flight message.
const MAX_POSITIONS_PER_BATCH: usize = 64 * 1024;

/// Schema-metadata key marking the position-sliced SIFT blob layout
/// (`datafusion-bio-function-vep` `cache_common::SIFT_BLOB_VERSION_KEY`).
pub const SIFT_BLOB_VERSION_KEY: &str = "bio.vep.sift_blob_version";

/// Per-predictor parameters of the v2 blob layout
/// (`datafusion-bio-function-vep` `cache_common::PredictorCodec`).
#[derive(Clone, Copy)]
struct PredictorCodec {
    /// Bytes per score index: 1 (`u8`, SIFT) or 2 (`u16` LE, PolyPhen).
    idx_width: usize,
    /// Score = index / divisor.
    divisor: f32,
}

const SIFT_CODEC: PredictorCodec = PredictorCodec {
    idx_width: 1,
    divisor: 100.0,
};
const POLY_CODEC: PredictorCodec = PredictorCodec {
    idx_width: 2,
    divisor: 1000.0,
};

/// Serialize one protein position's predictions for one predictor in the v2
/// de-interleaved fixed-divisor layout `[aa × n][pred × n][score_idx × n]`.
///
/// Mirrors `datafusion-bio-function-vep` `cache_common::serialize_position_entries_v2`
/// (crate-private there), including its refusal of scores that are not exactly
/// `k / divisor`, so the shard stays lossless.
fn serialize_position_entries_v2(
    entries: &[CompactPrediction],
    codec: PredictorCodec,
) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(entries.len() * (2 + codec.idx_width));
    buf.extend(entries.iter().map(|p| p.amino_acid));
    buf.extend(entries.iter().map(|p| p.prediction));
    let max = if codec.idx_width == 1 {
        u8::MAX as i64
    } else {
        u16::MAX as i64
    };
    for p in entries {
        let idx = (p.score * codec.divisor).round() as i64;
        if idx < 0 || idx > max {
            return Err(DataFusionError::Execution(format!(
                "SIFT/PolyPhen score {} out of range for divisor {}",
                p.score, codec.divisor
            )));
        }
        if (idx as f32 / codec.divisor).to_bits() != p.score.to_bits() {
            return Err(DataFusionError::Execution(format!(
                "SIFT/PolyPhen score {} is not bit-exactly representable as k/{}",
                p.score, codec.divisor
            )));
        }
        if codec.idx_width == 1 {
            buf.push(idx as u8);
        } else {
            buf.extend_from_slice(&(idx as u16).to_le_bytes());
        }
    }
    Ok(buf)
}

fn str_value(col: &dyn Array, row: usize) -> Option<&str> {
    if col.is_null(row) {
        return None;
    }
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(row));
    }
    if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
        return Some(a.value(row));
    }
    col.as_any()
        .downcast_ref::<arrow::array::LargeStringArray>()
        .map(|a| a.value(row))
}

/// Read one row of a `List<Struct<position, amino_acid, prediction, score>>`
/// prediction column. Mirrors `datafusion-bio-function-vep`
/// `annotate_provider::read_compact_predictions`: entries with a null field or
/// an amino acid that is not one upper-case letter are skipped.
fn read_compact_predictions(col: &dyn Array, row: usize) -> Vec<CompactPrediction> {
    if col.is_null(row) {
        return Vec::new();
    }
    let Some(list) = col.as_any().downcast_ref::<ListArray>() else {
        return Vec::new();
    };
    let offsets = list.offsets();
    let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
    if start == end {
        return Vec::new();
    }
    let values = list.values().as_struct();
    let (Some(positions), Some(amino_acids), Some(predictions), Some(scores)) = (
        values.column_by_name("position"),
        values.column_by_name("amino_acid"),
        values.column_by_name("prediction"),
        values.column_by_name("score"),
    ) else {
        return Vec::new();
    };
    let positions = positions.as_any().downcast_ref::<Int32Array>();
    let scores = scores.as_any().downcast_ref::<Float32Array>();

    let mut out = Vec::with_capacity(end - start);
    for i in start..end {
        let Some(pos) = positions.and_then(|a| (!a.is_null(i)).then(|| a.value(i))) else {
            continue;
        };
        let aa = str_value(amino_acids.as_ref(), i);
        let pred = str_value(predictions.as_ref(), i);
        let score = scores.and_then(|a| (!a.is_null(i)).then(|| a.value(i)));
        if let (Some(aa), Some(pred), Some(score)) = (aa, pred, score)
            && let Some(amino_acid) = CompactPrediction::encode_amino_acid(aa)
        {
            out.push(CompactPrediction {
                position: pos,
                amino_acid,
                prediction: CompactPrediction::encode_prediction(pred),
                score,
            });
        }
    }
    out
}

/// One `(position, sift, poly)` entry per distinct protein position, in position
/// order. Mirrors `datafusion-bio-function-vep`
/// `cache::build::append_translation_sift_position_rows`.
fn append_position_entries(
    preds: &CachedPredictions,
    positions: &mut Vec<i32>,
    sift_blobs: &mut Vec<Vec<u8>>,
    poly_blobs: &mut Vec<Vec<u8>>,
) -> Result<()> {
    let (sift, poly) = (&preds.sift, &preds.polyphen);
    let (mut si, mut pi) = (0usize, 0usize);
    while si < sift.len() || pi < poly.len() {
        let next_pos = match (sift.get(si), poly.get(pi)) {
            (Some(s), Some(p)) => s.position.min(p.position),
            (Some(s), None) => s.position,
            (None, Some(p)) => p.position,
            (None, None) => break,
        };
        if next_pos < 0 {
            return Err(DataFusionError::Execution(format!(
                "negative protein position {next_pos} in translation_sift"
            )));
        }
        let s_start = si;
        while si < sift.len() && sift[si].position == next_pos {
            si += 1;
        }
        let p_start = pi;
        while pi < poly.len() && poly[pi].position == next_pos {
            pi += 1;
        }
        positions.push(next_pos);
        sift_blobs.push(serialize_position_entries_v2(
            &sift[s_start..si],
            SIFT_CODEC,
        )?);
        poly_blobs.push(serialize_position_entries_v2(
            &poly[p_start..pi],
            POLY_CODEC,
        )?);
    }
    Ok(())
}

fn sift_positions_item_fields() -> Fields {
    Fields::from(vec![
        Field::new("position", DataType::Int32, false),
        Field::new("sift", DataType::Binary, false),
        Field::new("poly", DataType::Binary, false),
    ])
}

fn sift_positions_field() -> Field {
    let item = Field::new(
        "item",
        DataType::Struct(sift_positions_item_fields()),
        false,
    );
    Field::new(SIFT_POSITIONS_COLUMN, DataType::List(Arc::new(item)), false)
}

/// Output schema of [`SiftPositionScanExec`]: the pass-through columns from the
/// translation scan followed by `sift_positions`, keeping the scan's metadata.
pub fn sift_position_scan_schema(translation_schema: &Schema) -> Result<SchemaRef> {
    let mut fields = Vec::with_capacity(SIFT_PASSTHROUGH_COLUMNS.len() + 1);
    for name in SIFT_PASSTHROUGH_COLUMNS {
        fields.push(translation_schema.field_with_name(name)?.clone());
    }
    fields.push(sift_positions_field());
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        translation_schema.metadata().clone(),
    )))
}

fn sift_scan_projection(translation_schema: &Schema) -> Result<Vec<usize>> {
    SIFT_SCAN_COLUMNS
        .iter()
        .map(|name| translation_schema.index_of(name).map_err(Into::into))
        .collect()
}

/// Turn a translation scan batch (projected to [`SIFT_SCAN_COLUMNS`]) into
/// [`SiftPositionScanExec`] output batches, flushing every
/// [`MAX_POSITIONS_PER_BATCH`] position entries.
pub fn encode_sift_position_batch(
    batch: &RecordBatch,
    out_schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let schema = batch.schema();
    let passthrough: Vec<usize> = SIFT_PASSTHROUGH_COLUMNS
        .iter()
        .map(|name| schema.index_of(name))
        .collect::<std::result::Result<_, _>>()?;
    let sift_col = batch.column(schema.index_of("sift_predictions")?);
    let poly_col = batch.column(schema.index_of("polyphen_predictions")?);

    let mut out = Vec::new();
    let mut chunk_start = 0usize;
    let mut offsets: Vec<i32> = vec![0];
    let mut positions: Vec<i32> = Vec::new();
    let mut sift_blobs: Vec<Vec<u8>> = Vec::new();
    let mut poly_blobs: Vec<Vec<u8>> = Vec::new();

    let flush = |end: usize,
                 offsets: &mut Vec<i32>,
                 positions: &mut Vec<i32>,
                 sift_blobs: &mut Vec<Vec<u8>>,
                 poly_blobs: &mut Vec<Vec<u8>>,
                 start: usize|
     -> Result<RecordBatch> {
        let values = StructArray::try_new(
            sift_positions_item_fields(),
            vec![
                Arc::new(Int32Array::from(std::mem::take(positions))) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values(std::mem::take(sift_blobs))) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values(std::mem::take(poly_blobs))) as ArrayRef,
            ],
            None,
        )?;
        let list_field = match sift_positions_field().data_type() {
            DataType::List(item) => Arc::clone(item),
            _ => unreachable!("sift_positions is a list"),
        };
        let list = ListArray::try_new(
            list_field,
            OffsetBuffer::new(std::mem::replace(offsets, vec![0]).into()),
            Arc::new(values),
            None,
        )?;
        let mut columns: Vec<ArrayRef> = passthrough
            .iter()
            .map(|&idx| batch.column(idx).slice(start, end - start))
            .collect();
        columns.push(Arc::new(list));
        Ok(RecordBatch::try_new(Arc::clone(out_schema), columns)?)
    };

    for row in 0..batch.num_rows() {
        let mut preds = CachedPredictions {
            sift: read_compact_predictions(sift_col.as_ref(), row),
            polyphen: read_compact_predictions(poly_col.as_ref(), row),
        };
        preds.sort();
        append_position_entries(&preds, &mut positions, &mut sift_blobs, &mut poly_blobs)?;
        let total = i32::try_from(positions.len()).map_err(|_| {
            DataFusionError::Execution("translation_sift batch exceeds i32 list offsets".into())
        })?;
        offsets.push(total);
        if positions.len() >= MAX_POSITIONS_PER_BATCH {
            out.push(flush(
                row + 1,
                &mut offsets,
                &mut positions,
                &mut sift_blobs,
                &mut poly_blobs,
                chunk_start,
            )?);
            chunk_start = row + 1;
        }
    }
    if chunk_start < batch.num_rows() {
        out.push(flush(
            batch.num_rows(),
            &mut offsets,
            &mut positions,
            &mut sift_blobs,
            &mut poly_blobs,
            chunk_start,
        )?);
    }
    Ok(out)
}

/// Output schema of the `translation_sift` shard: `(key, sift, poly)` with the
/// source metadata, the cache identity and the v2 blob version, as upstream
/// `compact_translation_sift_position_schema` merged onto the source schema.
pub fn translation_sift_output_schema(
    source_metadata: &HashMap<String, String>,
    cache_source_type: &str,
    cache_version: &str,
) -> SchemaRef {
    let fields = vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("sift", DataType::Binary, false),
        Field::new("poly", DataType::Binary, false),
    ];
    let identity = with_cache_identity_metadata(
        &Schema::new(fields.clone()),
        cache_source_type,
        cache_version,
    );
    let mut metadata = source_metadata.clone();
    metadata.extend(identity.metadata().clone());
    metadata.insert(SIFT_BLOB_VERSION_KEY.to_string(), "2".to_string());
    Arc::new(Schema::new_with_metadata(fields, metadata))
}

/// Turn deduplicated `(transcript_id, sift_positions)` rows into `(key, sift,
/// poly)` rows with `key = (transcript_uid << 32) | position`.
///
/// `last_key` carries the previous key across batches: keys must strictly
/// increase, which holds when rows arrive in `transcript_id` order. Anything
/// else is an error rather than an unsorted shard the `PageDir` reader would
/// misread.
pub fn explode_sift_positions(
    batch: &RecordBatch,
    uid_map: &HashMap<String, u32>,
    out_schema: &SchemaRef,
    last_key: &mut Option<u64>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let tid_col = batch.column(schema.index_of("transcript_id")?);
    let list = batch
        .column(schema.index_of(SIFT_POSITIONS_COLUMN)?)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| {
            DataFusionError::Execution(format!("{SIFT_POSITIONS_COLUMN} is not a list"))
        })?;
    let values = list.values().as_struct();
    let positions = values
        .column_by_name("position")
        .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
        .ok_or_else(|| DataFusionError::Execution("sift_positions.position missing".into()))?;

    let offsets = list.offsets();
    let mut keys: Vec<u64> = Vec::new();
    let mut take: Vec<u32> = Vec::new();
    for row in 0..batch.num_rows() {
        // Upstream skips a translation without a transcript id.
        let Some(transcript_id) = str_value(tid_col.as_ref(), row) else {
            continue;
        };
        let uid = *uid_map.get(transcript_id).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "translation transcript_id {transcript_id} missing from transcript uid map"
            ))
        })?;
        if list.is_null(row) {
            continue;
        }
        for entry in offsets[row] as usize..offsets[row + 1] as usize {
            let key = ((uid as u64) << 32) | (positions.value(entry) as u64);
            if let Some(prev) = *last_key
                && key <= prev
            {
                return Err(DataFusionError::Execution(format!(
                    "translation_sift key {key:#x} (transcript {transcript_id}) does not follow \
                     {prev:#x}; rows must arrive in transcript_id order with one copy per transcript"
                )));
            }
            *last_key = Some(key);
            keys.push(key);
            take.push(u32::try_from(entry).map_err(|_| {
                DataFusionError::Execution("translation_sift batch too large".into())
            })?);
        }
    }
    let take = UInt32Array::from(take);
    let pick = |name: &str| -> Result<ArrayRef> {
        let col = values
            .column_by_name(name)
            .ok_or_else(|| DataFusionError::Execution(format!("sift_positions.{name} missing")))?;
        Ok(arrow::compute::take(col.as_ref(), &take, None)?)
    };
    Ok(RecordBatch::try_new(
        Arc::clone(out_schema),
        vec![
            Arc::new(UInt64Array::from(keys)) as ArrayRef,
            pick("sift")?,
            pick("poly")?,
        ],
    )?)
}

/// Leaf plan run on the workers: an [`EnsemblCacheScanExec`] over translation
/// rows whose prediction lists are encoded into `sift_positions` before they
/// leave the worker.
#[derive(Debug, Clone)]
pub struct SiftPositionScanExec {
    scan: EnsemblCacheScanExec,
    schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
}

impl SiftPositionScanExec {
    pub fn new(scan: EnsemblCacheScanExec, schema: SchemaRef) -> Self {
        let partitioning = scan.properties().partitioning.clone();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            partitioning,
            scan.properties().emission_type,
            scan.properties().boundedness,
        ));
        Self {
            scan,
            schema,
            plan_properties,
        }
    }

    pub fn config(&self) -> &EnsemblScanConfig {
        &self.scan.config
    }

    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        self.scan.encode_payload()
    }

    pub fn decode_payload(buf: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
        let scan = EnsemblCacheScanExec::decode_payload(buf)?;
        let scan = scan
            .downcast_ref::<EnsemblCacheScanExec>()
            .ok_or_else(|| proto_error("SiftPositionScanExec payload is not a scan"))?
            .clone();
        let schema = sift_position_scan_schema(scan.schema().as_ref())?;
        Ok(Arc::new(Self::new(scan, schema)))
    }
}

impl DisplayAs for SiftPositionScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "SiftPositionScanExec: ")?;
        self.scan.fmt_as(t, f)
    }
}

impl ExecutionPlan for SiftPositionScanExec {
    fn name(&self) -> &str {
        "SiftPositionScanExec"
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
        let input = self.scan.execute(partition, context)?;
        let schema = Arc::clone(&self.schema);
        let out_schema = Arc::clone(&schema);
        let stream = input.flat_map(move |batch| {
            let encoded = batch.and_then(|b| encode_sift_position_batch(&b, &out_schema));
            let items: Vec<Result<RecordBatch>> = match encoded {
                Ok(batches) => batches.into_iter().map(Ok).collect(),
                Err(e) => vec![Err(e)],
            };
            futures::stream::iter(items)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// `TableProvider` over [`SiftPositionScanExec`] for one chromosome's
/// translation rows, so the dedup SQL runs distributed over the compact rows.
#[derive(Debug)]
pub struct SiftPositionTableProvider {
    scan_config: EnsemblScanConfig,
    scan_schema: SchemaRef,
    schema: SchemaRef,
}

impl SiftPositionTableProvider {
    /// `scan_config` must describe a `translation` scan; its projection is
    /// replaced by the columns the encoder reads.
    pub fn try_new(mut scan_config: EnsemblScanConfig) -> Result<Self> {
        let translation_schema = build_local_ensembl_provider(&scan_config)?.schema();
        let projection = sift_scan_projection(translation_schema.as_ref())?;
        let scan_schema = Arc::new(translation_schema.project(&projection)?);
        scan_config.projection = Some(projection);
        let schema = sift_position_scan_schema(translation_schema.as_ref())?;
        Ok(Self {
            scan_config,
            scan_schema,
            schema,
        })
    }
}

#[async_trait]
impl TableProvider for SiftPositionTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| match self.scan_config.chrom_filter.as_deref() {
                Some(pinned) if chrom_eq_filter_matches(f, pinned) => {
                    TableProviderFilterPushDown::Exact
                }
                _ => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let scan =
            EnsemblCacheScanExec::new(self.scan_config.clone(), Arc::clone(&self.scan_schema));
        let exec: Arc<dyn ExecutionPlan> =
            Arc::new(SiftPositionScanExec::new(scan, Arc::clone(&self.schema)));
        // The encoder needs every scanned column; a narrower projection is
        // applied on top of the leaf.
        match projection {
            Some(proj) if !proj.iter().copied().eq(0..self.schema.fields().len()) => {
                let exprs = proj
                    .iter()
                    .map(|&i| {
                        let name = self.schema.field(i).name().clone();
                        (
                            Arc::new(Column::new(&name, i)) as Arc<dyn PhysicalExpr>,
                            name,
                        )
                    })
                    .collect::<Vec<_>>();
                Ok(Arc::new(ProjectionExec::try_new(exprs, exec)?))
            }
            _ => Ok(exec),
        }
    }
}

pub fn sift_position_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let exec = ev.plan.downcast_ref::<SiftPositionScanExec>()?;
    let desired = exec.config().desired_tasks.max(1);
    let nz = std::num::NonZeroUsize::new(desired)?;
    Some(Ok(DesiredTaskCountEventResponse::exact(nz, desired as f64)))
}

pub fn sift_position_scale_up_leaf_node_handler(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<SiftPositionScanExec>()?;
    let mut cfg = exec.config().clone();
    cfg.desired_tasks = ev.task_count.max(1);
    cfg.total_partitions = cfg.desired_tasks * cfg.partitions_per_task.max(1);
    let scan = EnsemblCacheScanExec::new(cfg, exec.scan.schema());
    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        SiftPositionScanExec::new(scan, exec.schema()),
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pred(position: i32, aa: &str, pred: &str, score: f32) -> CompactPrediction {
        CompactPrediction {
            position,
            amino_acid: CompactPrediction::encode_amino_acid(aa).unwrap(),
            prediction: CompactPrediction::encode_prediction(pred),
            score,
        }
    }

    #[test]
    fn v2_blob_is_deinterleaved_with_fixed_divisor_indices() {
        let entries = [
            pred(7, "A", "deleterious", 0.01),
            pred(7, "C", "tolerated", 1.0),
        ];
        assert_eq!(
            serialize_position_entries_v2(&entries, SIFT_CODEC).unwrap(),
            vec![0, 2, 1, 0, 1, 100]
        );
        let entries = [pred(7, "A", "benign", 0.123)];
        assert_eq!(
            serialize_position_entries_v2(&entries, POLY_CODEC).unwrap(),
            vec![0, 4, 123, 0]
        );
        // Not on the 0.01 grid: refused instead of silently rounded.
        assert!(
            serialize_position_entries_v2(&[pred(1, "A", "tolerated", 0.015)], SIFT_CODEC).is_err()
        );
    }

    #[test]
    fn positions_merge_both_predictors_in_order() {
        let mut preds = CachedPredictions {
            sift: vec![
                pred(3, "A", "tolerated", 0.5),
                pred(1, "C", "deleterious", 0.0),
            ],
            polyphen: vec![pred(2, "A", "benign", 0.0), pred(3, "D", "benign", 0.0)],
        };
        preds.sort();
        let (mut positions, mut sift, mut poly) = (vec![], vec![], vec![]);
        append_position_entries(&preds, &mut positions, &mut sift, &mut poly).unwrap();
        assert_eq!(positions, vec![1, 2, 3]);
        assert!(poly[0].is_empty() && sift[1].is_empty());
        assert_eq!(sift[2].len(), 3);
        assert_eq!(poly[2].len(), 4);
    }

    #[test]
    fn explode_keys_rows_and_rejects_out_of_order_transcripts() {
        let item = DataType::Struct(sift_positions_item_fields());
        let schema = Arc::new(Schema::new(vec![
            Field::new("transcript_id", DataType::Utf8, true),
            Field::new(
                SIFT_POSITIONS_COLUMN,
                DataType::List(Arc::new(Field::new("item", item, false))),
                false,
            ),
        ]));
        let values = StructArray::try_new(
            sift_positions_item_fields(),
            vec![
                Arc::new(Int32Array::from(vec![1, 5, 2])) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values([b"a", b"b", b"c"])) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values([b"x", b"y", b"z"])) as ArrayRef,
            ],
            None,
        )
        .unwrap();
        let list_field = match schema.field(1).data_type() {
            DataType::List(f) => Arc::clone(f),
            _ => unreachable!(),
        };
        let list = ListArray::try_new(
            list_field,
            OffsetBuffer::new(vec![0, 2, 3].into()),
            Arc::new(values),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["ENST1", "ENST2"])) as ArrayRef,
                Arc::new(list) as ArrayRef,
            ],
        )
        .unwrap();
        let out_schema = translation_sift_output_schema(&HashMap::new(), "ensembl", "115");
        let uids = HashMap::from([("ENST1".to_string(), 0u32), ("ENST2".to_string(), 1)]);

        let mut last = None;
        let out = explode_sift_positions(&batch, &uids, &out_schema, &mut last).unwrap();
        let keys = out.column(0).as_primitive::<arrow::datatypes::UInt64Type>();
        assert_eq!(keys.values().to_vec(), vec![1, 5, (1u64 << 32) | 2]);
        assert_eq!(out.column(1).as_binary::<i32>().value(2), b"c");
        assert_eq!(
            out.schema()
                .metadata()
                .get(SIFT_BLOB_VERSION_KEY)
                .map(String::as_str),
            Some("2")
        );

        // A transcript whose uid sorts before the previous batch's last key.
        let swapped = HashMap::from([("ENST1".to_string(), 1u32), ("ENST2".to_string(), 0)]);
        let mut last = None;
        let err = explode_sift_positions(&batch, &swapped, &out_schema, &mut last).unwrap_err();
        assert!(err.to_string().contains("does not follow"), "{err}");
    }
}
