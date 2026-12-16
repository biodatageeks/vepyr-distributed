//! Distributed `translation_sift` build: the workers encode, deduplicate, order
//! and write the shard, and the coordinator splices their Parquet parts.
//!
//! Upstream single-node `build_parquet_translation_sift_chrom` reads every
//! translation row with its raw `sift_predictions` / `polyphen_predictions`
//! lists, keeps one copy per transcript, explodes the matrices into one row per
//! protein position, and then sorts the whole chromosome by
//! `key = (transcript_uid << 32) | position` in memory.
//!
//! Here the key space is cut into one contiguous range of `transcript_uid`s per
//! partition ([`TranscriptRanges`]), and the work is split as follows:
//!
//! 1. [`SiftPositionScanExec`] wraps [`EnsemblCacheScanExec`] on the workers. It
//!    looks up each row's `transcript_uid` and range, and replaces the two
//!    prediction lists with one `sift_positions` list: one `(position, sift,
//!    poly)` entry per protein position, already in the upstream v2 blob layout
//!    and in position order. Shipping the raw lists instead would move roughly
//!    ten times the bytes.
//! 2. `datafusion-distributed` shuffles these rows by range.
//! 3. [`SiftShardExec`] keeps one copy per transcript (the choice of the upstream
//!    dedup SQL), orders the transcripts of each range, and writes the range as
//!    one Parquet part with the single-node writer properties.
//! 4. The coordinator splices the parts in range order, which is `key` order,
//!    without decompressing them
//!    ([`collect_parquet_chunks`](crate::parquet_chunks::collect_parquet_chunks)).

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, BooleanArray, Float32Array, Int32Array,
    Int64Array, ListArray, RecordBatch, StringArray, StringViewArray, StructArray, UInt32Array,
    UInt64Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Distribution, EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::repartition::BatchPartitioner;
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion_bio_format_ensembl_cache::VEP_CACHE_REGION_SIZE_BP;
use datafusion_bio_function_vep::cache::schema::with_cache_identity_metadata;
use datafusion_bio_function_vep::parquet_cache::write::point_lookup_writer_properties;
use datafusion_bio_function_vep::transcript_consequence::{CachedPredictions, CompactPrediction};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, ScaleUpLeafNodeEvent,
    ScaleUpLeafNodeEventResponse,
};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fmt::{self, Formatter};
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc;

use crate::cache_scan_exec::{
    EnsemblCacheScanExec, EnsemblScanConfig, build_local_ensembl_provider,
};
use crate::parquet_chunks::{ParquetChunkSink, parquet_chunk_schema};

/// Column replacing `sift_predictions` + `polyphen_predictions` in
/// [`SiftPositionScanExec`] output.
pub const SIFT_POSITIONS_COLUMN: &str = "sift_positions";

/// Translation columns the dedup and the encoder read. Every other column is
/// pruned at the Storable scan.
const SIFT_SCAN_COLUMNS: &[&str] = &[
    "start",
    "source_file",
    "transcript_id",
    "cdna_coding_start",
    "sift_predictions",
    "polyphen_predictions",
];

/// Shuffle key: the [`TranscriptRanges`] label of the row's range.
const RANGE_LABEL_COLUMN: &str = "range_label";

/// Rows per batch of the Storable scan. A row holds the raw prediction lists of
/// one translation, hundreds of KB for a long protein, so DataFusion's default
/// of 8192 rows makes the scan build and repeatedly regrow multi-GB lists.
const SIFT_SCAN_BATCH_ROWS: usize = 256;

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

/// The chromosome's transcripts in `transcript_uid` order, cut into contiguous
/// ranges of about equal transcript counts, one per shuffle partition.
#[derive(Debug)]
pub struct TranscriptRanges {
    /// zstd-compressed, newline-separated sorted unique `stable_id`s; the line
    /// number is the `transcript_uid`.
    ids_zstd: Vec<u8>,
    /// Shuffle label of each range. `datafusion-distributed` shuffles by hash
    /// only, so the labels are chosen to hash to different partitions. Their
    /// values affect only the balance: rows of a range share its label.
    labels: Vec<u64>,
    uids: OnceLock<HashMap<String, u32>>,
}

impl TranscriptRanges {
    /// `sorted_ids` must be sorted and unique.
    pub fn try_new(sorted_ids: &[String], num_ranges: usize) -> Result<Self> {
        if let Some(id) = sorted_ids.iter().find(|id| id.contains('\n')) {
            return Err(DataFusionError::Execution(format!(
                "transcript stable_id {id:?} contains a line break"
            )));
        }
        let ids_zstd = zstd::bulk::compress(sorted_ids.join("\n").as_bytes(), 3)
            .map_err(|e| DataFusionError::Execution(format!("compress transcript ids: {e}")))?;
        Ok(Self {
            ids_zstd,
            labels: range_labels(num_ranges.max(1))?,
            uids: OnceLock::new(),
        })
    }

    fn uids(&self) -> Result<&HashMap<String, u32>> {
        if let Some(uids) = self.uids.get() {
            return Ok(uids);
        }
        let bad = |e: String| DataFusionError::Execution(format!("transcript id list: {e}"));
        let raw =
            zstd::stream::decode_all(self.ids_zstd.as_slice()).map_err(|e| bad(e.to_string()))?;
        let text = String::from_utf8(raw).map_err(|e| bad(e.to_string()))?;
        let uids = text
            .split_terminator('\n')
            .enumerate()
            .map(|(uid, id)| (id.to_string(), uid as u32))
            .collect();
        Ok(self.uids.get_or_init(|| uids))
    }

    fn range_of(&self, uid: u32, transcripts: usize) -> usize {
        uid as usize * self.labels.len() / transcripts.max(1)
    }
}

/// One label per range such that `hash(label) % n`, as `RepartitionExec`
/// computes it, sends every range to its own partition.
fn range_labels(n: usize) -> Result<Vec<u64>> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        RANGE_LABEL_COLUMN,
        DataType::UInt64,
        false,
    )]));
    let mut labels: Vec<Option<u64>> = vec![None; n];
    let mut next = 0u64;
    while labels.iter().any(Option::is_none) {
        let candidates: Vec<u64> = (next..next + 64 * n as u64).collect();
        next += candidates.len() as u64;
        let column = Arc::new(UInt64Array::from(candidates)) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![column])?;
        BatchPartitioner::new_hash_partitioner(
            vec![Arc::new(Column::new(RANGE_LABEL_COLUMN, 0))],
            n,
            Time::new(),
        )?
        .partition(batch, |partition, rows| {
            if rows.num_rows() > 0 && labels[partition].is_none() {
                labels[partition] = Some(
                    rows.column(0)
                        .as_primitive::<arrow::datatypes::UInt64Type>()
                        .value(0),
                );
            }
            Ok(())
        })?;
    }
    Ok(labels.into_iter().flatten().collect())
}

/// Output schema of [`SiftPositionScanExec`]. `region_start`,
/// `other_region`, `cdna_coding_start` and `source_file` order the copies of a
/// transcript as the upstream dedup SQL does.
fn sift_position_scan_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(RANGE_LABEL_COLUMN, DataType::UInt64, false),
        Field::new("range", DataType::UInt32, false),
        Field::new("transcript_uid", DataType::UInt32, false),
        Field::new("region_start", DataType::Int64, true),
        Field::new("other_region", DataType::Boolean, false),
        Field::new("cdna_coding_start", DataType::Int64, true),
        Field::new("source_file", DataType::Utf8, true),
        sift_positions_field(),
    ]))
}

/// `TRY_CAST(REGEXP_REPLACE(source_file, '^.*/([0-9]+)-[0-9]+\\.gz$', '$1') AS BIGINT)`
/// of the upstream dedup SQL, for a path.
fn source_region_start(source_file: &str) -> Option<i64> {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let (start, end) = source_file
        .rsplit_once('/')?
        .1
        .strip_suffix(".gz")?
        .split_once('-')?;
    (digits(start) && digits(end)).then(|| start.parse().ok())?
}

/// Whether `source_file` is not the 1 Mb region file the transcript starts in.
fn is_other_region(source_file: Option<&str>, start: Option<i64>) -> bool {
    let (Some(file), Some(start)) = (source_file, start) else {
        return true;
    };
    let region = (start - 1).div_euclid(VEP_CACHE_REGION_SIZE_BP) * VEP_CACHE_REGION_SIZE_BP + 1;
    !file.ends_with(&format!(
        "/{region}-{}.gz",
        region + VEP_CACHE_REGION_SIZE_BP - 1
    ))
}

fn sift_scan_projection(translation_schema: &Schema) -> Result<Vec<usize>> {
    SIFT_SCAN_COLUMNS
        .iter()
        .map(|name| translation_schema.index_of(name).map_err(Into::into))
        .collect()
}

/// Turn a translation scan batch (projected to [`SIFT_SCAN_COLUMNS`]) into
/// [`SiftPositionScanExec`] output batches, flushing every
/// [`MAX_POSITIONS_PER_BATCH`] position entries. A row without a transcript id
/// is skipped, as upstream does.
fn encode_sift_position_batch(
    batch: &RecordBatch,
    ranges: &TranscriptRanges,
    out_schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    let uids = ranges.uids()?;
    let column =
        |name: &str| -> Result<&ArrayRef> { Ok(batch.column(batch.schema_ref().index_of(name)?)) };
    let starts = cast(column("start")?, &DataType::Int64)?;
    let starts = starts.as_primitive::<arrow::datatypes::Int64Type>();
    let cdna = cast(column("cdna_coding_start")?, &DataType::Int64)?;
    let cdna = cdna.as_primitive::<arrow::datatypes::Int64Type>();
    let (files, transcripts) = (column("source_file")?, column("transcript_id")?);
    let (sift_col, poly_col) = (column("sift_predictions")?, column("polyphen_predictions")?);

    let mut out = Vec::new();
    let mut rows = EncodedRows::default();
    for row in 0..batch.num_rows() {
        let Some(transcript_id) = str_value(transcripts.as_ref(), row) else {
            continue;
        };
        let uid = *uids.get(transcript_id).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "translation transcript_id {transcript_id} missing from transcript uid map"
            ))
        })?;
        let range = ranges.range_of(uid, uids.len());
        let file = str_value(files.as_ref(), row);
        let start = starts.is_valid(row).then(|| starts.value(row));
        rows.labels.push(ranges.labels[range]);
        rows.ranges.push(range as u32);
        rows.uids.push(uid);
        rows.region_starts.push(file.and_then(source_region_start));
        rows.other_region.push(is_other_region(file, start));
        rows.cdna_starts
            .push(cdna.is_valid(row).then(|| cdna.value(row)));
        rows.files.push(file.map(str::to_string));

        let mut preds = CachedPredictions {
            sift: read_compact_predictions(sift_col.as_ref(), row),
            polyphen: read_compact_predictions(poly_col.as_ref(), row),
        };
        preds.sort();
        append_position_entries(
            &preds,
            &mut rows.positions,
            &mut rows.sift_blobs,
            &mut rows.poly_blobs,
        )?;
        rows.list_ends
            .push(i32::try_from(rows.positions.len()).map_err(|_| {
                DataFusionError::Execution("translation_sift batch exceeds i32 list offsets".into())
            })?);
        if rows.positions.len() >= MAX_POSITIONS_PER_BATCH {
            out.push(std::mem::take(&mut rows).into_batch(out_schema)?);
        }
    }
    if !rows.uids.is_empty() {
        out.push(rows.into_batch(out_schema)?);
    }
    Ok(out)
}

/// Columns of one [`SiftPositionScanExec`] output batch under construction.
#[derive(Default)]
struct EncodedRows {
    labels: Vec<u64>,
    ranges: Vec<u32>,
    uids: Vec<u32>,
    region_starts: Vec<Option<i64>>,
    other_region: Vec<bool>,
    cdna_starts: Vec<Option<i64>>,
    files: Vec<Option<String>>,
    list_ends: Vec<i32>,
    positions: Vec<i32>,
    sift_blobs: Vec<Vec<u8>>,
    poly_blobs: Vec<Vec<u8>>,
}

impl EncodedRows {
    fn into_batch(self, schema: &SchemaRef) -> Result<RecordBatch> {
        let values = StructArray::try_new(
            sift_positions_item_fields(),
            vec![
                Arc::new(Int32Array::from(self.positions)) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values(self.sift_blobs)) as ArrayRef,
                Arc::new(BinaryArray::from_iter_values(self.poly_blobs)) as ArrayRef,
            ],
            None,
        )?;
        let item = match sift_positions_field().data_type() {
            DataType::List(item) => Arc::clone(item),
            _ => unreachable!("sift_positions is a list"),
        };
        let offsets: Vec<i32> = std::iter::once(0).chain(self.list_ends).collect();
        let list = ListArray::try_new(
            item,
            OffsetBuffer::new(offsets.into()),
            Arc::new(values),
            None,
        )?;
        Ok(RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(UInt64Array::from(self.labels)) as ArrayRef,
                Arc::new(UInt32Array::from(self.ranges)),
                Arc::new(UInt32Array::from(self.uids)),
                Arc::new(Int64Array::from(self.region_starts)),
                Arc::new(BooleanArray::from(self.other_region)),
                Arc::new(Int64Array::from(self.cdna_starts)),
                Arc::new(StringArray::from(self.files)),
                Arc::new(list),
            ],
        )?)
    }
}

fn shard_fields() -> Vec<Field> {
    vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("sift", DataType::Binary, false),
        Field::new("poly", DataType::Binary, false),
    ]
}

/// Output schema of the `translation_sift` shard: `(key, sift, poly)` with the
/// source metadata, the cache identity and the v2 blob version, as upstream
/// `compact_translation_sift_position_schema` merged onto the source schema.
pub fn translation_sift_output_schema(
    source_metadata: &HashMap<String, String>,
    cache_source_type: &str,
    cache_version: &str,
) -> SchemaRef {
    let fields = shard_fields();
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

/// One translation row of the shuffled input.
struct TranslationCopy<'a> {
    range: u32,
    uid: u32,
    region_start: Option<i64>,
    other_region: bool,
    cdna_start: Option<i64>,
    file: Option<&'a str>,
    batch: usize,
    row: usize,
}

/// The kept copy of every transcript, in `(range, transcript_uid)` order.
///
/// The choice is that of the upstream dedup SQL (see
/// `cache_build::translation_dedup_query`): `ORDER BY` source region start
/// `NULLS LAST`, the transcript's own region, `cdna_coding_start NULLS LAST`,
/// then the file name, and the first row wins.
fn first_copies(batches: &[RecordBatch]) -> Result<Vec<TranslationCopy<'_>>> {
    use arrow::datatypes::{Int64Type, UInt32Type};
    let mut copies = Vec::with_capacity(batches.iter().map(RecordBatch::num_rows).sum());
    for (batch_idx, batch) in batches.iter().enumerate() {
        let column = |name: &str| -> Result<&ArrayRef> {
            Ok(batch.column(batch.schema_ref().index_of(name)?))
        };
        let ranges = column("range")?.as_primitive::<UInt32Type>();
        let uids = column("transcript_uid")?.as_primitive::<UInt32Type>();
        let region_starts = column("region_start")?.as_primitive::<Int64Type>();
        let other_region = column("other_region")?.as_boolean();
        let cdna_starts = column("cdna_coding_start")?.as_primitive::<Int64Type>();
        let files = column("source_file")?;
        for row in 0..batch.num_rows() {
            copies.push(TranslationCopy {
                range: ranges.value(row),
                uid: uids.value(row),
                region_start: region_starts
                    .is_valid(row)
                    .then(|| region_starts.value(row)),
                other_region: other_region.value(row),
                cdna_start: cdna_starts.is_valid(row).then(|| cdna_starts.value(row)),
                file: str_value(files.as_ref(), row),
                batch: batch_idx,
                row,
            });
        }
    }
    let nulls_last = |v: Option<i64>| (v.is_none(), v);
    copies.sort_by(|a, b| {
        let key = |c: &TranslationCopy<'_>| {
            (
                c.range,
                c.uid,
                nulls_last(c.region_start),
                c.other_region,
                nulls_last(c.cdna_start),
            )
        };
        key(a)
            .cmp(&key(b))
            .then_with(|| (a.file.is_none(), a.file).cmp(&(b.file.is_none(), b.file)))
    });
    copies.dedup_by_key(|c| c.uid);
    Ok(copies)
}

/// Write the transcripts of one partition, one Parquet part per range.
fn write_ranges(
    batches: &[RecordBatch],
    out_schema: &SchemaRef,
    tx: &mpsc::Sender<Result<RecordBatch>>,
) -> Result<()> {
    let copies = first_copies(batches)?;
    for range in copies.chunk_by(|a, b| a.range == b.range) {
        let sink = ParquetChunkSink::new(tx.clone(), 0, range[0].range);
        // Upstream `write_sift_parquet`: no dictionary, page index, `key`
        // declared as the sort column.
        let props = point_lookup_writer_properties(out_schema, &["key"]);
        let mut writer = ArrowWriter::try_new(sink, Arc::clone(out_schema), Some(props))?;
        let mut rows = 0usize;
        let mut last_key = None;
        let mut pending = Vec::new();
        let mut pending_positions = 0usize;
        for (i, copy) in range.iter().enumerate() {
            let lists = position_lists(&batches[copy.batch])?;
            pending_positions += lists.value_length(copy.row) as usize;
            pending.push((copy.uid, lists, copy.row));
            if pending_positions >= MAX_POSITIONS_PER_BATCH || i + 1 == range.len() {
                let batch = key_rows(&pending, pending_positions, out_schema, &mut last_key)?;
                writer.write(&batch)?;
                rows += batch.num_rows();
                pending.clear();
                pending_positions = 0;
            }
        }
        // A range without predictions has no part, like a shard without rows.
        if rows > 0 {
            writer.into_inner()?.finish(rows)?;
        }
    }
    Ok(())
}

fn position_lists(batch: &RecordBatch) -> Result<&ListArray> {
    batch
        .column(batch.schema_ref().index_of(SIFT_POSITIONS_COLUMN)?)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| DataFusionError::Execution(format!("{SIFT_POSITIONS_COLUMN} is not a list")))
}

/// `(key, sift, poly)` rows of the given `(transcript_uid, lists, row)`
/// transcripts, with `key = (transcript_uid << 32) | position`.
///
/// `last_key` carries the previous key across batches: keys must strictly
/// increase. Anything else is an error rather than an unsorted shard the
/// `PageDir` reader would misread.
fn key_rows(
    transcripts: &[(u32, &ListArray, usize)],
    capacity: usize,
    out_schema: &SchemaRef,
    last_key: &mut Option<u64>,
) -> Result<RecordBatch> {
    let mut keys: Vec<u64> = Vec::with_capacity(capacity);
    let mut sift = BinaryBuilder::with_capacity(capacity, capacity * 48);
    let mut poly = BinaryBuilder::with_capacity(capacity, capacity * 80);
    for &(uid, lists, row) in transcripts {
        let values = lists.values().as_struct();
        let positions = values
            .column(0)
            .as_primitive::<arrow::datatypes::Int32Type>();
        let (sift_in, poly_in) = (
            values.column(1).as_binary::<i32>(),
            values.column(2).as_binary::<i32>(),
        );
        let offsets = lists.value_offsets();
        for entry in offsets[row] as usize..offsets[row + 1] as usize {
            let key = ((uid as u64) << 32) | (positions.value(entry) as u64);
            if let Some(prev) = *last_key
                && key <= prev
            {
                return Err(DataFusionError::Execution(format!(
                    "translation_sift key {key:#x} does not follow {prev:#x}; positions of a \
                     transcript must increase"
                )));
            }
            *last_key = Some(key);
            keys.push(key);
            sift.append_value(sift_in.value(entry));
            poly.append_value(poly_in.value(entry));
        }
    }
    Ok(RecordBatch::try_new(
        Arc::clone(out_schema),
        vec![
            Arc::new(UInt64Array::from(keys)) as ArrayRef,
            Arc::new(sift.finish()),
            Arc::new(poly.finish()),
        ],
    )?)
}

/// Check that `key` increases across the row groups of a spliced shard.
pub fn check_key_order(metadata: &ParquetMetaData) -> Result<()> {
    let mut last: Option<u64> = None;
    for (i, row_group) in metadata.row_groups().iter().enumerate() {
        let bounds = match row_group.column(0).statistics() {
            Some(Statistics::Int64(s)) => s.min_opt().zip(s.max_opt()),
            _ => None,
        };
        let Some((min, max)) = bounds.map(|(min, max)| (*min as u64, *max as u64)) else {
            return Err(DataFusionError::Execution(format!(
                "translation_sift row group {i} has no key statistics"
            )));
        };
        if last.is_some_and(|last| min <= last) {
            return Err(DataFusionError::Execution(format!(
                "translation_sift row group {i} starts at key {min:#x}, not after {last:x?}"
            )));
        }
        last = Some(max);
    }
    Ok(())
}

/// Writes the Parquet parts of a partition's key ranges on the workers; output
/// rows are [`parquet_chunk_schema`] chunks. Its input is a
/// [`SiftPositionScanExec`], shuffled by range.
#[derive(Debug, Clone)]
pub struct SiftShardExec {
    input: Arc<dyn ExecutionPlan>,
    shard_schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
}

impl SiftShardExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, shard_schema: SchemaRef) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(parquet_chunk_schema()),
            Partitioning::UnknownPartitioning(
                input.properties().output_partitioning().partition_count(),
            ),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            input,
            shard_schema,
            plan_properties,
        }
    }

    /// The shard schema's fields are fixed; only its metadata is sent.
    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        let metadata: BTreeMap<_, _> = self.shard_schema.metadata().iter().collect();
        serde_json::to_vec(&metadata)
            .map_err(|e| proto_error(format!("Failed to serialize SiftShardExec: {e}")))
    }

    pub fn decode_payload(
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = inputs else {
            return Err(proto_error("SiftShardExec expects one input"));
        };
        let metadata: HashMap<String, String> = serde_json::from_slice(buf)
            .map_err(|e| proto_error(format!("Failed to deserialize SiftShardExec: {e}")))?;
        let schema = Schema::new_with_metadata(shard_fields(), metadata);
        Ok(Arc::new(Self::new(Arc::clone(input), Arc::new(schema))))
    }
}

impl DisplayAs for SiftShardExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "SiftShardExec: one Parquet part per transcript_uid range"
        )
    }
}

impl ExecutionPlan for SiftShardExec {
    fn name(&self) -> &str {
        "SiftShardExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::KeyPartitioned(vec![Arc::new(Column::new(
            RANGE_LABEL_COLUMN,
            0,
        ))])]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children)
            .map_err(|_| DataFusionError::Internal("SiftShardExec has one child".into()))?;
        Ok(Arc::new(Self::new(input, Arc::clone(&self.shard_schema))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let mut input = self.input.execute(partition, context)?;
        let shard_schema = Arc::clone(&self.shard_schema);
        let mut builder = RecordBatchReceiverStreamBuilder::new(parquet_chunk_schema(), 4);
        let tx = builder.tx();
        let (batches_tx, batches_rx) = tokio::sync::oneshot::channel();
        builder.spawn(async move {
            let mut batches = Vec::new();
            while let Some(batch) = input.next().await {
                batches.push(batch?);
            }
            let _ = batches_tx.send(batches);
            Ok(())
        });
        // Sorting, Parquet encoding and zstd run off the async threads.
        builder.spawn_blocking(move || match batches_rx.blocking_recv() {
            Ok(batches) => write_ranges(&batches, &shard_schema, &tx),
            // The input task failed and reports its own error.
            Err(_) => Ok(()),
        });
        Ok(builder.build())
    }
}

/// Leaf plan run on the workers: an [`EnsemblCacheScanExec`] over translation
/// rows whose prediction lists are encoded into `sift_positions` before they
/// leave the worker.
#[derive(Debug, Clone)]
pub struct SiftPositionScanExec {
    scan: EnsemblCacheScanExec,
    ranges: Arc<TranscriptRanges>,
    schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
}

impl SiftPositionScanExec {
    pub fn new(scan: EnsemblCacheScanExec, ranges: Arc<TranscriptRanges>) -> Self {
        let schema = sift_position_scan_schema();
        let partitioning = scan.properties().partitioning.clone();
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            partitioning,
            scan.properties().emission_type,
            scan.properties().boundedness,
        ));
        Self {
            scan,
            ranges,
            schema,
            plan_properties,
        }
    }

    pub fn config(&self) -> &EnsemblScanConfig {
        &self.scan.config
    }

    /// `[header length: u32 LE][JSON header][compressed transcript ids]`.
    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        let header = serde_json::to_vec(&SiftScanHeader {
            scan: self.scan.config.clone(),
            labels: self.ranges.labels.clone(),
        })
        .map_err(|e| proto_error(format!("Failed to serialize SiftPositionScanExec: {e}")))?;
        let mut out = Vec::with_capacity(4 + header.len() + self.ranges.ids_zstd.len());
        out.extend_from_slice(&(header.len() as u32).to_le_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&self.ranges.ids_zstd);
        Ok(out)
    }

    pub fn decode_payload(buf: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
        let truncated = || proto_error("Truncated SiftPositionScanExec payload");
        let (len, rest) = buf.split_first_chunk::<4>().ok_or_else(truncated)?;
        let (header, ids_zstd) = rest
            .split_at_checked(u32::from_le_bytes(*len) as usize)
            .ok_or_else(truncated)?;
        let header: SiftScanHeader = serde_json::from_slice(header)
            .map_err(|e| proto_error(format!("Failed to deserialize SiftPositionScanExec: {e}")))?;
        if header.labels.is_empty() {
            return Err(proto_error("SiftPositionScanExec payload has no ranges"));
        }
        let full_schema = build_local_ensembl_provider(&header.scan)?.schema();
        let schema = match header.scan.projection.as_ref() {
            Some(projection) => Arc::new(full_schema.project(projection)?),
            None => full_schema,
        };
        let ranges = TranscriptRanges {
            ids_zstd: ids_zstd.to_vec(),
            labels: header.labels,
            uids: OnceLock::new(),
        };
        Ok(Arc::new(Self::new(
            EnsemblCacheScanExec::new(header.scan, schema),
            Arc::new(ranges),
        )))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SiftScanHeader {
    scan: EnsemblScanConfig,
    labels: Vec<u64>,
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
        let input = self
            .scan
            .execute_with_batch_rows(partition, context, SIFT_SCAN_BATCH_ROWS)?;
        let schema = Arc::clone(&self.schema);
        let ranges = Arc::clone(&self.ranges);
        let out_schema = Arc::clone(&schema);
        let stream = input.flat_map(move |batch| {
            let encoded = batch.and_then(|b| encode_sift_position_batch(&b, &ranges, &out_schema));
            let items: Vec<Result<RecordBatch>> = match encoded {
                Ok(batches) => batches.into_iter().map(Ok).collect(),
                Err(e) => vec![Err(e)],
            };
            futures::stream::iter(items)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// `TableProvider` whose rows are the Parquet parts of one chromosome's
/// `translation_sift` shard ([`SiftShardExec`] over [`SiftPositionScanExec`]).
#[derive(Debug)]
pub struct SiftShardTableProvider {
    scan: SiftPositionScanExec,
    shard_schema: SchemaRef,
}

impl SiftShardTableProvider {
    /// `scan_config` must describe a `translation` scan of one chromosome and
    /// pin its cache version; its projection is replaced by the columns the
    /// encoder reads. `sorted_ids` are the chromosome's sorted unique
    /// transcript `stable_id`s.
    pub fn try_new(
        mut scan_config: EnsemblScanConfig,
        sorted_ids: &[String],
        cache_version: &str,
    ) -> Result<Self> {
        let translation_schema = build_local_ensembl_provider(&scan_config)?.schema();
        let projection = sift_scan_projection(translation_schema.as_ref())?;
        let scan_schema = Arc::new(translation_schema.project(&projection)?);
        scan_config.projection = Some(projection);
        let shard_schema = translation_sift_output_schema(
            translation_schema.metadata(),
            &scan_config.cache_source_type,
            cache_version,
        );
        let ranges = TranscriptRanges::try_new(sorted_ids, scan_config.total_partitions)?;
        Ok(Self {
            scan: SiftPositionScanExec::new(
                EnsemblCacheScanExec::new(scan_config, scan_schema),
                Arc::new(ranges),
            ),
            shard_schema,
        })
    }
}

#[async_trait]
impl TableProvider for SiftShardTableProvider {
    fn schema(&self) -> SchemaRef {
        parquet_chunk_schema()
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
        Ok(Arc::new(SiftShardExec::new(
            Arc::new(self.scan.clone()),
            Arc::clone(&self.shard_schema),
        )))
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
        SiftPositionScanExec::new(scan, Arc::clone(&exec.ranges)),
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

    /// One row per `(range, uid, start, cdna_coding_start, source_file)`, whose
    /// position list is the given positions with `tag` as both blobs.
    type Row<'a> = (u32, u32, i64, Option<i64>, &'a str, &'a [i32], &'a [u8]);

    fn shuffled_batch(input: &[Row<'_>]) -> RecordBatch {
        let mut rows = EncodedRows::default();
        for &(range, uid, start, cdna, file, positions, tag) in input {
            rows.labels.push(0);
            rows.ranges.push(range);
            rows.uids.push(uid);
            rows.region_starts.push(source_region_start(file));
            rows.other_region
                .push(is_other_region(Some(file), Some(start)));
            rows.cdna_starts.push(cdna);
            rows.files.push(Some(file.to_string()));
            for &position in positions {
                rows.positions.push(position);
                rows.sift_blobs.push(tag.to_vec());
                rows.poly_blobs.push(tag.to_vec());
            }
            rows.list_ends.push(rows.positions.len() as i32);
        }
        rows.into_batch(&sift_position_scan_schema()).unwrap()
    }

    #[test]
    fn every_range_label_hashes_to_its_own_partition() {
        for n in [1, 2, 3, 8, 40] {
            let labels = range_labels(n).unwrap();
            assert_eq!(labels.len(), n);
            let schema = Arc::new(Schema::new(vec![Field::new(
                RANGE_LABEL_COLUMN,
                DataType::UInt64,
                false,
            )]));
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(labels))]).unwrap();
            let mut sizes = vec![0; n];
            BatchPartitioner::new_hash_partitioner(
                vec![Arc::new(Column::new(RANGE_LABEL_COLUMN, 0))],
                n,
                Time::new(),
            )
            .unwrap()
            .partition(batch, |partition, rows| {
                sizes[partition] = rows.num_rows();
                Ok(())
            })
            .unwrap();
            assert_eq!(sizes, vec![1; n]);
        }
    }

    #[test]
    fn ranges_are_contiguous_and_cover_every_transcript() {
        let ids: Vec<String> = (0..10).map(|i| format!("ENST{i:02}")).collect();
        let ranges = TranscriptRanges::try_new(&ids, 4).unwrap();
        let uids = ranges.uids().unwrap();
        let found: Vec<(u32, usize)> = ids
            .iter()
            .map(|id| (uids[id], ranges.range_of(uids[id], uids.len())))
            .collect();
        let expected: Vec<(u32, usize)> = [0, 0, 0, 1, 1, 2, 2, 2, 3, 3]
            .into_iter()
            .enumerate()
            .map(|(uid, range)| (uid as u32, range))
            .collect();
        assert_eq!(found, expected);
        // More partitions than transcripts, and no transcripts at all.
        let few = TranscriptRanges::try_new(&ids[..2], 8).unwrap();
        assert!((0..2).all(|uid| few.range_of(uid, 2) < 8));
        let none = TranscriptRanges::try_new(&[], 2).unwrap();
        assert!(none.uids().unwrap().is_empty());
    }

    /// The Rust choice of the kept copy against the SQL it stands in for, over
    /// all combinations of the ordering columns.
    #[tokio::test]
    async fn first_copies_match_the_dedup_query() {
        let files = [
            "/c/1/1-1000000.gz",
            "/c/1/1000001-2000000.gz",
            "/c/1/2000001-3000000.gz",
            "/c/1/9000001-10000000.gz",
            "/c/1/unparsed.gz",
            "/c/1/all.gz",
        ];
        let mut copies: Vec<(u32, i64, Option<i64>, &str)> = Vec::new();
        for uid in 0..400u32 {
            // Deterministic pseudo-random copies: 1 to 5 per transcript.
            let mut x = uid as usize * 7919 + 13;
            for _ in 0..1 + uid % 5 {
                x = (x * 1_103_515_245 + 12_345) % (1 << 31);
                let start = [500_000, 1_500_000, 2_500_000][(x >> 8) % 3];
                let cdna = [None, Some(5), Some(90)][(x >> 12) % 3];
                copies.push((uid, start, cdna, files[(x >> 16) % files.len()]));
            }
        }
        // The query leaves copies with equal ordering columns in any order; keep
        // one of them so that the winner is unique.
        copies.sort_by_key(|&(uid, start, cdna, file)| {
            (uid, is_other_region(Some(file), Some(start)), cdna, file)
        });
        copies.dedup_by_key(|&mut (uid, start, cdna, file)| {
            (uid, is_other_region(Some(file), Some(start)), cdna, file)
        });

        let table = RecordBatch::try_from_iter([
            (
                "chrom",
                Arc::new(StringArray::from(vec!["1"; copies.len()])) as ArrayRef,
            ),
            (
                "transcript_id",
                Arc::new(StringArray::from_iter_values(
                    copies.iter().map(|c| format!("T{:04}", c.0)),
                )),
            ),
            (
                "start",
                Arc::new(Int64Array::from_iter_values(copies.iter().map(|c| c.1))),
            ),
            (
                "cdna_coding_start",
                Arc::new(Int64Array::from_iter(copies.iter().map(|c| c.2))),
            ),
            (
                "source_file",
                Arc::new(StringArray::from_iter_values(copies.iter().map(|c| c.3))),
            ),
            (
                "copy",
                Arc::new(UInt32Array::from_iter_values(0..copies.len() as u32)),
            ),
        ])
        .unwrap();
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_batch("tl", table).unwrap();
        let kept = ctx
            .sql(&crate::cache_build::translation_dedup_query("tl", "1"))
            .await
            .unwrap()
            .select_columns(&["copy"])
            .unwrap()
            .collect()
            .await
            .unwrap();
        let by_sql: Vec<usize> = kept
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<arrow::datatypes::UInt32Type>()
                    .values()
                    .iter()
                    .map(|&v| v as usize)
                    .collect::<Vec<_>>()
            })
            .collect();

        // Two input batches, so a winner may come from either.
        let rows: Vec<Row<'_>> = copies
            .iter()
            .map(|&(uid, start, cdna, file)| (0, uid, start, cdna, file, &[][..], &[][..]))
            .collect();
        let split = rows.len() / 3;
        let batches = [
            shuffled_batch(&rows[..split]),
            shuffled_batch(&rows[split..]),
        ];
        let by_rust: Vec<usize> = first_copies(&batches)
            .unwrap()
            .iter()
            .map(|c| c.batch * split + c.row)
            .collect();
        assert_eq!(by_rust.len(), 400);
        assert_eq!(by_rust, by_sql);
    }

    /// Write `batches` as the workers do and splice the parts.
    async fn write_and_splice(batches: Vec<RecordBatch>, path: &std::path::Path) -> Result<usize> {
        let schema = translation_sift_output_schema(&HashMap::new(), "ensembl", "115");
        let mut builder = RecordBatchReceiverStreamBuilder::new(parquet_chunk_schema(), 2);
        let tx = builder.tx();
        let write_schema = Arc::clone(&schema);
        builder.spawn_blocking(move || write_ranges(&batches, &write_schema, &tx));
        let props = point_lookup_writer_properties(&schema, &["key"]);
        crate::parquet_chunks::collect_parquet_chunks(builder.build(), path, &props, |m| {
            check_key_order(m)
        })
        .await
        .map(|(rows, _)| rows)
    }

    fn read_shard(path: &std::path::Path) -> RecordBatch {
        let file = std::fs::File::open(path).unwrap();
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let schema = Arc::clone(reader.schema());
        let batches: Vec<_> = reader.build().unwrap().map(|b| b.unwrap()).collect();
        arrow::compute::concat_batches(&schema, &batches).unwrap()
    }

    #[tokio::test]
    async fn ranges_are_spliced_in_key_order_with_one_copy_per_transcript() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("chr1.parquet");
        let own = "/c/1/1000001-2000000.gz";
        let lower = "/c/1/1-1000000.gz";
        let rows = write_and_splice(
            vec![
                shuffled_batch(&[
                    (1, 3, 1_500_000, None, own, &[4], b"d"),
                    (0, 1, 1_500_000, None, own, &[1, 2], b"x"),
                    (2, 5, 1_500_000, None, own, &[], b""),
                ]),
                shuffled_batch(&[
                    (0, 1, 1_500_000, None, lower, &[1, 7], b"b"),
                    (0, 0, 1_500_000, None, own, &[9], b"a"),
                ]),
            ],
            &path,
        )
        .await
        .unwrap();
        assert_eq!(rows, 4);
        let shard = read_shard(&path);
        let uid1 = 1u64 << 32;
        assert_eq!(
            shard
                .column(0)
                .as_primitive::<arrow::datatypes::UInt64Type>()
                .values()
                .to_vec(),
            vec![9, uid1 | 1, uid1 | 7, (3 << 32) | 4]
        );
        let tags: Vec<&[u8]> = shard
            .column(2)
            .as_binary::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(tags, [b"a", b"b", b"b", b"d"]);
        assert_eq!(
            shard
                .schema()
                .metadata()
                .get(SIFT_BLOB_VERSION_KEY)
                .map(String::as_str),
            Some("2")
        );
    }

    #[tokio::test]
    async fn keys_out_of_order_fail_the_build() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("chr1.parquet");
        let own = "/c/1/1000001-2000000.gz";
        // Repeated position within a transcript.
        let row: Row<'_> = (0, 0, 1_500_000, None, own, &[4, 4], b"a");
        let err = write_and_splice(vec![shuffled_batch(&[row])], &path)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not follow"), "{err}");
        // A range holding lower keys than the range before it.
        let rows: [Row<'_>; 2] = [
            (0, 5, 1_500_000, None, own, &[1], b"a"),
            (1, 2, 1_500_000, None, own, &[1], b"b"),
        ];
        let err = write_and_splice(vec![shuffled_batch(&rows)], &path)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("starts at key"), "{err}");
        assert!(!path.exists());
    }
}
