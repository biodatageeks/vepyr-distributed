//! Parquet shards written on the workers and spliced on the coordinator.
//!
//! A worker writes one complete Parquet file per `(tier, part_idx)` and sends
//! its bytes as `(part_idx, tier, seq, rows, pq_chunk)` rows.
//! [`ParquetChunkSink`] sends them while the file is still being written, so
//! the transfer overlaps the encoding and needs no temporary file.
//! [`collect_parquet_chunks`] spools the files on the coordinator and copies
//! their column chunks into one shard in `(tier, part_idx)` order, without
//! decompressing them.

use arrow::array::{Array, ArrayRef, BinaryArray, Int8Array, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SendableRecordBatchStream;
use futures::StreamExt;
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::mpsc;

use crate::{TempDirGuard, TempFileGuard};

/// Bytes of one `pq_chunk`.
pub const PARQUET_CHUNK_BYTES: usize = 4 * 1024 * 1024;

pub fn parquet_chunk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("part_idx", DataType::UInt32, false),
        Field::new("tier", DataType::Int8, false),
        Field::new("seq", DataType::UInt32, false),
        // Rows of the file, on one of its chunks; 0 on the others.
        Field::new("rows", DataType::UInt32, false),
        Field::new("pq_chunk", DataType::Binary, false),
    ]))
}

/// `Write` target for a worker's Parquet writer. Every
/// [`PARQUET_CHUNK_BYTES`] written become one chunk row on `tx`. Must be used
/// on a blocking thread: a full channel blocks the writer.
pub struct ParquetChunkSink {
    tx: mpsc::Sender<Result<RecordBatch>>,
    schema: SchemaRef,
    tier: i8,
    part_idx: u32,
    seq: u32,
    buf: Vec<u8>,
}

impl ParquetChunkSink {
    pub fn new(tx: mpsc::Sender<Result<RecordBatch>>, tier: i8, part_idx: u32) -> Self {
        Self {
            tx,
            schema: parquet_chunk_schema(),
            tier,
            part_idx,
            seq: 0,
            buf: Vec::with_capacity(PARQUET_CHUNK_BYTES),
        }
    }

    fn send(&mut self, len: usize, rows: u32) -> std::io::Result<()> {
        let batch = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(UInt32Array::from(vec![self.part_idx])) as ArrayRef,
                Arc::new(Int8Array::from(vec![self.tier])),
                Arc::new(UInt32Array::from(vec![self.seq])),
                Arc::new(UInt32Array::from(vec![rows])),
                Arc::new(BinaryArray::from(vec![&self.buf[..len]])),
            ],
        )
        .map_err(std::io::Error::other)?;
        self.seq += 1;
        self.buf.drain(..len);
        self.tx.blocking_send(Ok(batch)).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "chunk stream was closed")
        })
    }

    /// Send the remaining bytes with the row count of the finished file.
    pub fn finish(mut self, rows: usize) -> Result<()> {
        let rows = u32::try_from(rows)
            .map_err(|_| DataFusionError::Execution(format!("{rows} rows in one Parquet part")))?;
        let len = self.buf.len();
        self.send(len, rows).map_err(DataFusionError::from)
    }
}

impl Write for ParquetChunkSink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.buf.extend_from_slice(data);
        while self.buf.len() >= PARQUET_CHUNK_BYTES {
            self.send(PARQUET_CHUNK_BYTES, 0)?;
        }
        Ok(data.len())
    }

    /// Keeps a partial chunk: only [`Self::finish`] sends one.
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Drain a distributed chunk stream into one spool file per `(tier, part_idx)`,
/// then splice every row group in `(tier, part_idx)` order into `shard_path`
/// with `SerializedRowGroupWriter::append_column`.
///
/// `props` supplies the declared sorting columns. `check` sees the metadata of
/// the finished file before it is renamed into place. Returns the row count and
/// the received Parquet bytes; a stream without rows writes no shard.
pub async fn collect_parquet_chunks(
    mut stream: SendableRecordBatchStream,
    shard_path: &Path,
    props: &WriterProperties,
    check: impl FnOnce(&ParquetMetaData) -> Result<()>,
) -> Result<(usize, u64)> {
    let spool_guard = TempDirGuard::create("vepyr_pqspool")?;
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
                    "Out-of-order or missing Parquet chunk for tier={t} part={p}: expected seq={}, got seq={seq}",
                    *exp
                )));
            }
            *exp += 1;
            *declared_rows.entry((t, p)).or_insert(0) += rows_val;

            wire_bytes += payload.len() as u64;
            let entry = match spool_files.entry((t, p)) {
                std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::btree_map::Entry::Vacant(v) => {
                    let path = spool_dir.join(format!("t{t}_p{p:05}.parquet"));
                    let f = File::create(&path).map_err(|e| {
                        DataFusionError::Execution(format!(
                            "Failed to create Parquet spool file '{}': {e}",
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
    let mut props_builder = WriterProperties::builder()
        .set_sorting_columns(props.sorting_columns().map(|s| s.to_vec()));
    if let Some(kv) = kv_meta {
        props_builder = props_builder.set_key_value_metadata(Some(kv));
    }
    let props = Arc::new(props_builder.build());

    if let Some(parent) = out_tmp.path().parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            DataFusionError::Execution(format!("Failed to create '{}': {e}", parent.display()))
        })?;
    }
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
                "Parquet part row count mismatch for tier={t} part={p}: declared {expected}, spliced {shard_rows}"
            )));
        }
        total_rows += shard_rows;
        let _ = std::fs::remove_file(&path);
    }

    let metadata = file_writer
        .close()
        .map_err(|e| DataFusionError::Execution(format!("SerializedFileWriter close: {e}")))?;
    check(&metadata)?;
    out_tmp.persist(shard_path)?;

    Ok((total_rows, wire_bytes))
}
