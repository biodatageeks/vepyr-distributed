#!/usr/bin/env python3
"""Compute a deterministic content SHA-256 digest of a Parquet cache shard.

Reads the Parquet file via PyArrow, verifies the expected upstream sort order
for the given entity, sorts by a unique canonical key when needed, and hashes
the Arrow IPC stream of all columns plus schema metadata so distributed shards
can be compared directly against single-node VEPYR builds independent of
Parquet row-group boundaries.
"""

import hashlib
import json
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ENTITY_SORT_KEYS = {
    "transcript": (["chrom", "start"], ["chrom", "stable_id"]),
    "exon": (["transcript_id", "start"], ["chrom", "transcript_id", "exon_number"]),
    "regulatory": (
        ["chrom", "start"],
        ["chrom", "start", "end", "stable_id", "source_file"],
    ),
    "motif": (["chrom", "start"], ["chrom", "start", "end"]),
    "variation": (["tier", "start"], None),
}


def canonicalize_array(arr: pa.Array) -> pa.Array:
    """Zero out undefined primitive values behind null bitmap slots so IPC
    serialization is deterministic and invariant to Parquet decoder buffer reuse."""
    t = arr.type
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        child = canonicalize_array(arr.values)
        if pa.types.is_large_list(t):
            return pa.LargeListArray.from_arrays(arr.offsets, child, mask=arr.is_null())
        return pa.ListArray.from_arrays(arr.offsets, child, mask=arr.is_null())
    if (pa.types.is_floating(t) or pa.types.is_integer(t)) and arr.null_count > 0:
        filled = pc.fill_null(arr, pa.scalar(0, type=t))
        orig_bufs = arr.buffers()
        filled_bufs = filled.buffers()
        # Preserve original validity bitmap (normalized to zero offset if sliced)
        validity = (
            pa.concat_arrays([pa.array([], type=pa.bool_()), arr.is_valid()]).buffers()[1]
            if arr.offset != 0
            else orig_bufs[0]
        )
        return pa.Array.from_buffers(
            t, len(arr), [validity, filled_bufs[1]], null_count=arr.null_count, offset=0
        )
    return arr


def hash_parquet_content(path: str, entity: str) -> dict:
    pf = pq.ParquetFile(path)
    meta = pf.metadata
    schema = pf.schema_arrow
    sort_cols, canonical_key = ENTITY_SORT_KEYS.get(entity, ([], None))

    h = hashlib.sha256()
    # Include schema field names, types, and cache identity metadata
    schema_desc = [
        (f.name, str(f.type), f.nullable) for f in schema
    ]
    kv = {
        k.decode(): v.decode()
        for k, v in (schema.metadata or {}).items()
        if k.startswith(b"bio.vep.")
    }
    h.update(json.dumps({"fields": schema_desc, "meta": kv}, sort_keys=True).encode())

    is_sorted = True
    total_rows = 0

    if canonical_key is not None:
        # Context entities fit easily in memory: verify physical sort order and
        # hash after canonical unique-key sort (handles tie-breaking within equal start).
        table = pq.read_table(path)
        total_rows = table.num_rows
        if sort_cols and total_rows > 1:
            cols = [table[c].to_pylist() for c in sort_cols]
            prev = tuple(col[0] for col in cols)
            for i in range(1, total_rows):
                cur = tuple(col[i] for col in cols)
                if cur < prev:
                    is_sorted = False
                    break
                prev = cur
        ordered = table.sort_by([(c, "ascending") for c in canonical_key])
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, ordered.schema) as writer:
            for batch in ordered.to_batches(max_chunksize=65536):
                writer.write_batch(batch)
        h.update(sink.getvalue().to_pybytes())
    else:
        # Large variation shards (up to 145M rows / 2.5 GB): stream in physical
        # file order while verifying monotonic (tier, start), rechunking into
        # fixed 65,536-row batches so the content hash is completely invariant
        # to Parquet row-group boundaries.
        prev_key = None
        chunk_rows = 65536
        pending: list[pa.RecordBatch] = []
        pending_rows = 0

        def flush_batch(batch: pa.RecordBatch) -> None:
            clean = pa.RecordBatch.from_arrays(
                [canonicalize_array(c) for c in batch.columns], schema=batch.schema
            )
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, clean.schema) as writer:
                writer.write_batch(clean)
            h.update(sink.getvalue().to_pybytes())

        for batch in pf.iter_batches(batch_size=chunk_rows):
            if batch.num_rows == 0:
                continue
            total_rows += batch.num_rows
            if sort_cols:
                tiers = batch.column(batch.schema.get_field_index("tier")).to_pylist()
                starts = batch.column(batch.schema.get_field_index("start")).to_pylist()
                for t, s in zip(tiers, starts):
                    cur = (t, s)
                    if prev_key is not None and cur < prev_key:
                        is_sorted = False
                    prev_key = cur
            pending.append(batch)
            pending_rows += batch.num_rows
            while pending_rows >= chunk_rows:
                combined = (
                    pending[0]
                    if len(pending) == 1
                    else pa.Table.from_batches(pending).combine_chunks().to_batches()[0]
                )
                flush_batch(combined.slice(0, chunk_rows))
                rem = combined.slice(chunk_rows)
                if rem.num_rows > 0:
                    pending = [rem]
                    pending_rows = rem.num_rows
                else:
                    pending = []
                    pending_rows = 0

        if pending_rows > 0:
            combined = (
                pending[0]
                if len(pending) == 1
                else pa.Table.from_batches(pending).combine_chunks().to_batches()[0]
            )
            flush_batch(combined)

    return {
        "rows": total_rows,
        "row_groups": meta.num_row_groups,
        "cache_version": kv.get("bio.vep.cache_version"),
        "cache_source_type": kv.get("bio.vep.cache_source_type"),
        "is_sorted": is_sorted,
        "content_sha256": h.hexdigest(),
    }


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit("Usage: verify_parquet_hash.py <parquet_path> <entity>")
    res = hash_parquet_content(sys.argv[1], sys.argv[2])
    print(json.dumps(res))
    if not res["is_sorted"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
