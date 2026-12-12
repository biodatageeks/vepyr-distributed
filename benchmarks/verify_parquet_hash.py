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
import pyarrow.parquet as pq

ENTITY_SORT_KEYS = {
    "transcript": (["chrom", "start"], ["chrom", "stable_id"]),
    "exon": (["transcript_id", "start"], ["chrom", "transcript_id", "exon_number"]),
    "regulatory": (["chrom", "start"], ["chrom", "start", "end", "stable_id"]),
    "motif": (["chrom", "start"], ["chrom", "start", "end"]),
    "variation": (["tier", "start"], None),
}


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
        # Large variation shards (up to 145M rows / 2.5 GB): stream batch-by-batch
        # in physical file order while verifying monotonic (tier, start).
        prev_key = None
        for batch in pf.iter_batches(batch_size=65536):
            total_rows += batch.num_rows
            if sort_cols and batch.num_rows > 0:
                tiers = batch.column(batch.schema.get_field_index("tier")).to_pylist()
                starts = batch.column(batch.schema.get_field_index("start")).to_pylist()
                for t, s in zip(tiers, starts):
                    cur = (t, s)
                    if prev_key is not None and cur < prev_key:
                        is_sorted = False
                    prev_key = cur
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, batch.schema) as writer:
                writer.write_batch(batch)
            h.update(sink.getvalue().to_pybytes())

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
