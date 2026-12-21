# Cluster Deployment & Reproducibility Guide

This guide describes how to deploy `vepyr-distributed` on a multi-node Linux cluster (e.g., GCP `europe-central2-a` with 1 coordinator `e2-small` and $M \in \{1, 2, 4\}$ workers `n2-highmem-2`) and verify bit-exact parity.

## Prerequisites

- Linux `x86_64` or macOS `arm64`, Rust `>= 1.94.0`
- Internal TCP connectivity between coordinator and workers on the Arrow Flight port (default `9001`)
- Identical local paths on all worker nodes for:
  - Input indexed VCF + `.tbi` (e.g. `/data/input/HG002_normalized.vcf.gz{,.tbi}`)
  - Reference FASTA + `.fai` (e.g. `/data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa{,.fai}`)
  - VEPYR Parquet cache directory for `annotate` (e.g. `/data/cache_v011_chr1_22`)
  - Raw Ensembl VEP cache root for `build-cache` (e.g. `/data/raw_cache/homo_sapiens_merged/116_GRCh38`)
- On the coordinator node:
  - Input `.vcf.gz` + `.tbi` (for partition planning via `.tbi`)
  - Cache manifests (`chrom_manifest.json`) + one metadata shard (e.g., `chr22.parquet`) + FASTA `.fai` (for VCF header generation in `annotate`)
  - Raw Ensembl cache `info.txt` + schema sample (for SQL planning in `build-cache`)

## 1. Build & Distribute Binaries

Build release binaries on a Linux worker node (or CI runner):

```bash
cargo build --release --bins
```

Copy `target/release/vepyr_worker` to `/data/bin/vepyr_worker` on all worker nodes and `target/release/vepyr_coord` to `/data/bin/vepyr_coord` on the coordinator node (and on `worker-1` if measuring single-node $M = 1$ baselines on identical worker hardware).

## 2. Start Worker Daemons

> **Security & scratch disk note:** `vepyr_worker` binds to `127.0.0.1:9001` by default because Arrow Flight gRPC runs without built-in TLS or authentication; any reachable client can read files accessible to the worker process. Only bind to `0.0.0.0:9001` inside an isolated private VPC with firewall rules restricting port `9001` strictly to the coordinator, and run the daemon as an unprivileged user with read-only data mounts. For large `variation` builds (up to 2.5 GB on `chr1`) and whole-genome VCF spooling, set `TMPDIR=/data/scratch` on **both** the coordinator and workers so temporary shards are written to SSD rather than `tmpfs` RAM.

On each worker node (`worker-1..4`):

```bash
nohup /data/bin/vepyr_worker --listen 0.0.0.0:9001 </dev/null >/data/scratch/vepyr_worker.log 2>&1 &
```

> **CPU use per worker:** how much annotation a worker runs at once is set by the coordinator, not the worker: `--partitions-per-task` is the number of partition streams per worker, and `--local-workers` is the annotation `workers` setting used inside each stream. Neither one sizes the worker's thread pool. `vepyr_worker` starts a Tokio runtime with one thread per CPU core; to make it smaller, set `TOKIO_WORKER_THREADS` when starting the daemon, for example when several workers or other jobs share a machine:
>
> ```bash
> TOKIO_WORKER_THREADS=4 nohup /data/bin/vepyr_worker --listen 0.0.0.0:9001 </dev/null >/data/scratch/vepyr_worker.log 2>&1 &
> ```
>
> This limits only the runtime's worker threads. Tokio's blocking pool is separate, so this is not a hard CPU limit; use `taskset`, cgroups or container CPU limits for that. With one worker per machine, keep the default. On a 16-core machine, capping threads saved about 2% with 4 workers on the machine and nothing measurable with 8 (HG002 whole genome), so it is a tool for sharing a machine, not for speed.

Verify port reachability from the coordinator:

```bash
for ip in 10.186.0.11 10.186.0.8 10.186.0.9 10.186.0.10; do
  bash -c "exec 3<>/dev/tcp/$ip/9001" 2>/dev/null && echo "$ip:9001 OK" || echo "$ip:9001 FAIL"
done
```

## 3. Running Distributed Benchmarks

### Annotation (Single Chromosome `chr1` & Full Genome `chr1–22`)

Recommended settings on 2-vCPU workers (`n2-highmem-2`): `--local-workers 1 --partitions-per-task 2` (2 concurrent streams per node matching 2 vCPUs without oversubscription).

`--partitions-per-task` defaults to 2 and must be at least 2 when several workers are given: `datafusion-distributed` only sends work over the network for plans with more than one partition, so `annotate` rejects a value of 1 instead of running everything on the coordinator (`build-cache` logs a warning and raises 1 to 2).

> **Single-worker (`M = 1`) execution note:** `datafusion-distributed` omits its network boundary for 1-task plans and runs the entire plan in-process inside `vepyr_coord`, leaving the remote worker idle while consuming worker-equivalent RAM (for example, ~4.65 GiB RSS for `chr1 translation`) and reading raw input/cache files locally on the coordinator. To prevent accidental OOMs on lightweight coordinators (such as a 2 GiB `e2-small`), `vepyr_coord` refuses a single non-loopback `--workers` URL unless `--allow-local-exec` is passed explicitly. Loopback single-worker URLs (`127.0.0.1`, `localhost`, `::1`) and multi-worker clusters (`M >= 2`) work without the flag.

> **Exon-density cost weighting (multi-chromosome runs):** when planning more than one contig, `vepyr_coord` weights each contig's `.tbi` byte estimate by `1 + β * (exons_k / Mb)` (default `β = 0.10`), reading exon counts from `<--cache>/exon/chrom_manifest.json` (with an approximate fallback to `transcript/chrom_manifest.json` × 9.0 exons/transcript). Both the manifest lookup and the `VEPYR_EXON_COST_WEIGHT` environment variable (set `0` to disable weighting; clamped to `[0.0, 2.0]`) are read **only on the coordinator**, not on the workers. On a thin coordinator where `--cache` does not expose a readable manifest, planning logs an `info` line and falls back to raw `.tbi` bytes: output stays bit-identical, but cut boundaries and multi-worker load balance revert to unweighted byte splits (so keep the tiny `chrom_manifest.json` files present on the coordinator to retain the whole-genome balance gains). Single-chromosome runs (`--chrom chr1`) are unaffected.

```bash
W4="http://10.186.0.11:9001,http://10.186.0.8:9001,http://10.186.0.9:9001,http://10.186.0.10:9001"

# Single chromosome chr1 (8 balanced intra-chromosome partitions)
/data/bin/vepyr_coord annotate \
  --workers "$W4" \
  --vcf /data/input/HG002_normalized.vcf.gz \
  --cache /data/cache_v011_chr1_22 \
  --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
  --out /data/scratch/chr1_m4.vcf.zst \
  --chrom chr1 \
  --partitions 8 \
  --local-workers 1 \
  --partitions-per-task 2

# Full genome chr1-22 (32 balanced intra-chromosome partitions)
/data/bin/vepyr_coord annotate \
  --workers "$W4" \
  --vcf /data/input/HG002_normalized.vcf.gz \
  --cache /data/cache_v011_chr1_22 \
  --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
  --out /data/scratch/hg002_m4.vcf.zst \
  --partitions 32 \
  --local-workers 1 \
  --partitions-per-task 2
```

### Cache Construction (`transcript`, `variation` & `translation`)

```bash
# Context entity (distributed NetworkShuffleExec deduplication)
/data/bin/vepyr_coord build-cache \
  --workers "$W4" \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity transcript \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2

# Variation entity (unwrapped BGZF partitions + zero-recompression Parquet splicing)
/data/bin/vepyr_coord build-cache \
  --workers "$W4" \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity variation \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2

# Translation entities: translation_core and translation_sift (one JSON report each).
# Repeat the command after an interrupted run: a finished dataset is kept.
/data/bin/vepyr_coord build-cache \
  --workers "$W4" \
  --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
  --out /data/scratch/cache_out \
  --entity translation \
  --source-type merged \
  --chrom 1 \
  --partitions-per-task 2
```

Every `build-cache` run also writes `reference_policy.json` and `chr_synonyms.txt` into `--out`, copied from the raw cache's `info.txt` BAM setting and `chr_synonyms.txt` as single-node vepyr writes them; vepyr refuses a merged or RefSeq cache without the policy. A run into an `--out` converted from a different raw cache stops before writing any shard.

## 4. End-to-End Parity Verification

Each `vepyr_coord` run emits a structured JSON report containing `rows`, `wire_bytes` (compressed bytes received from workers; also as `wire_zstd_bytes` unless the output is BGZF), `output_format`, `plan_s`, `flight_exec_s`, `assemble_s`, and `total_s`. To verify canonical VCF body SHA-256 on `.vcf.zst` output:

```bash
zstdcat /data/scratch/chr1_m4.vcf.zst | grep -v '^#' | sha256sum
```

For `.vcf.gz` (BGZF) output, use `bgzip -dc /data/scratch/chr1_m4.vcf.gz | grep -v '^#' | sha256sum`.

To verify end-to-end cache correctness, point `--cache` to a cache directory containing the distributed-built `transcript` and `variation` shards and compare the resulting VCF body SHA-256 against Ensembl VEP 116.
