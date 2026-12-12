#!/usr/bin/env bash
# Reproducible n=5 GCP benchmark harness for biodatageeks/vepyr-distributed.
# Interleaves M in {1, 2, 4} per repetition across 7 workloads (105 runs total).
set -euo pipefail

PROJECT="${GCP_PROJECT:?Set GCP_PROJECT to your GCP project ID}"
ZONE="${GCP_ZONE:-europe-central2-a}"
GCS_OUT="${GCS_OUT:-}"
OUT_DIR="${OUT_DIR:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"
JSONL="${JSONL:-$OUT_DIR/gcp_n5_results.jsonl}"
mkdir -p "$OUT_DIR"

W1="${W1:-http://127.0.0.1:9001}"
W2="${W2:-http://10.186.0.11:9001,http://10.186.0.8:9001}"
W4="${W4:-http://10.186.0.11:9001,http://10.186.0.8:9001,http://10.186.0.9:9001,http://10.186.0.10:9001}"

ssh_run() {
  local host="$1"
  local cmd="$2"
  gcloud compute ssh "$host" \
    --project="$PROJECT" \
    --zone="$ZONE" \
    --ssh-flag="-o ServerAliveInterval=30" \
    --ssh-flag="-o ServerAliveCountMax=20" \
    --command="$cmd" 2>&1
}

backup_gcs() {
  if [ -n "$GCS_OUT" ]; then
    gcloud storage cp "$JSONL" "$GCS_OUT/gcp_n5_results.jsonl" --project="$PROJECT" >/dev/null 2>&1 || true
  fi
}

run_annotate_rep() {
  local tag="$1" host="$2" workers="$3" M="$4" chrom_flag="$5" parts="$6" rep="$7"
  local out_file="/data/scratch/n5_${tag}_m${M}_r${rep}.vcf.zst"
  echo "[$(date -u +%FT%TZ)] START $tag M=$M rep=$rep/5 (host=$host, parts=$parts)"
  local raw
  raw=$(ssh_run "$host" "
    set -euo pipefail
    rm -f '$out_file'
    JSON=\$(/data/bin/vepyr_coord annotate \
      --workers '$workers' \
      --vcf /data/input/HG002_normalized.vcf.gz \
      --cache /data/cache_v011_chr1_22 \
      --fasta /data/ref/Homo_sapiens.GRCh38.dna.primary_assembly.fa \
      --out '$out_file' \
      $chrom_flag \
      --partitions $parts \
      --local-workers 1 \
      --partitions-per-task 2 \
      --overwrite)
    SHA=\$(zstdcat '$out_file' | grep -v '^#' | sha256sum | awk '{print \$1}')
    rm -f '$out_file'
    python3 -c '
import json, sys
d = json.loads(sys.argv[1])
d[\"bench_tag\"] = sys.argv[2]
d[\"M\"] = int(sys.argv[3])
d[\"rep\"] = int(sys.argv[4])
d[\"verified_body_sha256\"] = sys.argv[5]
print(\"RESULT_JSON:\" + json.dumps(d))
' \"\$JSON\" '$tag' '$M' '$rep' \"\$SHA\"
  ")
  local line
  line=$(echo "$raw" | grep '^RESULT_JSON:' | tail -n 1 | sed 's/^RESULT_JSON://')
  if [ -z "$line" ]; then
    echo "ERROR: Missing RESULT_JSON for $tag M=$M rep=$rep"
    echo "$raw"
    return 1
  fi
  echo "$line" >> "$JSONL"
  echo "[$(date -u +%FT%TZ)] DONE  $tag M=$M rep=$rep/5 => $line"
}

run_cache_rep() {
  local tag="$1" host="$2" workers="$3" M="$4" entity="$5" chrom="$6" rep="$7"
  local out_dir="/data/scratch/n5_${tag}_m${M}_r${rep}"
  echo "[$(date -u +%FT%TZ)] START $tag M=$M rep=$rep/5 (host=$host, entity=$entity, chrom=$chrom)"
  local raw
  raw=$(ssh_run "$host" "
    set -euo pipefail
    rm -rf '$out_dir'
    JSON=\$(/data/bin/vepyr_coord build-cache \
      --workers '$workers' \
      --raw-cache /data/raw_cache/homo_sapiens_merged/116_GRCh38 \
      --out '$out_dir' \
      --entity '$entity' \
      --source-type merged \
      --chrom '$chrom' \
      --partitions-per-task 2 \
      --overwrite)
    SHARD=\$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])[\"output_path\"])' \"\$JSON\")
    HASH_JSON=\$(python3 /data/bin/verify_parquet_hash.py \"\$SHARD\" '$entity')
    REF_SHARD=\"/data/cache_v011_chr1_22/${entity}/chr${chrom}.parquet\"
    REF_HASH=\"\"
    if [ -f \"\$REF_SHARD\" ]; then
      REF_HASH=\$(python3 /data/bin/verify_parquet_hash.py \"\$REF_SHARD\" '$entity' | python3 -c 'import json,sys; print(json.load(sys.stdin)[\"content_sha256\"])')
    else
      echo \"WARNING: Reference single-node shard not found at \$REF_SHARD; skipping single-node hash comparison\" >&2
    fi
    rm -rf '$out_dir'
    python3 -c '
import json, sys
d = json.loads(sys.argv[1])
h = json.loads(sys.argv[5])
ref = sys.argv[6]
d[\"bench_tag\"] = sys.argv[2]
d[\"M\"] = int(sys.argv[3])
d[\"rep\"] = int(sys.argv[4])
d[\"verified_content_sha256\"] = h[\"content_sha256\"]
d[\"verified_is_sorted\"] = h[\"is_sorted\"]
d[\"verified_row_groups\"] = h[\"row_groups\"]
if ref:
    d[\"ref_single_node_sha256\"] = ref
    d[\"matches_single_node\"] = (h[\"content_sha256\"] == ref)
    if not d[\"matches_single_node\"]:
        sys.exit(f\"HASH MISMATCH vs single-node: got {h[\x27content_sha256\x27]} expected {ref}\")
print(\"RESULT_JSON:\" + json.dumps(d))
' \"\$JSON\" '$tag' '$M' '$rep' \"\$HASH_JSON\" \"\$REF_HASH\"
  ")
  local line
  line=$(echo "$raw" | grep '^RESULT_JSON:' | tail -n 1 | sed 's/^RESULT_JSON://')
  if [ -z "$line" ]; then
    echo "ERROR: Missing RESULT_JSON for $tag M=$M rep=$rep"
    echo "$raw"
    return 1
  fi
  echo "$line" >> "$JSONL"
  echo "[$(date -u +%FT%TZ)] DONE  $tag M=$M rep=$rep/5 => $line"
}

for rep in 1 2 3 4 5; do
  run_annotate_rep "A2_annotate_chr1" "worker-1" "$W1" 1 "--chrom chr1" 2 "$rep"
  run_annotate_rep "A2_annotate_chr1" "master"   "$W2" 2 "--chrom chr1" 4 "$rep"
  run_annotate_rep "A2_annotate_chr1" "master"   "$W4" 4 "--chrom chr1" 8 "$rep"
done
backup_gcs

for ent_tag in "B1_cache_transcript_chr1:transcript" "B4a_cache_exon_chr1:exon" "B4b_cache_regulatory_chr1:regulatory"; do
  tag="${ent_tag%%:*}"
  ent="${ent_tag#*:}"
  for rep in 1 2 3 4 5; do
    run_cache_rep "$tag" "worker-1" "$W1" 1 "$ent" "1" "$rep"
    run_cache_rep "$tag" "master"   "$W2" 2 "$ent" "1" "$rep"
    run_cache_rep "$tag" "master"   "$W4" 4 "$ent" "1" "$rep"
  done
  backup_gcs
done

for rep in 1 2 3 4 5; do
  run_cache_rep "B2_cache_variation_chr22" "worker-1" "$W1" 1 "variation" "22" "$rep"
  run_cache_rep "B2_cache_variation_chr22" "master"   "$W2" 2 "variation" "22" "$rep"
  run_cache_rep "B2_cache_variation_chr22" "master"   "$W4" 4 "variation" "22" "$rep"
done
backup_gcs

for rep in 1 2 3 4 5; do
  run_annotate_rep "A1_annotate_full_chr1_22" "worker-1" "$W1" 1 "" 32 "$rep"
  run_annotate_rep "A1_annotate_full_chr1_22" "master"   "$W2" 2 "" 32 "$rep"
  run_annotate_rep "A1_annotate_full_chr1_22" "master"   "$W4" 4 "" 32 "$rep"
  backup_gcs
done

for rep in 1 2 3 4 5; do
  run_cache_rep "B3_cache_variation_chr1" "worker-1" "$W1" 1 "variation" "1" "$rep"
  run_cache_rep "B3_cache_variation_chr1" "master"   "$W2" 2 "variation" "1" "$rep"
  run_cache_rep "B3_cache_variation_chr1" "master"   "$W4" 4 "variation" "1" "$rep"
  backup_gcs
done
