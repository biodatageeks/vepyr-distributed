//! Self-contained 2-worker localhost Arrow Flight integration tests for
//! `vepyr-distributed` comparing distributed execution against upstream
//! single-node `datafusion-bio-function-vep`.

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_bio_format_ensembl_cache::{
    CacheSourceType, EnsemblEntityKind, VEP_CACHE_VERSION_METADATA_KEY,
};
use datafusion_bio_format_vcf::serializer::batch_to_vcf_lines_for_file_format;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_function_vep::cache::build::{
    CacheBuildOptions, build_parquet_context_entity_chrom, build_parquet_translation_core_chrom,
    build_parquet_translation_sift_chrom, build_parquet_variation_chrom,
};
use datafusion_bio_function_vep::register_vep_functions;
use datafusion_distributed::{DistributedExt, Worker, WorkerQueryContext};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use vepyr_distributed::annotate_exec::{
    BodyCodec, VepAnnotateConfig, VepAnnotateTableProvider, build_output_header,
    input_sample_names, stream_vcf_chunks_to_writer,
};
use vepyr_distributed::bgzf::BGZF_EOF;
use vepyr_distributed::cache_build::{build_distributed_cache, build_distributed_cache_chrom};
use vepyr_distributed::cache_scan_exec::{DistributedEnsemblTableProvider, EnsemblScanConfig};
use vepyr_distributed::codec::VepDistributedCodec;
use vepyr_distributed::partitioner::{
    BalancedPartitionSpec, RegionRange, plan_balanced_vcf_partitions,
};
use vepyr_distributed::{build_coordinator_context, build_worker};

async fn spawn_localhost_worker() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TcpListenerStream::new(listener);
    let worker = build_worker();
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(worker.into_worker_server())
            .serve_with_incoming(incoming)
            .await;
    });
    // Yield briefly so tonic accepts connections immediately.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (format!("http://{addr}"), handle)
}

/// Build a synthetic Ensembl raw cache with non-116 `cache_version = 115` and a
/// multi-block BGZF `22/all_vars.gz` containing both warm (AF >= 0.01) and cold
/// variant rows.
fn write_synthetic_variation_raw_cache(root: &Path, total_rows: usize) {
    let chrom_dir = root.join("22");
    fs::create_dir_all(&chrom_dir).unwrap();

    let cols = "chr,variation_name,failed,somatic,start,end,allele_string,strand,\
                clin_sig,phenotype_or_disease,clin_sig_allele,clin_sig_ref_allele,\
                clinical_impact,pubmed,var_synonyms,\
                AF,AFR,AMR,EAS,EUR,SAS,\
                gnomADe,gnomADe_AFR,gnomADe_AMR,gnomADe_ASJ,gnomADe_EAS,gnomADe_FIN,\
                gnomADe_NFE,gnomADe_REMAINING,gnomADe_SAS,gnomADe_MID,\
                gnomADg,gnomADg_AFR,gnomADg_AMI,gnomADg_AMR,gnomADg_ASJ,gnomADg_EAS,\
                gnomADg_FIN,gnomADg_MID,gnomADg_NFE,gnomADg_REMAINING,gnomADg_SAS";
    let info = format!(
        "species\thomo_sapiens\n\
         assembly\tGRCh38\n\
         cache_version\t115\n\
         var_type\ttabix\n\
         source_COSMIC\t102\n\
         source_dbSNP\t156\n\
         source_ClinVar\t202509\n\
         source_HGMD-PUBLIC\t20204\n\
         source_1000genomes\tphase3\n\
         source_gnomADe\tv4.1\n\
         source_gnomADg\tv4.1\n\
         variation_cols\t{cols}\n"
    );
    fs::write(root.join("info.txt"), info).unwrap();

    let gz_file = File::create(chrom_dir.join("all_vars.gz")).unwrap();
    let mut writer = noodles_bgzf::Writer::new(gz_file);

    for i in 0..total_rows {
        let pos = 10_000_000 + (i as u64) * 10;
        let is_warm = i % 10 == 0;
        let af = if is_warm { "T:0.25" } else { "T:0.0005" };
        let gnomadg = if is_warm { "T:0.22" } else { "." };
        let clin_sig = if i % 25 == 0 { "benign" } else { "." };
        let clin_sig_allele = if i % 25 == 0 { "T:benign" } else { "." };
        let pheno = if i % 25 == 0 { "1" } else { "." };
        // 42 tab-separated columns matching `variation_cols`
        writeln!(
            writer,
            "22\trs{pos}\t.\t.\t{pos}\t.\tC/T\t.\t{clin_sig}\t{pheno}\t{clin_sig_allele}\t.\t.\t.\t.\t\
             {af}\t.\t.\t.\t.\t.\t\
             .\t.\t.\t.\t.\t.\t.\t.\t.\t.\t\
             {gnomadg}\t.\t.\t.\t.\t.\t.\t.\t.\t.\t."
        )
        .unwrap();
        // Flush BGZF block every 500 rows so the file spans multiple BGZF blocks
        // and exercises multi-partition BGZF slicing across workers.
        if (i + 1) % 500 == 0 {
            writer.flush().unwrap();
        }
    }
    writer.finish().unwrap();
}

fn read_all_batches(path: &Path) -> Vec<RecordBatch> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    reader.map(|b| b.unwrap()).collect()
}

fn concat_batches(batches: &[RecordBatch]) -> RecordBatch {
    arrow::compute::concat_batches(&batches[0].schema(), batches).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_variation_build_matches_single_node_and_respects_cache_version() {
    let tmp = tempfile::tempdir().unwrap();
    let raw_root = tmp.path().join("raw_115_GRCh38");
    write_synthetic_variation_raw_cache(&raw_root, 2_500);

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    // 1. Distributed build over 2 real Arrow Flight workers
    let dist_out = tmp.path().join("dist_out");
    let dist_res = build_distributed_cache_chrom(
        &workers,
        raw_root.to_str().unwrap(),
        dist_out.to_str().unwrap(),
        "variation",
        "merged",
        "22",
        2,
        None,
        false,
        false,
    )
    .await
    .unwrap();

    assert_eq!(dist_res.rows, 2_500);
    assert_eq!(dist_res.cache_version, "115");

    // 2. Overwrite protection: rebuilding without overwrite must fail
    let overwrite_err = build_distributed_cache_chrom(
        &workers,
        raw_root.to_str().unwrap(),
        dist_out.to_str().unwrap(),
        "variation",
        "merged",
        "22",
        2,
        None,
        false,
        false,
    )
    .await
    .unwrap_err();
    assert!(overwrite_err.to_string().contains("--overwrite"));

    // 3. Mismatched --cache-version must be rejected
    let ver_err = build_distributed_cache_chrom(
        &workers,
        raw_root.to_str().unwrap(),
        dist_out.to_str().unwrap(),
        "variation",
        "merged",
        "22",
        2,
        Some("116"),
        true,
        false,
    )
    .await
    .unwrap_err();
    assert!(ver_err.to_string().contains("115"));

    // 4. Upstream single-node build on the exact same synthetic raw cache
    let single_out = tmp.path().join("single_out");
    let opts = CacheBuildOptions {
        cache_root: raw_root.to_str().unwrap().to_string(),
        output_dir: single_out.to_str().unwrap().to_string(),
        partitions: 2,
        cache_source_type: CacheSourceType::Merged,
        cache_version: "115".to_string(),
        overwrite: true,
        chrom_filter: Some(vec!["22".to_string()]),
    };
    let single_entry = build_parquet_variation_chrom(&opts, "22").await.unwrap();
    assert_eq!(single_entry.rows, 2_500);

    // 5. Compare schema, cache_version metadata, PageIndex, and EVERY row/column
    let dist_path = dist_out.join("variation/chr22.parquet");
    let single_path = single_out.join("variation/chr22.parquet");

    let dist_meta = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&File::open(&dist_path).unwrap())
        .unwrap();
    assert!(dist_meta.column_index().is_some());
    assert!(dist_meta.offset_index().is_some());

    let dist_builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&dist_path).unwrap()).unwrap();
    let single_builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&single_path).unwrap()).unwrap();
    assert_eq!(
        dist_builder
            .schema()
            .metadata()
            .get(VEP_CACHE_VERSION_METADATA_KEY)
            .map(String::as_str),
        Some("115")
    );
    assert_eq!(dist_builder.schema(), single_builder.schema());

    let dist_batch = concat_batches(&read_all_batches(&dist_path));
    let single_batch = concat_batches(&read_all_batches(&single_path));
    assert_eq!(dist_batch.schema(), single_batch.schema());
    assert_eq!(dist_batch.num_rows(), single_batch.num_rows());
    assert_eq!(dist_batch, single_batch);

    // 6. Verify distributed SQL pushdown does NOT return chr22 rows for WHERE chrom = '2'
    let scan_cfg = EnsemblScanConfig {
        raw_cache_root: raw_root.to_str().unwrap().to_string(),
        entity_kind: "variation".to_string(),
        cache_source_type: "merged".to_string(),
        expected_cache_version: Some("115".to_string()),
        chrom_filter: Some("22".to_string()),
        desired_tasks: 2,
        partitions_per_task: 2,
        total_partitions: 4,
        projection: None,
        preserve_sort_order: false,
    };
    let ctx = build_coordinator_context(&workers, 2).unwrap();
    ctx.register_table(
        "vars",
        Arc::new(DistributedEnsemblTableProvider::try_new(scan_cfg).unwrap()),
    )
    .unwrap();
    let wrong_chrom = ctx
        .sql("SELECT COUNT(*) FROM vars WHERE chrom = '2'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let cnt = wrong_chrom[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(
        cnt, 0,
        "WHERE chrom = '2' on chr22 provider must yield 0 rows"
    );

    let right_chrom = ctx
        .sql("SELECT COUNT(*) FROM vars WHERE chrom = '22'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let cnt22 = right_chrom[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(cnt22, 2_500);

    h1.abort();
    h2.abort();
}

/// The `#CHROM` line `vepyr_coord` writes, built from the input VCF the way
/// the coordinator opens it (no INFO or FORMAT fields projected).
/// With one partition per task, the leaf of the plan has a single output
/// partition, so DataFusion needs no `CoalescePartitionsExec` above it and
/// the distributed planner inserts no network boundary: the plan runs on
/// the coordinator as task 0 of 1. The build must still cover every source
/// partition instead of silently writing only task 0's share.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_build_with_one_partition_per_task_keeps_every_row() {
    let tmp = tempfile::tempdir().unwrap();
    let raw_root = tmp.path().join("raw_115_GRCh38");
    write_synthetic_variation_raw_cache(&raw_root, 2_500);
    let fixture = fixture_vep115_dir();

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    let one_per_task = build_distributed_cache_chrom(
        &workers,
        raw_root.to_str().unwrap(),
        tmp.path().join("ppt1").to_str().unwrap(),
        "variation",
        "merged",
        "22",
        1,
        None,
        false,
        false,
    )
    .await
    .unwrap();
    assert_eq!(one_per_task.rows, 2_500);

    for entity in ["transcript", "exon", "regulatory"] {
        let build = |ppt: usize, out: &str| {
            let out = tmp.path().join(out);
            let workers = workers.clone();
            let raw = fixture.to_str().unwrap().to_string();
            async move {
                build_distributed_cache_chrom(
                    &workers,
                    &raw,
                    out.to_str().unwrap(),
                    entity,
                    "ensembl",
                    "22",
                    ppt,
                    None,
                    true,
                    false,
                )
                .await
                .unwrap()
                .rows
            }
        };
        let two = build(2, "ctx_ppt2").await;
        let one = build(1, "ctx_ppt1").await;
        assert!(two > 0, "{entity}: the fixture has rows");
        assert_eq!(one, two, "{entity}: one partition per task lost rows");
    }

    h1.abort();
    h2.abort();
}

fn coordinator_column_line(vcf: &Path) -> String {
    use datafusion::datasource::TableProvider;
    let provider = VcfTableProvider::new(
        vcf.to_str().unwrap().to_string(),
        Some(vec![]),
        Some(vec![]),
        None,
        false,
    )
    .unwrap();
    let sample_names = input_sample_names(&provider.schema()).unwrap();
    let header = String::from_utf8(build_output_header(&[], "d", &sample_names)).unwrap();
    header.lines().last().unwrap().to_string()
}

#[tokio::test]
async fn output_column_line_matches_input_vcf_with_and_without_samples() {
    let no_samples = fixture_vep115_dir().join("test_chr22.vcf.gz");
    assert_eq!(
        coordinator_column_line(&no_samples),
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO"
    );

    let tmp = tempfile::tempdir().unwrap();
    let with_samples = tmp.path().join("samples.vcf");
    fs::write(
        &with_samples,
        "##fileformat=VCFv4.2\n\
         ##contig=<ID=chr22>\n\
         ##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
         #CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tHG002\tHG003\n\
         chr22\t16050075\t.\tA\tG\t50\tPASS\t.\tGT\t0/1\t1/1\n",
    )
    .unwrap();
    assert_eq!(
        coordinator_column_line(&with_samples),
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tHG002\tHG003"
    );
}

fn fixture_vep115_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/vep_115_chr22")
}

fn extract_str(batch: &RecordBatch, col_name: &str, row: usize) -> String {
    let idx = batch.schema().index_of(col_name).unwrap();
    let col = batch.column(idx);
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        a.value(row).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::StringViewArray>() {
        a.value(row).to_string()
    } else {
        panic!(
            "unexpected string type for {col_name}: {:?}",
            col.data_type()
        );
    }
}

fn extract_i64(batch: &RecordBatch, col_name: &str, row: usize) -> i64 {
    let idx = batch.schema().index_of(col_name).unwrap();
    let casted = arrow::compute::cast(
        batch.column(idx).as_ref(),
        &arrow::datatypes::DataType::Int64,
    )
    .unwrap();
    casted
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(row)
}

fn sort_batch_by_keys(batch: &RecordBatch, keys: &[String]) -> RecordBatch {
    let mut order: Vec<usize> = (0..batch.num_rows()).collect();
    order.sort_by(|&a, &b| keys[a].cmp(&keys[b]));
    let indices =
        arrow::array::UInt32Array::from(order.into_iter().map(|i| i as u32).collect::<Vec<u32>>());
    let cols: Vec<Arc<dyn Array>> = batch
        .columns()
        .iter()
        .map(|c| arrow::compute::take(c.as_ref(), &indices, None).unwrap())
        .collect();
    RecordBatch::try_new(batch.schema(), cols).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_context_entities_match_single_node_order_and_writer_properties() {
    let fixture = fixture_vep115_dir();
    let tmp = tempfile::tempdir().unwrap();
    // Stage a 2-region raw cache containing BOTH `15000001-16000000.gz` and a
    // duplicate `16000001-17000000.gz` so every transcript/exon spans two
    // 1 Mb region files, exercising full cross-file `NetworkShuffleExec`
    // hash deduplication and upstream tie-breaker selection.
    let multi_raw = tmp.path().join("raw_multi_region");
    fs::create_dir_all(multi_raw.join("22")).unwrap();
    fs::copy(fixture.join("info.txt"), multi_raw.join("info.txt")).unwrap();
    fs::copy(
        fixture.join("22/15000001-16000000.gz"),
        multi_raw.join("22/15000001-16000000.gz"),
    )
    .unwrap();
    fs::copy(
        fixture.join("22/15000001-16000000.gz"),
        multi_raw.join("22/16000001-17000000.gz"),
    )
    .unwrap();
    fs::copy(
        fixture.join("22/15000001-16000000_reg.gz"),
        multi_raw.join("22/15000001-16000000_reg.gz"),
    )
    .unwrap();

    let dist_out = tmp.path().join("dist_out");
    let single_out = tmp.path().join("single_out");

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    let single_opts = CacheBuildOptions {
        cache_root: multi_raw.to_str().unwrap().to_string(),
        output_dir: single_out.to_str().unwrap().to_string(),
        partitions: 2,
        cache_source_type: CacheSourceType::Ensembl,
        cache_version: "115".to_string(),
        overwrite: true,
        chrom_filter: Some(vec!["22".to_string()]),
    };

    for (entity, kind, sort_first) in [
        ("regulatory", EnsemblEntityKind::RegulatoryFeature, "chrom"),
        ("exon", EnsemblEntityKind::Exon, "transcript_id"),
        ("transcript", EnsemblEntityKind::Transcript, "chrom"),
    ] {
        let dist_res = build_distributed_cache_chrom(
            &workers,
            multi_raw.to_str().unwrap(),
            dist_out.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
        assert!(dist_res.rows > 0, "{entity} should produce > 0 rows");
        assert_eq!(dist_res.cache_version, "115");

        let single_entry = build_parquet_context_entity_chrom(&single_opts, kind, "22")
            .await
            .unwrap();
        assert_eq!(dist_res.rows, single_entry.rows);

        let dist_path = dist_out.join(entity).join("chr22.parquet");
        let single_path = single_out.join(entity).join("chr22.parquet");

        // Verify ContextParquetShardWriter properties: NO false sorting_columns metadata
        let dist_meta = ParquetMetaDataReader::new()
            .parse_and_finish(&File::open(&dist_path).unwrap())
            .unwrap();
        for rg in dist_meta.row_groups() {
            assert!(
                rg.sorting_columns().is_none(),
                "{entity} must use ContextParquetShardWriter without declared sorting_columns"
            );
        }

        let dist_builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&dist_path).unwrap()).unwrap();
        let single_builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&single_path).unwrap()).unwrap();
        assert_eq!(
            dist_builder
                .schema()
                .metadata()
                .get(VEP_CACHE_VERSION_METADATA_KEY)
                .map(String::as_str),
            Some("115")
        );
        assert_eq!(dist_builder.schema(), single_builder.schema());

        let dist_batch = concat_batches(&read_all_batches(&dist_path));
        let single_batch = concat_batches(&read_all_batches(&single_path));
        assert_eq!(dist_batch.num_rows(), single_batch.num_rows());

        // Verify physical monotonic sort order matching upstream `build_export_query`
        let mut prev: Option<(String, i64)> = None;
        for r in 0..dist_batch.num_rows() {
            let key = (
                extract_str(&dist_batch, sort_first, r),
                extract_i64(&dist_batch, "start", r),
            );
            if let Some(ref p) = prev {
                assert!(
                    &key >= p,
                    "{entity} row {r} out of order: {:?} < {:?}",
                    key,
                    p
                );
            }
            prev = Some(key);
        }

        // Compare full table content sorted by unique key (independent of equal-start tie-break)
        let row_key = |b: &RecordBatch, r: usize| -> String {
            match entity {
                "transcript" => extract_str(b, "stable_id", r),
                "exon" => format!(
                    "{}:{}",
                    extract_str(b, "transcript_id", r),
                    extract_i64(b, "exon_number", r)
                ),
                _ => format!(
                    "{}:{}:{}",
                    extract_i64(b, "start", r),
                    extract_i64(b, "end", r),
                    extract_str(b, "stable_id", r)
                ),
            }
        };
        let dist_keys: Vec<String> = (0..dist_batch.num_rows())
            .map(|r| row_key(&dist_batch, r))
            .collect();
        let single_keys: Vec<String> = (0..single_batch.num_rows())
            .map(|r| row_key(&single_batch, r))
            .collect();
        let dist_sorted = sort_batch_by_keys(&dist_batch, &dist_keys);
        let single_sorted = sort_batch_by_keys(&single_batch, &single_keys);
        assert_eq!(
            dist_sorted, single_sorted,
            "{entity} full-row content (all columns) must match single-node after cross-file deduplication"
        );
    }

    // Verify 0-row context rebuild with --overwrite removes any pre-existing stale shard
    let empty_raw = tmp.path().join("empty_raw");
    fs::create_dir_all(empty_raw.join("22")).unwrap();
    fs::write(
        empty_raw.join("info.txt"),
        "species\thomo_sapiens\nassembly\tGRCh38\ncache_version\t115\nserialiser_type\tstorable\n",
    )
    .unwrap();
    {
        // Network-order empty Perl Storable hash (0 features)
        let f = File::create(empty_raw.join("22/1-1000000_reg.gz")).unwrap();
        let mut enc = noodles_bgzf::Writer::new(f);
        enc.write_all(b"pst0\x05\x0b\x03\x00\x00\x00\x00").unwrap();
        enc.finish().unwrap();
    }
    let stale_shard = dist_out.join("regulatory/chr22.parquet");
    assert!(stale_shard.exists());
    let empty_res = build_distributed_cache_chrom(
        &workers,
        empty_raw.to_str().unwrap(),
        dist_out.to_str().unwrap(),
        "regulatory",
        "ensembl",
        "22",
        2,
        None,
        true,
        false,
    )
    .await
    .unwrap();
    assert_eq!(empty_res.rows, 0);
    assert!(
        !stale_shard.exists(),
        "0-row rebuild with overwrite=true must remove stale shard"
    );
    // Manifest must also omit chr22 (no dangling pointer to a removed file)
    let reg_manifest =
        datafusion_bio_function_vep::cache::manifest::ChromManifest::read_from_entity_dir(
            &dist_out.join("regulatory"),
        )
        .unwrap();
    assert!(
        reg_manifest.path_for_chrom("chr22").is_none(),
        "0-row rebuild must remove stale chrom entry from chrom_manifest.json"
    );

    h1.abort();
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_e2e_annotation_matches_single_node_for_local_workers_1_and_2() {
    let fixture = fixture_vep115_dir();
    let vcf_path = fixture.join("test_chr22.vcf.gz");
    let tmp = tempfile::tempdir().unwrap();
    let cache_dir = tmp.path().join("parquet_cache");

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    // Build all 4 entities for chr22 using the distributed builder itself
    for entity in ["transcript", "exon", "regulatory", "variation"] {
        build_distributed_cache_chrom(
            &workers,
            fixture.to_str().unwrap(),
            cache_dir.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
    }

    let options_json = serde_json::to_string(&json!({
        "cache_format": "parquet",
        "check_existing": true,
        "preserve_record_layout": true,
        "hgvs": false,
        "everything": false
    }))
    .unwrap();

    // 1. Single-node upstream `annotate_vep()` reference output
    let single_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    register_vep_functions(&single_ctx);
    let provider = VcfTableProvider::new(
        vcf_path.to_str().unwrap().to_string(),
        None,
        None,
        None,
        false,
    )
    .unwrap()
    .with_record_layout()
    .unwrap();
    single_ctx
        .register_table("vcf", Arc::new(provider))
        .unwrap();
    let escaped_cache = cache_dir.to_str().unwrap().replace('\'', "''");
    let escaped_opts = options_json.replace('\'', "''");
    let single_df = single_ctx
        .sql(&format!(
            "SELECT chrom, start, \"end\", id, ref, alt, qual, filter, \
             \"_vcf_raw_info\", \"_vcf_info_keys\", \"_vcf_format_keys\", \"CSQ\" \
             FROM annotate_vep('vcf', '{escaped_cache}', 'parquet', '{escaped_opts}')"
        ))
        .await
        .unwrap();
    let single_batches = single_df.collect().await.unwrap();
    let mut ref_bytes = Vec::new();
    let mut ref_rows = 0u64;
    for b in &single_batches {
        if b.num_rows() == 0 {
            continue;
        }
        ref_rows += b.num_rows() as u64;
        let lines =
            batch_to_vcf_lines_for_file_format(b, &["CSQ".to_string()], &[], &[], false, "VCFv4.2")
                .unwrap();
        for l in lines {
            ref_bytes.extend_from_slice(l.line.as_bytes());
            ref_bytes.push(b'\n');
        }
    }
    let ref_sha = hex::encode(Sha256::digest(&ref_bytes));
    assert_eq!(ref_rows, 26);

    // Exercise `plan_balanced_vcf_partitions` directly on the real indexed `.vcf.gz` + `.tbi`
    let planned_specs =
        plan_balanced_vcf_partitions(vcf_path.to_str().unwrap(), 4, Some(&["chr22".to_string()]))
            .unwrap();
    assert!(!planned_specs.is_empty());

    // Also verify true multi-partition intra-chromosome splitting on a multi-block BGZF VCF
    let multi_vcf = fixture.join("multi_block_chr22.vcf.gz");
    let multi_specs =
        plan_balanced_vcf_partitions(multi_vcf.to_str().unwrap(), 4, Some(&["chr22".to_string()]))
            .unwrap();
    assert!(
        multi_specs.len() > 1,
        "multi-block BGZF chr22 VCF must split into >1 intra-chromosome partitions (got {})",
        multi_specs.len()
    );
    for (i, s) in multi_specs.iter().enumerate() {
        assert_eq!(s.partition_idx, i as u32);
        assert!(!s.regions.is_empty());
        assert!(s.regions.iter().all(|r| r.chrom == "chr22"));
    }

    // 2. Distributed 2-worker annotation tested with BOTH:
    //    - `plan_balanced_vcf_partitions` output from `.tbi`, and
    //    - 4 explicit intra-chromosome boundary-splitting intervals,
    //    under BOTH `local_workers = 1` AND `local_workers = 2`!
    let boundary_specs = vec![
        BalancedPartitionSpec {
            partition_idx: 0,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: Some(15_000_000),
                end: Some(15_000_899),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 1,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: Some(15_000_900),
                end: Some(15_003_999),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 2,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: Some(15_004_000),
                end: Some(15_550_000),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 3,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: Some(15_550_001),
                end: Some(16_000_000),
            }],
            estimated_bytes: 100,
        },
    ];

    for (label, specs) in [
        ("tbi_planned", planned_specs),
        ("explicit_4_part", boundary_specs),
    ] {
        for local_workers in [1usize, 2usize] {
            let ann_cfg = VepAnnotateConfig {
                vcf_path: vcf_path.to_str().unwrap().to_string(),
                cache_dir: cache_dir.to_str().unwrap().to_string(),
                fasta_path: None,
                options_json: options_json.clone(),
                local_workers,
                desired_tasks: 2,
                partitions_per_task: 2,
                body_codec: BodyCodec::Zstd,
            };
            let ctx = build_coordinator_context(&workers, 2).unwrap();
            ctx.register_table(
                "vep_dist",
                Arc::new(VepAnnotateTableProvider::new(ann_cfg, specs.clone())),
            )
            .unwrap();
            let plan = ctx
                .sql("SELECT * FROM vep_dist")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx()).unwrap();
            let mut dist_bytes = Vec::new();
            let stats = stream_vcf_chunks_to_writer(stream, &mut dist_bytes, false)
                .await
                .unwrap();
            assert_eq!(stats.total_rows, ref_rows);
            assert_eq!(
                stats.body_sha256.as_deref(),
                Some(ref_sha.as_str()),
                "distributed annotation ({label}, local_workers={local_workers}) must match single-node SHA-256 bit-for-bit"
            );
            assert_eq!(dist_bytes, ref_bytes);
        }
    }

    // 2b. Multisample input: FORMAT data sits in the nested `genotypes`
    //     struct. Every record must keep its FORMAT and per-sample columns,
    //     unchanged and in input order.
    let mut fixture_text = String::new();
    std::io::Read::read_to_string(
        &mut noodles_bgzf::Reader::new(File::open(&vcf_path).unwrap()),
        &mut fixture_text,
    )
    .unwrap();
    let mut multisample_vcf = String::new();
    let mut expected_samples: Vec<String> = Vec::new();
    for (i, line) in fixture_text.lines().enumerate() {
        if line.starts_with("##") {
            multisample_vcf.push_str(line);
            multisample_vcf.push('\n');
        } else if line.starts_with("#CHROM") {
            multisample_vcf.push_str(
                "##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
                 ##FORMAT=<ID=DP,Number=1,Type=Integer,Description=\"Read depth\">\n",
            );
            multisample_vcf.push_str(line);
            multisample_vcf.push_str("\tFORMAT\tS1\tS2\n");
        } else {
            let samples = format!("GT:DP\t0/1:{}\t1/1:{}", 10 + i, 100 + i);
            multisample_vcf.push_str(&format!("{line}\t{samples}\n"));
            expected_samples.push(samples);
        }
    }
    let multisample_path = tmp.path().join("multisample_chr22.vcf");
    fs::write(&multisample_path, multisample_vcf).unwrap();
    let ms_specs = vec![
        BalancedPartitionSpec {
            partition_idx: 0,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: None,
                end: Some(15_003_999),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 1,
            regions: vec![RegionRange {
                chrom: "chr22".to_string(),
                start: Some(15_004_000),
                end: None,
            }],
            estimated_bytes: 100,
        },
    ];
    let ms_cfg = VepAnnotateConfig {
        vcf_path: multisample_path.to_str().unwrap().to_string(),
        cache_dir: cache_dir.to_str().unwrap().to_string(),
        fasta_path: None,
        options_json: options_json.clone(),
        local_workers: 1,
        desired_tasks: 2,
        partitions_per_task: 2,
        body_codec: BodyCodec::Zstd,
    };
    let ms_ctx = build_coordinator_context(&workers, 2).unwrap();
    ms_ctx
        .register_table(
            "vep_ms_dist",
            Arc::new(VepAnnotateTableProvider::new(ms_cfg, ms_specs)),
        )
        .unwrap();
    let ms_plan = ms_ctx
        .sql("SELECT * FROM vep_ms_dist")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let ms_stream = datafusion::physical_plan::execute_stream(ms_plan, ms_ctx.task_ctx()).unwrap();
    let mut ms_bytes = Vec::new();
    let ms_stats = stream_vcf_chunks_to_writer(ms_stream, &mut ms_bytes, false)
        .await
        .unwrap();
    assert_eq!(ms_stats.total_rows, ref_rows);
    let ms_out = String::from_utf8(ms_bytes).unwrap();
    let ms_lines: Vec<&str> = ms_out.lines().collect();
    assert_eq!(ms_lines.len(), expected_samples.len());
    for (line, samples) in ms_lines.iter().zip(&expected_samples) {
        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields.len(), 11, "multisample record lost columns: {line}");
        assert_eq!(fields[8..].join("\t"), *samples);
        assert!(fields[7].contains("CSQ="), "record not annotated: {line}");
    }

    // 2c. Samples without `##FORMAT` declarations cannot be written: the run
    //     must fail instead of emitting records shorter than the header.
    let undeclared: String = fs::read_to_string(&multisample_path)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with("##FORMAT"))
        .map(|l| format!("{l}\n"))
        .collect();
    let undeclared_path = tmp.path().join("undeclared_format_chr22.vcf");
    fs::write(&undeclared_path, undeclared).unwrap();
    let ud_cfg = VepAnnotateConfig {
        vcf_path: undeclared_path.to_str().unwrap().to_string(),
        cache_dir: cache_dir.to_str().unwrap().to_string(),
        fasta_path: None,
        options_json: options_json.clone(),
        local_workers: 1,
        desired_tasks: 2,
        partitions_per_task: 2,
        body_codec: BodyCodec::Zstd,
    };
    let ud_ctx = build_coordinator_context(&workers, 2).unwrap();
    ud_ctx
        .register_table(
            "vep_ud_dist",
            Arc::new(VepAnnotateTableProvider::new(
                ud_cfg,
                vec![BalancedPartitionSpec {
                    partition_idx: 0,
                    regions: vec![RegionRange {
                        chrom: "chr22".to_string(),
                        start: None,
                        end: None,
                    }],
                    estimated_bytes: 100,
                }],
            )),
        )
        .unwrap();
    let ud_plan = ud_ctx
        .sql("SELECT * FROM vep_ud_dist")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let ud_stream = datafusion::physical_plan::execute_stream(ud_plan, ud_ctx.task_ctx()).unwrap();
    let ud_err = stream_vcf_chunks_to_writer(ud_stream, &mut Vec::new(), false)
        .await
        .expect_err("samples without FORMAT declarations must fail");
    assert!(
        ud_err.to_string().contains("declares no FORMAT fields"),
        "unexpected error: {ud_err}"
    );

    // 3. Also run full 2-worker E2E annotation on the multi-block BGZF VCF
    //    (4,000 variants split into >1 balanced intra-chromosome partitions,
    //    local_workers = 2) and verify bit-exact SHA-256 match against single-node.
    let single_multi_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    register_vep_functions(&single_multi_ctx);
    let multi_provider = VcfTableProvider::new(
        multi_vcf.to_str().unwrap().to_string(),
        None,
        None,
        None,
        false,
    )
    .unwrap()
    .with_record_layout()
    .unwrap();
    single_multi_ctx
        .register_table("vcf_multi", Arc::new(multi_provider))
        .unwrap();
    let single_multi_batches = single_multi_ctx
        .sql(&format!(
            "SELECT chrom, start, \"end\", id, ref, alt, qual, filter, \
             \"_vcf_raw_info\", \"_vcf_info_keys\", \"_vcf_format_keys\", \"CSQ\" \
             FROM annotate_vep('vcf_multi', '{escaped_cache}', 'parquet', '{escaped_opts}')"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut multi_ref_bytes = Vec::new();
    let mut multi_ref_rows = 0u64;
    for b in &single_multi_batches {
        if b.num_rows() == 0 {
            continue;
        }
        multi_ref_rows += b.num_rows() as u64;
        let lines =
            batch_to_vcf_lines_for_file_format(b, &["CSQ".to_string()], &[], &[], false, "VCFv4.2")
                .unwrap();
        for l in lines {
            multi_ref_bytes.extend_from_slice(l.line.as_bytes());
            multi_ref_bytes.push(b'\n');
        }
    }
    assert_eq!(multi_ref_rows, 4000);
    let multi_ref_sha = hex::encode(Sha256::digest(&multi_ref_bytes));

    let multi_ann_cfg = VepAnnotateConfig {
        vcf_path: multi_vcf.to_str().unwrap().to_string(),
        cache_dir: cache_dir.to_str().unwrap().to_string(),
        fasta_path: None,
        options_json: options_json.clone(),
        local_workers: 2,
        desired_tasks: 2,
        partitions_per_task: 2,
        body_codec: BodyCodec::Zstd,
    };
    let multi_ctx = build_coordinator_context(&workers, 2).unwrap();
    multi_ctx
        .register_table(
            "vep_multi_dist",
            Arc::new(VepAnnotateTableProvider::new(
                multi_ann_cfg.clone(),
                multi_specs.clone(),
            )),
        )
        .unwrap();
    let multi_plan = multi_ctx
        .sql("SELECT * FROM vep_multi_dist")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let multi_stream =
        datafusion::physical_plan::execute_stream(multi_plan, multi_ctx.task_ctx()).unwrap();
    let mut multi_dist_bytes = Vec::new();
    let multi_stats = stream_vcf_chunks_to_writer(multi_stream, &mut multi_dist_bytes, false)
        .await
        .unwrap();
    assert_eq!(multi_stats.total_rows, multi_ref_rows);
    assert_eq!(
        multi_stats.body_sha256.as_deref(),
        Some(multi_ref_sha.as_str()),
        "multi-block BGZF 2-worker annotation (4,000 variants, local_workers=2) must match single-node SHA-256 bit-for-bit"
    );
    assert_eq!(multi_dist_bytes, multi_ref_bytes);

    // 4. BGZF output: workers send BGZF blocks, the coordinator concatenates
    //    them unchanged and ends the file with the EOF block. The result must
    //    be one valid BGZF stream that decompresses to the same bytes.
    let bgzf_cfg = VepAnnotateConfig {
        body_codec: BodyCodec::Bgzf,
        ..multi_ann_cfg
    };
    let bgzf_ctx = build_coordinator_context(&workers, 2).unwrap();
    bgzf_ctx
        .register_table(
            "vep_bgzf_dist",
            Arc::new(VepAnnotateTableProvider::new(bgzf_cfg, multi_specs.clone())),
        )
        .unwrap();
    let bgzf_plan = bgzf_ctx
        .sql("SELECT * FROM vep_bgzf_dist")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let bgzf_stream =
        datafusion::physical_plan::execute_stream(bgzf_plan, bgzf_ctx.task_ctx()).unwrap();
    let mut bgzf_bytes = Vec::new();
    let bgzf_stats = stream_vcf_chunks_to_writer(bgzf_stream, &mut bgzf_bytes, true)
        .await
        .unwrap();
    bgzf_bytes.extend_from_slice(&BGZF_EOF);
    assert_eq!(bgzf_stats.total_rows, multi_ref_rows);
    assert!(bgzf_stats.body_sha256.is_none());
    let mut bgzf_plain = Vec::new();
    std::io::Read::read_to_end(
        &mut noodles_bgzf::Reader::new(bgzf_bytes.as_slice()),
        &mut bgzf_plain,
    )
    .unwrap();
    assert_eq!(
        bgzf_plain, multi_ref_bytes,
        "BGZF 2-worker annotation must decompress to the single-node bytes"
    );

    h1.abort();
    h2.abort();
}

/// Localhost worker that counts how many plan fragments it is asked to execute,
/// so a test can tell remote execution from a silent in-coordinator run.
async fn spawn_counting_worker() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let worker = Worker::from_session_builder(move |ctx: WorkerQueryContext| {
        counter.fetch_add(1, Ordering::SeqCst);
        async move {
            Ok(ctx
                .builder
                .with_distributed_user_codec(VepDistributedCodec)
                .build())
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let _ = Server::builder()
            .add_service(worker.into_worker_server())
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (format!("http://{addr}"), received, handle)
}

/// Build the chr22 fixture cache plus a placeholder FASTA long enough for the
/// fixture coordinates (the CLI always annotates with a reference).
async fn write_cli_inputs(root: &Path) -> (PathBuf, PathBuf) {
    let fixture = fixture_vep115_dir();
    let cache_dir = root.join("parquet_cache");
    let (url, handle) = spawn_localhost_worker().await;
    for entity in ["transcript", "exon", "regulatory", "variation"] {
        build_distributed_cache_chrom(
            std::slice::from_ref(&url),
            fixture.to_str().unwrap(),
            cache_dir.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
    }
    handle.abort();

    let fasta = root.join("ref.fa");
    let len = 16_100_000usize;
    let mut body = b">22\n".to_vec();
    body.resize(body.len() + len, b'A');
    body.push(b'\n');
    fs::write(&fasta, body).unwrap();
    fs::write(
        root.join("ref.fa.fai"),
        format!("22\t{len}\t4\t{len}\t{}\n", len + 1),
    )
    .unwrap();
    (cache_dir, fasta)
}

async fn run_coord_annotate(
    workers: &[String],
    cache: &Path,
    fasta: &Path,
    out: &Path,
    extra: &[&str],
) -> std::process::Output {
    tokio::process::Command::new(env!("CARGO_BIN_EXE_vepyr_coord"))
        .arg("annotate")
        .args(["--workers", &workers.join(",")])
        .arg("--vcf")
        .arg(fixture_vep115_dir().join("multi_block_chr22.vcf.gz"))
        .arg("--cache")
        .arg(cache)
        .arg("--fasta")
        .arg(fasta)
        .arg("--out")
        .arg(out)
        .args(extra)
        .output()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_annotate_defaults_send_work_to_every_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let (cache, fasta) = write_cli_inputs(tmp.path()).await;
    let (w1, n1, h1) = spawn_counting_worker().await;
    let (w2, n2, h2) = spawn_counting_worker().await;
    let out = tmp.path().join("out.vcf");

    let res = run_coord_annotate(&[w1, w2], &cache, &fasta, &out, &[]).await;

    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(res.status.success(), "coordinator failed: {stderr}");
    let (n1, n2) = (n1.load(Ordering::SeqCst), n2.load(Ordering::SeqCst));
    assert!(
        n1 > 0 && n2 > 0,
        "both workers must receive work on default settings (got {n1} and {n2})"
    );
    let rows = fs::read_to_string(&out)
        .unwrap()
        .lines()
        .filter(|l| !l.starts_with('#'))
        .count();
    assert_eq!(rows, 4000);
    h1.abort();
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_annotate_rejects_a_plan_that_would_bypass_the_workers() {
    let tmp = tempfile::tempdir().unwrap();
    let (cache, fasta) = write_cli_inputs(tmp.path()).await;
    let (w1, n1, h1) = spawn_counting_worker().await;
    let (w2, n2, h2) = spawn_counting_worker().await;
    let out = tmp.path().join("out.vcf");

    let res = run_coord_annotate(
        &[w1, w2],
        &cache,
        &fasta,
        &out,
        &["--partitions-per-task", "1"],
    )
    .await;

    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(
        !res.status.success(),
        "two workers were ignored silently (they received {} and {} fragments)",
        n1.load(Ordering::SeqCst),
        n2.load(Ordering::SeqCst)
    );
    assert!(
        stderr.contains("--partitions-per-task"),
        "the error must name the setting to change: {stderr}"
    );
    assert!(!out.exists());
    h1.abort();
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_bgzf_overwrite_drops_the_old_index_only_when_replacing_the_file() {
    let tmp = tempfile::tempdir().unwrap();
    let (cache, fasta) = write_cli_inputs(tmp.path()).await;
    let out = tmp.path().join("out.vcf.gz");
    let index_paths: Vec<PathBuf> = ["tbi", "csi", "gzi"]
        .iter()
        .map(|ext| tmp.path().join(format!("out.vcf.gz.{ext}")))
        .collect();
    fs::write(&out, b"old output").unwrap();
    for index in &index_paths {
        fs::write(index, b"old index").unwrap();
    }

    // A run that fails before writing the new file keeps the old file and its indexes.
    // Two workers, so the plan is distributed (one runs in the coordinator).
    let unreachable = [
        "http://127.0.0.1:1".to_string(),
        "http://127.0.0.1:2".to_string(),
    ];
    let failed = run_coord_annotate(&unreachable, &cache, &fasta, &out, &["--overwrite"]).await;
    assert!(
        !failed.status.success(),
        "a run without a reachable worker must fail: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert_eq!(fs::read(&out).unwrap(), b"old output");
    for index in &index_paths {
        assert!(
            index.exists(),
            "{} removed by a failed run",
            index.display()
        );
    }

    // A run that replaces the file removes every index of the old one.
    let (w1, _n1, h1) = spawn_counting_worker().await;
    let (w2, _n2, h2) = spawn_counting_worker().await;
    let res = run_coord_annotate(&[w1, w2], &cache, &fasta, &out, &["--overwrite"]).await;
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(res.status.success(), "coordinator failed: {stderr}");
    for index in &index_paths {
        assert!(!index.exists(), "stale {} kept", index.display());
    }
    let mut text = String::new();
    noodles_bgzf::Reader::new(File::open(&out).unwrap())
        .read_to_string(&mut text)
        .unwrap();
    assert_eq!(text.lines().filter(|l| !l.starts_with('#')).count(), 4000);
    h1.abort();
    h2.abort();
}

/// Replace every occurrence of `from` with the equally long `to`. Storable
/// strings are length-prefixed, so a same-length replacement keeps the file
/// readable.
fn replace_bytes(data: &mut [u8], from: &str, to: &str) {
    assert_eq!(from.len(), to.len());
    let hits: Vec<usize> = data
        .windows(from.len())
        .enumerate()
        .filter_map(|(i, w)| (w == from.as_bytes()).then_some(i))
        .collect();
    assert!(!hits.is_empty(), "'{from}' not found in the fixture");
    for i in hits {
        data[i..i + to.len()].copy_from_slice(to.as_bytes());
    }
}

/// Transcripts with a translation in [`stage_multi_region_raw`], with the
/// translation that must survive the dedup.
const MULTI_REGION_TRANSLATIONS: [(&str, &str); 5] = [
    // In both files; the copy from the lower region wins.
    ("ENST00000343518", "ENSP00000340510"),
    // Only in 14000001-15000000.gz.
    ("ENST00000452700", "ENSP00000442007"),
    // Only in 15000001-16000000.gz.
    ("ENST00000452800", "ENSP00000442107"),
    // Only in 14000001-15000000.gz.
    ("ENST00000643095", "ENSP00000495303"),
    // Only in 15000001-16000000.gz.
    ("ENST00000643195", "ENSP00000495403"),
];

/// Stage a raw cache with two different 1 Mb transcript files, so that a lost
/// source file and a wrong dedup choice both change the translation datasets.
///
/// `15000001-16000000.gz` is the chr22 fixture. `14000001-15000000.gz` is a
/// copy in which two of the three coding transcripts have other ids, and the
/// third, which is then in both files, has another translation id. Every
/// transcript in the copy has its PolyPhen humdiv and humvar matrices swapped.
/// The shared transcript starts in the higher region, so the lowest region
/// (which must win) is not the transcript's own region.
fn stage_multi_region_raw(root: &Path) -> PathBuf {
    let fixture = fixture_vep115_dir();
    let raw = root.join("raw_multi_region");
    fs::create_dir_all(raw.join("22")).unwrap();
    fs::copy(fixture.join("info.txt"), raw.join("info.txt")).unwrap();
    for file in ["15000001-16000000.gz", "15000001-16000000_reg.gz"] {
        fs::copy(fixture.join("22").join(file), raw.join("22").join(file)).unwrap();
    }

    let gz = fs::read(fixture.join("22/15000001-16000000.gz")).unwrap();
    // The last four bytes of a gzip file hold the uncompressed length.
    let len = u32::from_le_bytes(gz[gz.len() - 4..].try_into().unwrap()) as usize;
    let mut data = vec![0u8; len];
    libdeflater::Decompressor::new()
        .gzip_decompress(&gz, &mut data)
        .unwrap();
    for (from, to) in [
        ("ENST00000452800", "ENST00000452700"),
        ("ENSP00000442107", "ENSP00000442007"),
        ("ENST00000643195", "ENST00000643095"),
        ("ENSP00000495403", "ENSP00000495303"),
        ("ENSP00000340610", "ENSP00000340510"),
        ("polyphen_humdiv", "polyphen_hum###"),
        ("polyphen_humvar", "polyphen_humdiv"),
        ("polyphen_hum###", "polyphen_humvar"),
    ] {
        replace_bytes(&mut data, from, to);
    }
    let mut compressor = libdeflater::Compressor::new(libdeflater::CompressionLvl::default());
    let mut out = vec![0u8; compressor.gzip_compress_bound(data.len())];
    let n = compressor.gzip_compress(&data, &mut out).unwrap();
    fs::write(raw.join("22/14000001-15000000.gz"), &out[..n]).unwrap();
    raw
}

fn row_group_layout(
    path: &Path,
) -> Vec<(i64, Option<Vec<parquet::file::metadata::SortingColumn>>)> {
    ParquetMetaDataReader::new()
        .parse_and_finish(&File::open(path).unwrap())
        .unwrap()
        .row_groups()
        .iter()
        .map(|rg| (rg.num_rows(), rg.sorting_columns().cloned()))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_translation_entities_match_single_node_rows_order_and_layout() {
    let tmp = tempfile::tempdir().unwrap();
    let raw = stage_multi_region_raw(tmp.path());
    let dist_out = tmp.path().join("dist_out");
    let single_out = tmp.path().join("single_out");

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    let single_opts = CacheBuildOptions {
        cache_root: raw.to_str().unwrap().to_string(),
        output_dir: single_out.to_str().unwrap().to_string(),
        partitions: 2,
        cache_source_type: CacheSourceType::Ensembl,
        cache_version: "115".to_string(),
        overwrite: true,
        chrom_filter: Some(vec!["22".to_string()]),
    };

    for entity in ["translation_core", "translation_sift"] {
        let dist_res = build_distributed_cache_chrom(
            &workers,
            raw.to_str().unwrap(),
            dist_out.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
        let single_entry = if entity == "translation_core" {
            build_parquet_translation_core_chrom(&single_opts, "22").await
        } else {
            build_parquet_translation_sift_chrom(&single_opts, "22").await
        }
        .unwrap();
        assert_eq!(dist_res.entity, entity);
        assert_eq!(dist_res.cache_version, "115");
        assert!(dist_res.rows > 0, "{entity} should produce > 0 rows");
        assert_eq!(dist_res.rows, single_entry.rows, "{entity} row count");

        let dist_path = dist_out.join(entity).join("chr22.parquet");
        let single_path = single_out.join(entity).join("chr22.parquet");

        // Schema, including the kv metadata (cache identity, BAM policy, and the
        // SIFT blob version for translation_sift).
        let dist_builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&dist_path).unwrap()).unwrap();
        let single_builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&single_path).unwrap()).unwrap();
        assert_eq!(
            dist_builder.schema(),
            single_builder.schema(),
            "{entity} schema"
        );

        // Row groups and declared sort order: none for translation_core, `key`
        // for the point-lookup translation_sift shard.
        // Each worker writes its own key ranges of translation_sift, so that
        // shard has more row groups than the single-node one.
        let (dist_groups, single_groups) =
            (row_group_layout(&dist_path), row_group_layout(&single_path));
        if entity == "translation_core" {
            assert_eq!(dist_groups, single_groups, "{entity} row groups");
        } else {
            assert!(
                dist_groups.len() > 1,
                "the fixture must cover several parts"
            );
            let rows = |groups: &[(i64, _)]| groups.iter().map(|g| g.0).sum::<i64>();
            assert_eq!(rows(&dist_groups), rows(&single_groups));
            assert!(dist_groups.iter().all(|g| g.1 == single_groups[0].1));
        }

        // Both shards have a total order (one row per transcript_id, unique
        // u64 keys), so the rows must match in file order.
        let dist_batch = concat_batches(&read_all_batches(&dist_path));
        let single_batch = concat_batches(&read_all_batches(&single_path));
        assert_eq!(dist_batch, single_batch, "{entity} rows in file order");
        if entity == "translation_core" {
            let got: Vec<(String, String)> = (0..dist_batch.num_rows())
                .map(|row| {
                    (
                        extract_str(&dist_batch, "transcript_id", row),
                        extract_str(&dist_batch, "stable_id", row),
                    )
                })
                .collect();
            let expected = MULTI_REGION_TRANSLATIONS.map(|(t, p)| (t.to_string(), p.to_string()));
            assert_eq!(got, expected, "transcripts of both source regions");
        }

        let manifest =
            datafusion_bio_function_vep::cache::manifest::ChromManifest::read_from_entity_dir(
                &dist_out.join(entity),
            )
            .unwrap();
        assert!(manifest.path_for_chrom("chr22").is_some());
    }

    h1.abort();
    h2.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_build_cache_translation_builds_core_and_sift() {
    let tmp = tempfile::tempdir().unwrap();
    let raw = stage_multi_region_raw(tmp.path());
    let out = tmp.path().join("out");
    let (w1, h1) = spawn_localhost_worker().await;
    let (w2, h2) = spawn_localhost_worker().await;

    let res = tokio::process::Command::new(env!("CARGO_BIN_EXE_vepyr_coord"))
        .arg("build-cache")
        .args(["--workers", &format!("{w1},{w2}")])
        .arg("--raw-cache")
        .arg(&raw)
        .arg("--out")
        .arg(&out)
        .args(["--entity", "translation", "--source-type", "ensembl"])
        .args(["--chrom", "22", "--overwrite"])
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&res.stderr);
    assert!(res.status.success(), "coordinator failed: {stderr}");

    let report: serde_json::Value = serde_json::from_slice(&res.stdout).unwrap();
    let entities: Vec<&str> = report
        .as_array()
        .expect("`--entity translation` reports one object per output entity")
        .iter()
        .map(|r| r["entity"].as_str().unwrap())
        .collect();
    assert_eq!(entities, ["translation_core", "translation_sift"]);
    for entity in ["translation_core", "translation_sift"] {
        assert!(out.join(entity).join("chr22.parquet").exists(), "{entity}");
    }
    assert!(!out.join("translation").exists());

    h1.abort();
    h2.abort();
}

/// `--entity translation` without `--overwrite` finishes a build that stopped
/// after its first dataset: the existing shard is kept and reported as skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn translation_build_resumes_with_the_missing_dataset() {
    let tmp = tempfile::tempdir().unwrap();
    let raw = stage_multi_region_raw(tmp.path());
    let out = tmp.path().join("out");
    let (w1, h1) = spawn_localhost_worker().await;
    let (w2, h2) = spawn_localhost_worker().await;
    let workers = vec![w1, w2];
    let build = async |entity: &str, source_type: &str| {
        build_distributed_cache(
            &workers,
            raw.to_str().unwrap(),
            out.to_str().unwrap(),
            entity,
            source_type,
            "22",
            2,
            None,
            false,
            false,
        )
        .await
    };
    let core_path = out.join("translation_core/chr22.parquet");
    let core_manifest = out.join("translation_core/chrom_manifest.json");
    let sift_path = out.join("translation_sift/chr22.parquet");

    let core = build("translation_core", "ensembl").await.unwrap();
    assert!(!core[0].skipped);
    let core_bytes = fs::read(&core_path).unwrap();
    let core_mtime = fs::metadata(&core_path).unwrap().modified().unwrap();
    // The run stopped between renaming the shard and recording it.
    fs::remove_file(&core_manifest).unwrap();

    // A kept shard from another source is not combined with a new one.
    let err = build("translation", "merged").await.unwrap_err();
    assert!(err.to_string().contains("conflicts with"), "{err}");
    assert!(!sift_path.exists());

    let resumed = build("translation", "ensembl").await.unwrap();
    let summary: Vec<_> = resumed
        .iter()
        .map(|r| (r.entity.as_str(), r.skipped))
        .collect();
    assert_eq!(
        summary,
        [("translation_core", true), ("translation_sift", false)]
    );
    assert_eq!(resumed[0].rows, core[0].rows);
    assert_eq!(resumed[0].file_bytes, core_bytes.len() as u64);
    assert_eq!(resumed[0].cache_version, "115");
    assert!(sift_path.exists());
    assert_eq!(fs::read(&core_path).unwrap(), core_bytes);
    assert_eq!(
        fs::metadata(&core_path).unwrap().modified().unwrap(),
        core_mtime,
        "the finished shard must not be rewritten"
    );
    let manifest =
        datafusion_bio_function_vep::cache::manifest::ChromManifest::read_from_entity_dir(
            &out.join("translation_core"),
        )
        .unwrap();
    assert!(manifest.path_for_chrom("chr22").is_some());

    // With nothing left to build, the run is refused like any single dataset.
    let err = build("translation", "ensembl").await.unwrap_err();
    assert!(err.to_string().contains("already exists"), "{err}");

    h1.abort();
    h2.abort();
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_build_preserves_reference_policy_and_chrom_synonyms() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let raw = stage_multi_region_raw(tmp.path());
    // A merged cache with BAM-edited transcripts, as Ensembl ships it.
    let mut info = fs::read_to_string(raw.join("info.txt")).unwrap();
    info.push_str("bam\tGCF_000001405.40_GRCh38.p14_knownrefseq_alns.bam\n");
    fs::write(raw.join("info.txt"), info).unwrap();
    fs::set_permissions(raw.join("info.txt"), fs::Permissions::from_mode(0o644)).unwrap();
    let synonyms = raw.join("chr_synonyms.txt");
    fs::write(&synonyms, "22\tNC_000022.11\nchr22\t22\n").unwrap();
    fs::set_permissions(&synonyms, fs::Permissions::from_mode(0o644)).unwrap();

    let dist_out = tmp.path().join("dist_out");
    let single_out = tmp.path().join("single_out");
    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    let single_opts = CacheBuildOptions {
        cache_root: raw.to_str().unwrap().to_string(),
        output_dir: single_out.to_str().unwrap().to_string(),
        partitions: 2,
        cache_source_type: CacheSourceType::Merged,
        cache_version: "115".to_string(),
        overwrite: true,
        chrom_filter: Some(vec!["22".to_string()]),
    };
    build_parquet_context_entity_chrom(&single_opts, EnsemblEntityKind::RegulatoryFeature, "22")
        .await
        .unwrap();

    let build = |out: PathBuf| {
        let workers = workers.clone();
        let raw = raw.clone();
        async move {
            build_distributed_cache_chrom(
                &workers,
                raw.to_str().unwrap(),
                out.to_str().unwrap(),
                "regulatory",
                "merged",
                "22",
                2,
                None,
                true,
                false,
            )
            .await
        }
    };
    build(dist_out.clone()).await.unwrap();

    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    for file in ["reference_policy.json", "chr_synonyms.txt"] {
        let dist = dist_out.join(file);
        let single = single_out.join(file);
        assert!(dist.exists(), "distributed build must write {file}");
        assert_eq!(
            fs::read(&dist).unwrap(),
            fs::read(&single).unwrap(),
            "{file}"
        );
        assert_eq!(mode(&dist), mode(&single), "{file} permissions");
    }
    let policy: serde_json::Value =
        serde_json::from_slice(&fs::read(dist_out.join("reference_policy.json")).unwrap()).unwrap();
    assert_eq!(
        policy,
        json!({
            "schema_version": 1,
            "cache_source_type": "merged",
            "cache_version": "115",
            "bam_edited": true
        })
    );

    // A destination converted from a different native cache is not relabelled,
    // and no shard is written into it.
    let conflicting = tmp.path().join("conflicting_out");
    fs::create_dir_all(&conflicting).unwrap();
    let foreign_policy = b"{\n  \"schema_version\": 1,\n  \"cache_source_type\": \"merged\",\n  \"cache_version\": \"115\",\n  \"bam_edited\": false\n}\n";
    fs::write(conflicting.join("reference_policy.json"), foreign_policy).unwrap();
    let err = build(conflicting.clone()).await.unwrap_err().to_string();
    assert!(err.contains("reference policy"), "unexpected error: {err}");
    assert_eq!(
        fs::read(conflicting.join("reference_policy.json")).unwrap(),
        foreign_policy
    );
    assert!(!conflicting.join("regulatory/chr22.parquet").exists());

    // Absence of the native synonym map is authoritative: a rebuild drops the
    // copy taken from an earlier source.
    fs::remove_file(&synonyms).unwrap();
    build(dist_out.clone()).await.unwrap();
    assert!(!dist_out.join("chr_synonyms.txt").exists());
    assert!(dist_out.join("reference_policy.json").exists());

    h1.abort();
    h2.abort();
}

/// With one partition per task the distributed planner may keep the plan in the
/// coordinator, where only task 0's share of the Storable partitions would be
/// scanned. The translation builds must refuse that plan instead of writing a
/// partial shard, or write the full one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_translation_build_never_writes_a_partial_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let raw = stage_multi_region_raw(tmp.path());
    let out = tmp.path().join("out");
    let single_out = tmp.path().join("single_out");
    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];
    let single_opts = CacheBuildOptions {
        cache_root: raw.to_str().unwrap().to_string(),
        output_dir: single_out.to_str().unwrap().to_string(),
        partitions: 2,
        cache_source_type: CacheSourceType::Ensembl,
        cache_version: "115".to_string(),
        overwrite: true,
        chrom_filter: Some(vec!["22".to_string()]),
    };

    for entity in ["translation_core", "translation_sift"] {
        let expected = if entity == "translation_core" {
            build_parquet_translation_core_chrom(&single_opts, "22").await
        } else {
            build_parquet_translation_sift_chrom(&single_opts, "22").await
        }
        .unwrap()
        .rows;
        let res = build_distributed_cache_chrom(
            &workers,
            raw.to_str().unwrap(),
            out.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            1,
            None,
            true,
            false,
        )
        .await;
        match res {
            Ok(res) => assert_eq!(res.rows, expected, "{entity} lost rows"),
            Err(e) => {
                assert!(
                    e.to_string().contains("run entirely in the coordinator"),
                    "{entity}: {e}"
                );
                assert!(!out.join(entity).join("chr22.parquet").exists());
            }
        }
    }
    h1.abort();
    h2.abort();
}

/// F-01: A CSI-only index (.vcf.gz.csi without .tbi) must be rejected cleanly
/// at partition-planning time rather than falling back to est_bytes=1 and
/// crashing workers with `invalid tabix header`.
#[tokio::test]
async fn partitioner_rejects_csi_only_index() {
    let tmp = tempfile::tempdir().unwrap();
    let src_vcf = fixture_vep115_dir().join("multi_block_chr22.vcf.gz");
    let dst_vcf = tmp.path().join("csi_only.vcf.gz");
    fs::copy(&src_vcf, &dst_vcf).unwrap();
    // Place a .csi sibling file without any .tbi so `discover_vcf_index` finds CSI.
    fs::write(tmp.path().join("csi_only.vcf.gz.csi"), b"CSI\x01dummy").unwrap();

    let err = plan_balanced_vcf_partitions(dst_vcf.to_str().unwrap(), 4, None)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Unsupported VCF index") && err.contains("tabix -p vcf"),
        "unexpected error for CSI-only VCF: {err}"
    );
}

/// F-02 & F-07: Requesting a non-existent chromosome in `build-cache` must
/// fail before creating `reference_policy.json` or an empty entity dir, and
/// `partitions_per_task = 0` must be rejected explicitly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn build_cache_rejects_missing_chrom_and_zero_partitions_per_task() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_vep115_dir();
    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    // Missing contig "999"
    let out_missing = tmp.path().join("missing_chrom_out");
    let err = build_distributed_cache_chrom(
        &workers,
        fixture.to_str().unwrap(),
        out_missing.to_str().unwrap(),
        "regulatory",
        "ensembl",
        "999",
        2,
        None,
        true,
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("not present in raw cache"),
        "unexpected missing-chrom error: {err}"
    );
    assert!(
        !out_missing.join("regulatory").exists(),
        "empty entity dir must not be created for a missing contig"
    );

    // partitions_per_task == 0
    let out_zero = tmp.path().join("ppt0_out");
    let err_zero = build_distributed_cache_chrom(
        &workers,
        fixture.to_str().unwrap(),
        out_zero.to_str().unwrap(),
        "regulatory",
        "ensembl",
        "22",
        0,
        None,
        true,
        false,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err_zero.contains("--partitions-per-task must be at least 1"),
        "unexpected ppt=0 error: {err_zero}"
    );

    h1.abort();
    h2.abort();
}

/// F-05: A corrupt/truncated pre-existing Parquet shard blocks a non-overwrite
/// build, but `--overwrite` skips reconciling the target shard so it can be
/// rebuilt cleanly in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn build_cache_overwrite_recovers_corrupt_target_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_vep115_dir();
    let out = tmp.path().join("corrupt_recovery");
    let target = out.join("regulatory/chr22.parquet");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, b"CORRUPT_TRUNCATED_SHARD").unwrap();

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    // Without --overwrite, fails before replacing.
    assert!(
        build_distributed_cache_chrom(
            &workers,
            fixture.to_str().unwrap(),
            out.to_str().unwrap(),
            "regulatory",
            "ensembl",
            "22",
            2,
            None,
            false,
            false,
        )
        .await
        .is_err()
    );

    // With --overwrite, skips reconciling the corrupt target shard and rebuilds it cleanly.
    let res = build_distributed_cache_chrom(
        &workers,
        fixture.to_str().unwrap(),
        out.to_str().unwrap(),
        "regulatory",
        "ensembl",
        "22",
        2,
        None,
        true,
        false,
    )
    .await
    .unwrap();
    assert!(res.rows > 0, "rebuilt regulatory shard should have rows");
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&target).unwrap()).unwrap();
    assert_eq!(
        usize::try_from(reader.metadata().file_metadata().num_rows()).unwrap(),
        res.rows
    );

    h1.abort();
    h2.abort();
}

/// F-04, F-06, F-07: CLI validation for unrecognized `--out` extensions,
/// `--local-workers 0`, `--partitions-per-task 0`, and single non-loopback
/// worker URL without/with `--allow-local-exec`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_validation_for_extensions_zero_flags_and_single_remote_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_vep115_dir();
    let vcf = fixture.join("multi_block_chr22.vcf.gz");
    let dummy_cache = tmp.path().join("cache");
    let dummy_fasta = tmp.path().join("ref.fa");
    let coord = env!("CARGO_BIN_EXE_vepyr_coord");

    // F-06: unsupported output extension (.bcf) is rejected before execution
    let out_bcf = tmp.path().join("bad.bcf");
    let res_bcf = tokio::process::Command::new(coord)
        .args([
            "annotate",
            "--workers",
            "http://127.0.0.1:19991,http://127.0.0.1:19992",
            "--vcf",
            vcf.to_str().unwrap(),
            "--cache",
            dummy_cache.to_str().unwrap(),
            "--fasta",
            dummy_fasta.to_str().unwrap(),
            "--out",
            out_bcf.to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(!res_bcf.status.success());
    let stderr_bcf = String::from_utf8_lossy(&res_bcf.stderr);
    assert!(
        stderr_bcf.contains("Unsupported output extension"),
        "expected unsupported-extension error, got: {stderr_bcf}"
    );
    assert!(!out_bcf.exists());

    // F-07: --local-workers 0 and --partitions-per-task 0 rejected by clap
    for flag in ["--local-workers", "--partitions-per-task"] {
        let res = tokio::process::Command::new(coord)
            .args([
                "annotate",
                "--workers",
                "http://127.0.0.1:19991,http://127.0.0.1:19992",
                "--vcf",
                vcf.to_str().unwrap(),
                "--cache",
                dummy_cache.to_str().unwrap(),
                "--fasta",
                dummy_fasta.to_str().unwrap(),
                "--out",
                tmp.path().join("o.vcf.gz").to_str().unwrap(),
                flag,
                "0",
            ])
            .output()
            .await
            .unwrap();
        assert!(!res.status.success(), "{flag} 0 must fail");
        let stderr = String::from_utf8_lossy(&res.stderr);
        assert!(
            stderr.contains("at least 1"),
            "{flag} 0 error should mention >= 1: {stderr}"
        );
    }

    let res_bc_ppt0 = tokio::process::Command::new(coord)
        .args([
            "build-cache",
            "--workers",
            "http://127.0.0.1:19991,http://127.0.0.1:19992",
            "--raw-cache",
            fixture.to_str().unwrap(),
            "--out",
            tmp.path().join("bc_ppt0").to_str().unwrap(),
            "--entity",
            "regulatory",
            "--source-type",
            "ensembl",
            "--chrom",
            "22",
            "--partitions-per-task",
            "0",
        ])
        .output()
        .await
        .unwrap();
    assert!(!res_bc_ppt0.status.success());
    assert!(
        String::from_utf8_lossy(&res_bc_ppt0.stderr).contains("at least 1"),
        "build-cache --partitions-per-task 0 stderr: {}",
        String::from_utf8_lossy(&res_bc_ppt0.stderr)
    );

    // F-04: single non-loopback worker URL is rejected without --allow-local-exec
    let out_remote = tmp.path().join("remote_single");
    let res_remote_deny = tokio::process::Command::new(coord)
        .args([
            "build-cache",
            "--workers",
            "http://10.186.0.11:9001",
            "--raw-cache",
            fixture.to_str().unwrap(),
            "--out",
            out_remote.to_str().unwrap(),
            "--entity",
            "regulatory",
            "--source-type",
            "ensembl",
            "--chrom",
            "22",
        ])
        .output()
        .await
        .unwrap();
    assert!(!res_remote_deny.status.success());
    let stderr_deny = String::from_utf8_lossy(&res_remote_deny.stderr);
    assert!(
        stderr_deny.contains("--allow-local-exec"),
        "expected --allow-local-exec guidance, got: {stderr_deny}"
    );
    assert!(!out_remote.exists());

    // F-04: with --allow-local-exec, the same single non-loopback URL runs locally
    // inside the coordinator without contacting 10.186.0.11:9001 and builds the shard.
    let res_remote_allow = tokio::process::Command::new(coord)
        .args([
            "build-cache",
            "--workers",
            "http://10.186.0.11:9001",
            "--raw-cache",
            fixture.to_str().unwrap(),
            "--out",
            out_remote.to_str().unwrap(),
            "--entity",
            "regulatory",
            "--source-type",
            "ensembl",
            "--chrom",
            "22",
            "--allow-local-exec",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        res_remote_allow.status.success(),
        "build-cache with --allow-local-exec failed: {}",
        String::from_utf8_lossy(&res_remote_allow.stderr)
    );
    assert!(out_remote.join("regulatory/chr22.parquet").exists());
}

/// F-03: Interrupting `vepyr_coord` with SIGINT mid-stream must drop
/// `TempDirGuard` and `TempFileGuard` cleanly (no orphan spool dirs in TMPDIR
/// and no leftover `.tmp.*` files in the output directory) and exit with 130.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_sigint_cleans_up_spool_and_temp_files() {
    let tmp = tempfile::tempdir().unwrap();
    let (cache_dir, fasta) = write_cli_inputs(tmp.path()).await;
    let spool_tmp = tmp.path().join("isolated_tmpdir");
    let out_dir = tmp.path().join("out_dir");
    fs::create_dir_all(&spool_tmp).unwrap();
    fs::create_dir_all(&out_dir).unwrap();
    let out_path = out_dir.join("sigint_test.vcf.gz");

    // Spawn 2 workers whose session builder delays briefly before executing so
    // the coordinator deterministically creates its TempFileGuard + spool dir
    // and blocks waiting on the Flight stream when SIGINT arrives.
    async fn spawn_slow_worker() -> (String, tokio::task::JoinHandle<()>) {
        let worker = Worker::from_session_builder(|ctx: WorkerQueryContext| async move {
            tokio::time::sleep(std::time::Duration::from_secs(15)).await;
            Ok(ctx
                .builder
                .with_distributed_user_codec(VepDistributedCodec)
                .build())
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(worker.into_worker_server())
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        (format!("http://{addr}"), handle)
    }

    let (w1_url, h1) = spawn_slow_worker().await;
    let (w2_url, h2) = spawn_slow_worker().await;

    let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_vepyr_coord"))
        .env("TMPDIR", &spool_tmp)
        .args([
            "annotate",
            "--workers",
            &format!("{w1_url},{w2_url}"),
            "--vcf",
            fixture_vep115_dir()
                .join("multi_block_chr22.vcf.gz")
                .to_str()
                .unwrap(),
            "--cache",
            cache_dir.to_str().unwrap(),
            "--fasta",
            fasta.to_str().unwrap(),
            "--out",
            out_path.to_str().unwrap(),
            "--overwrite",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    // Wait until `vepyr_coord` has actually created the spool dir in TMPDIR
    // (confirming we interrupt *during* `stream_vcf_chunks_to_writer`).
    let mut saw_spool = false;
    for _ in 0..100 {
        let entries: Vec<_> = fs::read_dir(&spool_tmp)
            .unwrap()
            .filter_map(|e| e.ok())
            .collect();
        if entries.iter().any(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("vepyr_dist_spool_")
        }) {
            saw_spool = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        saw_spool,
        "coordinator never created spool directory in TMPDIR"
    );

    let pid = child.id().expect("child pid");
    let kill_status = std::process::Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .unwrap();
    assert!(kill_status.success());

    let output = tokio::time::timeout(std::time::Duration::from_secs(10), child.wait_with_output())
        .await
        .expect("vepyr_coord must exit promptly on SIGINT")
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(130),
        "expected exit code 130 on SIGINT, got {:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let leftover_spool: Vec<_> = fs::read_dir(&spool_tmp)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        leftover_spool.is_empty(),
        "orphan spool entries left in TMPDIR after SIGINT: {leftover_spool:?}"
    );
    let leftover_out: Vec<_> = fs::read_dir(&out_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        leftover_out.is_empty(),
        "orphan output/temp files left in out_dir after SIGINT: {leftover_out:?}"
    );

    h1.abort();
    h2.abort();
}

/// Issue #1 E2E: when 16 contiguous intra-chromosome partitions are executed on
/// 2 workers (`partitions_per_task = 2`, 4 execution slots), the scale-up
/// handler keeps each slot contiguous and the workers coalesce adjacent specs
/// into 1 `annotate_vep()` query per slot (4 distinct coalesced partition IDs
/// instead of 16) while producing bit-exact output matching single-node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_contiguous_merge_coalesces_adjacent_partitions_bit_exact() {
    use datafusion::arrow::array::UInt32Array;
    use futures::StreamExt;

    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_vep115_dir();
    let cache_dir = tmp.path().join("parquet_cache");
    let multi_vcf = fixture.join("multi_block_chr22.vcf.gz");

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    for entity in ["transcript", "exon", "regulatory", "variation"] {
        build_distributed_cache_chrom(
            &workers,
            fixture.to_str().unwrap(),
            cache_dir.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
    }

    let options_json = serde_json::to_string(&json!({
        "cache_format": "parquet",
        "check_existing": true,
        "preserve_record_layout": true,
        "hgvs": false,
        "everything": false
    }))
    .unwrap();

    // 1. Single-node upstream reference output.
    let single_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    register_vep_functions(&single_ctx);
    let multi_provider = VcfTableProvider::new(
        multi_vcf.to_str().unwrap().to_string(),
        None,
        None,
        None,
        false,
    )
    .unwrap()
    .with_record_layout()
    .unwrap();
    single_ctx
        .register_table("vcf_multi", Arc::new(multi_provider))
        .unwrap();
    let escaped_cache = cache_dir.to_str().unwrap().replace('\'', "''");
    let escaped_opts = options_json.replace('\'', "''");
    let single_batches = single_ctx
        .sql(&format!(
            "SELECT chrom, start, \"end\", id, ref, alt, qual, filter, \
             \"_vcf_raw_info\", \"_vcf_info_keys\", \"_vcf_format_keys\", \"CSQ\" \
             FROM annotate_vep('vcf_multi', '{escaped_cache}', 'parquet', '{escaped_opts}')"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ref_bytes = Vec::new();
    let mut ref_rows = 0u64;
    for b in &single_batches {
        if b.num_rows() == 0 {
            continue;
        }
        ref_rows += b.num_rows() as u64;
        let lines =
            batch_to_vcf_lines_for_file_format(b, &["CSQ".to_string()], &[], &[], false, "VCFv4.2")
                .unwrap();
        for l in lines {
            ref_bytes.extend_from_slice(l.line.as_bytes());
            ref_bytes.push(b'\n');
        }
    }
    assert_eq!(ref_rows, 4000);
    let ref_sha = hex::encode(Sha256::digest(&ref_bytes));

    // 2. Build 16 touching intra-chromosome partitions across the fixture's
    //    coordinate span and run on 2 workers x 2 slots (4 execution slots).
    let num_specs = 16u32;
    let span_start = 15_000_000i64;
    let step = 62_500i64;
    let specs: Vec<BalancedPartitionSpec> = (0..num_specs)
        .map(|i| {
            let start = span_start + (i as i64) * step;
            let end = start + step - 1;
            BalancedPartitionSpec {
                partition_idx: i,
                regions: vec![RegionRange {
                    chrom: "chr22".to_string(),
                    start: if i == 0 { None } else { Some(start) },
                    end: if i + 1 == num_specs { None } else { Some(end) },
                }],
                estimated_bytes: 1_000,
            }
        })
        .collect();

    let ann_cfg = VepAnnotateConfig {
        vcf_path: multi_vcf.to_str().unwrap().to_string(),
        cache_dir: cache_dir.to_str().unwrap().to_string(),
        fasta_path: None,
        options_json,
        local_workers: 1,
        desired_tasks: 2,
        partitions_per_task: 2,
        body_codec: BodyCodec::Zstd,
    };
    let ctx = build_coordinator_context(&workers, 2).unwrap();
    ctx.register_table(
        "vep_coalesce",
        Arc::new(VepAnnotateTableProvider::new(ann_cfg, specs)),
    )
    .unwrap();
    let plan = ctx
        .sql("SELECT * FROM vep_coalesce")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut raw_stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx()).unwrap();
    let schema = raw_stream.schema();

    let mut observed_batches = Vec::new();
    let mut distinct_pids = std::collections::BTreeSet::new();
    while let Some(batch_res) = raw_stream.next().await {
        let batch = batch_res.unwrap();
        let pids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            distinct_pids.insert(pids.value(row));
        }
        observed_batches.push(batch);
    }

    // 16 contiguous specs across 4 slots (2 workers x 2 ppt) must coalesce to
    // at most 4 executed queries (one per slot), not 16 separate setups.
    assert!(
        distinct_pids.len() <= 4 && !distinct_pids.is_empty(),
        "expected <= 4 coalesced partition IDs across 4 slots, got {}: {distinct_pids:?}",
        distinct_pids.len()
    );

    let replay_stream: datafusion::physical_plan::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(observed_batches.into_iter().map(Ok)),
        ),
    );
    let mut dist_bytes = Vec::new();
    let stats = stream_vcf_chunks_to_writer(replay_stream, &mut dist_bytes, false)
        .await
        .unwrap();
    assert_eq!(stats.total_rows, ref_rows);
    assert_eq!(
        stats.body_sha256.as_deref(),
        Some(ref_sha.as_str()),
        "coalesced 16-spec / 4-slot annotation must match single-node SHA-256 bit-for-bit"
    );
    assert_eq!(dist_bytes, ref_bytes);

    h1.abort();
    h2.abort();
}

/// Clone a single-chromosome Parquet file (re-tagging its `chrom` column) while
/// preserving Arrow schema and Parquet key-value metadata.
fn clone_parquet_file_with_chrom(src: &Path, dst: &Path, new_chrom_bare: &str) {
    use arrow::array::{LargeStringArray, StringViewArray};
    use arrow::datatypes::DataType;
    use parquet::arrow::ArrowWriter;

    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(src).unwrap()).unwrap();
    let schema = builder.schema().clone();
    let kv = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .cloned();
    let chrom_col = schema.index_of("chrom").unwrap();
    let reader = builder.build().unwrap();

    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let mut props_builder = parquet::file::properties::WriterProperties::builder();
    if let Some(meta) = kv {
        props_builder = props_builder.set_key_value_metadata(Some(meta));
    }
    let mut writer = ArrowWriter::try_new(
        File::create(dst).unwrap(),
        schema.clone(),
        Some(props_builder.build()),
    )
    .unwrap();

    for batch_res in reader {
        let batch = batch_res.unwrap();
        let n = batch.num_rows();
        let col = batch.column(chrom_col);
        let new_col: arrow::array::ArrayRef = match col.data_type() {
            DataType::Utf8 => {
                let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
                let vals: Vec<Option<String>> = (0..n)
                    .map(|i| {
                        (!arr.is_null(i)).then(|| {
                            if arr.value(i).starts_with("chr") {
                                format!("chr{new_chrom_bare}")
                            } else {
                                new_chrom_bare.to_string()
                            }
                        })
                    })
                    .collect();
                Arc::new(StringArray::from(vals))
            }
            DataType::Utf8View => {
                let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                let vals: Vec<Option<String>> = (0..n)
                    .map(|i| {
                        (!arr.is_null(i)).then(|| {
                            if arr.value(i).starts_with("chr") {
                                format!("chr{new_chrom_bare}")
                            } else {
                                new_chrom_bare.to_string()
                            }
                        })
                    })
                    .collect();
                Arc::new(StringViewArray::from(vals))
            }
            DataType::LargeUtf8 => {
                let arr = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
                let vals: Vec<Option<String>> = (0..n)
                    .map(|i| {
                        (!arr.is_null(i)).then(|| {
                            if arr.value(i).starts_with("chr") {
                                format!("chr{new_chrom_bare}")
                            } else {
                                new_chrom_bare.to_string()
                            }
                        })
                    })
                    .collect();
                Arc::new(LargeStringArray::from(vals))
            }
            other => panic!("unexpected chrom column type: {other:?}"),
        };
        let mut cols = batch.columns().to_vec();
        cols[chrom_col] = new_col;
        let rewritten = RecordBatch::try_new(schema.clone(), cols).unwrap();
        writer.write(&rewritten).unwrap();
    }
    writer.close().unwrap();
}

fn clone_entity_chr22_as_chr21(cache_dir: &Path, entity: &str) {
    use datafusion_bio_function_vep::cache::manifest::{ChromDatasetEntry, ChromManifest};

    let entity_dir = cache_dir.join(entity);
    let mut manifest = ChromManifest::read_from_entity_dir(&entity_dir).unwrap();
    let src_entry = manifest
        .entries
        .iter()
        .find(|e| e.chrom == "chr22" || e.chrom == "22")
        .cloned()
        .unwrap();
    let src_path = entity_dir.join(&src_entry.dataset);
    let dst_dataset = src_entry.dataset.replace("chr22", "chr21");
    let dst_path = entity_dir.join(&dst_dataset);

    if src_path.is_dir() {
        fs::create_dir_all(&dst_path).unwrap();
        for entry in fs::read_dir(&src_path).unwrap() {
            let entry = entry.unwrap();
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("parquet") {
                clone_parquet_file_with_chrom(&p, &dst_path.join(entry.file_name()), "21");
            }
        }
    } else {
        clone_parquet_file_with_chrom(&src_path, &dst_path, "21");
    }

    manifest.entries.insert(
        0,
        ChromDatasetEntry {
            chrom: if src_entry.chrom.starts_with("chr") {
                "chr21".to_string()
            } else {
                "21".to_string()
            },
            dataset: dst_dataset,
            rows: src_entry.rows,
        },
    );
    manifest.write_to_entity_dir(&entity_dir).unwrap();
}

/// Multi-chromosome E2E: when `chr21` and `chr22` touch inside a single
/// coalesced execution slot (6 specs across 4 slots on 2 workers so one slot
/// merges `[chr21 tail, chr22 head]` into a single `annotate_vep()` query),
/// distributed output preserves exact `chr21 -> chr22` record order and matches
/// single-node `annotate_vep()` bit-for-bit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_worker_multi_chrom_coalesced_slot_preserves_order_bit_exact() {
    use datafusion::arrow::array::UInt32Array;
    use futures::StreamExt;

    let tmp = tempfile::tempdir().unwrap();
    let fixture = fixture_vep115_dir();
    let cache_dir = tmp.path().join("parquet_cache_2chrom");

    let (w1_url, h1) = spawn_localhost_worker().await;
    let (w2_url, h2) = spawn_localhost_worker().await;
    let workers = vec![w1_url, w2_url];

    for entity in ["transcript", "exon", "regulatory", "variation"] {
        build_distributed_cache_chrom(
            &workers,
            fixture.to_str().unwrap(),
            cache_dir.to_str().unwrap(),
            entity,
            "ensembl",
            "22",
            2,
            None,
            true,
            false,
        )
        .await
        .unwrap();
        clone_entity_chr22_as_chr21(&cache_dir, entity);
    }

    // Build a two-chromosome VCF (26 records on chr21 followed by 26 records on chr22).
    let mut fixture_text = String::new();
    std::io::Read::read_to_string(
        &mut noodles_bgzf::Reader::new(File::open(fixture.join("test_chr22.vcf.gz")).unwrap()),
        &mut fixture_text,
    )
    .unwrap();
    let mut two_chrom_vcf = String::new();
    let mut chr22_records = Vec::new();
    for line in fixture_text.lines() {
        if line.starts_with("##contig=<ID=chr22") {
            two_chrom_vcf.push_str("##contig=<ID=chr21,length=46709983>\n");
            two_chrom_vcf.push_str(line);
            two_chrom_vcf.push('\n');
        } else if line.starts_with('#') {
            two_chrom_vcf.push_str(line);
            two_chrom_vcf.push('\n');
        } else if !line.is_empty() {
            chr22_records.push(line.to_string());
        }
    }
    for rec in &chr22_records {
        two_chrom_vcf.push_str(&rec.replacen("chr22\t", "chr21\t", 1));
        two_chrom_vcf.push('\n');
    }
    for rec in &chr22_records {
        two_chrom_vcf.push_str(rec);
        two_chrom_vcf.push('\n');
    }
    let vcf_path = tmp.path().join("two_chrom_chr21_chr22.vcf");
    fs::write(&vcf_path, two_chrom_vcf).unwrap();

    let options_json = serde_json::to_string(&json!({
        "cache_format": "parquet",
        "check_existing": true,
        "preserve_record_layout": true,
        "hgvs": false,
        "everything": false
    }))
    .unwrap();

    // 1. Single-node upstream reference output.
    let single_ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    register_vep_functions(&single_ctx);
    let single_provider = VcfTableProvider::new(
        vcf_path.to_str().unwrap().to_string(),
        None,
        None,
        None,
        false,
    )
    .unwrap()
    .with_record_layout()
    .unwrap();
    single_ctx
        .register_table("vcf_2chrom", Arc::new(single_provider))
        .unwrap();
    let escaped_cache = cache_dir.to_str().unwrap().replace('\'', "''");
    let escaped_opts = options_json.replace('\'', "''");
    let single_batches = single_ctx
        .sql(&format!(
            "SELECT chrom, start, \"end\", id, ref, alt, qual, filter, \
             \"_vcf_raw_info\", \"_vcf_info_keys\", \"_vcf_format_keys\", \"CSQ\" \
             FROM annotate_vep('vcf_2chrom', '{escaped_cache}', 'parquet', '{escaped_opts}')"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ref_bytes = Vec::new();
    let mut ref_rows = 0u64;
    for b in &single_batches {
        if b.num_rows() == 0 {
            continue;
        }
        ref_rows += b.num_rows() as u64;
        let lines =
            batch_to_vcf_lines_for_file_format(b, &["CSQ".to_string()], &[], &[], false, "VCFv4.2")
                .unwrap();
        for l in lines {
            ref_bytes.extend_from_slice(l.line.as_bytes());
            ref_bytes.push(b'\n');
        }
    }
    assert_eq!(ref_rows, 52);
    let ref_sha = hex::encode(Sha256::digest(&ref_bytes));

    // 2. Six equal-weight contiguous specs across chr21 (0, 1, 2) and chr22 (3, 4, 5)
    //    on 2 workers x 2 slots (= 4 slots). Painter's partition produces slots
    //    [0, 1], [2, 3], [4], [5] so slot [2, 3] coalesces chr21 tail + chr22 head
    //    into a single multi-chromosome `annotate_vep()` query.
    let specs = vec![
        BalancedPartitionSpec {
            partition_idx: 0,
            regions: vec![RegionRange {
                chrom: "chr21".into(),
                start: None,
                end: Some(15_000_899),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 1,
            regions: vec![RegionRange {
                chrom: "chr21".into(),
                start: Some(15_000_900),
                end: Some(15_003_999),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 2,
            regions: vec![RegionRange {
                chrom: "chr21".into(),
                start: Some(15_004_000),
                end: None,
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 3,
            regions: vec![RegionRange {
                chrom: "chr22".into(),
                start: None,
                end: Some(15_000_899),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 4,
            regions: vec![RegionRange {
                chrom: "chr22".into(),
                start: Some(15_000_900),
                end: Some(15_003_999),
            }],
            estimated_bytes: 100,
        },
        BalancedPartitionSpec {
            partition_idx: 5,
            regions: vec![RegionRange {
                chrom: "chr22".into(),
                start: Some(15_004_000),
                end: None,
            }],
            estimated_bytes: 100,
        },
    ];

    let ann_cfg = VepAnnotateConfig {
        vcf_path: vcf_path.to_str().unwrap().to_string(),
        cache_dir: cache_dir.to_str().unwrap().to_string(),
        fasta_path: None,
        options_json,
        local_workers: 1,
        desired_tasks: 2,
        partitions_per_task: 2,
        body_codec: BodyCodec::Zstd,
    };
    let ctx = build_coordinator_context(&workers, 2).unwrap();
    ctx.register_table(
        "vep_2chrom_coalesce",
        Arc::new(VepAnnotateTableProvider::new(ann_cfg, specs)),
    )
    .unwrap();
    let plan = ctx
        .sql("SELECT * FROM vep_2chrom_coalesce")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let mut raw_stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx()).unwrap();
    let schema = raw_stream.schema();

    let mut observed_batches = Vec::new();
    let mut distinct_pids = std::collections::BTreeSet::new();
    while let Some(batch_res) = raw_stream.next().await {
        let batch = batch_res.unwrap();
        let pids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            distinct_pids.insert(pids.value(row));
        }
        observed_batches.push(batch);
    }

    // 6 specs across 4 slots coalesce into 4 executed queries (pid 2 covers both chr21 tail and chr22 head).
    assert_eq!(
        distinct_pids.len(),
        4,
        "expected 4 coalesced queries across 4 slots (including chr21+chr22 straddling slot), got {distinct_pids:?}"
    );
    assert!(
        distinct_pids.contains(&2) && !distinct_pids.contains(&3),
        "spec 3 (chr22 head) must have coalesced into spec 2 (chr21 tail): {distinct_pids:?}"
    );

    let replay_stream: datafusion::physical_plan::SendableRecordBatchStream = Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(observed_batches.into_iter().map(Ok)),
        ),
    );
    let mut dist_bytes = Vec::new();
    let stats = stream_vcf_chunks_to_writer(replay_stream, &mut dist_bytes, false)
        .await
        .unwrap();
    assert_eq!(stats.total_rows, ref_rows);
    assert_eq!(
        stats.body_sha256.as_deref(),
        Some(ref_sha.as_str()),
        "multi-chromosome coalesced annotation (chr21+chr22 in one slot) must match single-node SHA-256 bit-for-bit"
    );
    assert_eq!(dist_bytes, ref_bytes);

    h1.abort();
    h2.abort();
}
