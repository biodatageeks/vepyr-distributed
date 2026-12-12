//! Self-contained 2-worker localhost Arrow Flight integration tests for
//! `vepyr-distributed` comparing distributed execution against upstream
//! single-node `datafusion-bio-function-vep`.

use arrow::array::RecordBatch;
use datafusion_bio_format_ensembl_cache::{CacheSourceType, VEP_CACHE_VERSION_METADATA_KEY};
use datafusion_bio_function_vep::cache::build::{CacheBuildOptions, build_parquet_variation_chrom};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use vepyr_distributed::cache_build::build_distributed_cache_chrom;
use vepyr_distributed::cache_scan_exec::{DistributedEnsemblTableProvider, EnsemblScanConfig};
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
