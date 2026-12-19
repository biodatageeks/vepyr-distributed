//! Distributed variant annotation and Ensembl cache construction for VEPYR
//! built on top of `datafusion-distributed` (Arrow Flight gRPC).

pub mod annotate_exec;
pub mod bgzf;
pub mod cache_build;
pub mod cache_metadata;
pub mod cache_scan_exec;
pub mod codec;
pub mod parquet_chunks;
pub mod partitioner;
pub mod translation_sift;
pub mod variation_build_exec;

use async_trait::async_trait;
use datafusion::common::DataFusionError;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedExec, DistributedExt, SessionStateBuilderExt, Worker, WorkerQueryContext,
    WorkerResolver,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use url::Url;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Generate a unique process-local suffix for temporary files and directories.
pub fn unique_temp_suffix() -> String {
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{}_{}_{}", std::process::id(), nanos, seq)
}

/// RAII guard for a temporary file that removes the file on drop unless
/// [`TempFileGuard::persist`] succeeds.
pub struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    pub fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    /// Create a sibling temporary path in the same directory as `target` so
    /// [`Self::persist`] performs an atomic same-filesystem rename.
    pub fn sibling_of(target: &Path) -> Self {
        let file_name = target
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("output");
        let tmp_name = format!(".{file_name}.tmp.{}", unique_temp_suffix());
        let tmp_path = match target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
            _ => PathBuf::from(tmp_name),
        };
        Self::new(tmp_path)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Atomically rename the temporary file to `target` and disarm cleanup.
    pub fn persist(mut self, target: &Path) -> Result<(), DataFusionError> {
        std::fs::rename(&self.path, target).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to atomically rename '{}' to '{}': {e}",
                self.path.display(),
                target.display()
            ))
        })?;
        self.armed = false;
        Ok(())
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// RAII guard for a temporary directory removed recursively on drop.
pub struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    pub fn create(prefix: &str) -> Result<Self, DataFusionError> {
        let path = std::env::temp_dir().join(format!("{prefix}_{}", unique_temp_suffix()));
        std::fs::create_dir_all(&path).map_err(|e| {
            DataFusionError::Execution(format!(
                "Failed to create temporary directory '{}': {e}",
                path.display()
            ))
        })?;
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

use crate::annotate_exec::{
    vep_annotate_desired_task_count_handler, vep_annotate_scale_up_leaf_node_handler,
};
use crate::cache_scan_exec::{
    ensembl_scan_desired_task_count_handler, ensembl_scan_scale_up_leaf_node_handler,
};
use crate::codec::VepDistributedCodec;
use crate::translation_sift::{
    sift_position_desired_task_count_handler, sift_position_scale_up_leaf_node_handler,
};
use crate::variation_build_exec::{
    variation_build_desired_task_count_handler, variation_build_scale_up_leaf_node_handler,
};

/// Static list of remote `vepyr-worker` Arrow Flight gRPC endpoints.
#[derive(Debug, Clone)]
pub struct StaticWorkerResolver {
    urls: Vec<Url>,
}

impl StaticWorkerResolver {
    pub fn from_strings(endpoints: &[String]) -> Result<Self, DataFusionError> {
        let urls = endpoints
            .iter()
            .map(|ep| {
                let normalized = if ep.starts_with("http://") || ep.starts_with("https://") {
                    ep.clone()
                } else {
                    format!("http://{ep}")
                };
                Url::parse(&normalized).map_err(|e| {
                    DataFusionError::Configuration(format!("Invalid worker URL '{ep}': {e}"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        if urls.is_empty() {
            return Err(DataFusionError::Configuration(
                "At least one worker endpoint is required".to_string(),
            ));
        }
        Ok(Self { urls })
    }

    pub fn len(&self) -> usize {
        self.urls.len()
    }

    pub fn is_empty(&self) -> bool {
        self.urls.is_empty()
    }
}

fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// Reject targeting a single remote worker unless `allow_local_exec` is set.
///
/// `datafusion-distributed` omits its network boundary for 1-task plans and
/// runs the entire plan in-process inside the coordinator, leaving the remote
/// worker idle while consuming full worker RAM and local disk paths on the
/// coordinator (up to ~4.65 GiB RSS on `chr1 translation`). Loopback single-
/// worker endpoints (`localhost`, `127.0.0.1`, `::1`) are always permitted.
pub fn ensure_single_worker_allowed(
    worker_urls: &[String],
    allow_local_exec: bool,
) -> Result<(), DataFusionError> {
    let resolver = StaticWorkerResolver::from_strings(worker_urls)?;
    if resolver.urls.len() != 1 || allow_local_exec {
        return Ok(());
    }
    let only = &resolver.urls[0];
    if is_loopback_url(only) {
        return Ok(());
    }
    Err(DataFusionError::Configuration(format!(
        "A single remote worker ('{only}') cannot be targeted over Arrow Flight because \
         datafusion-distributed executes 1-task plans in-process inside the coordinator \
         (requiring worker-equivalent RAM and local data paths while leaving the remote \
         worker idle); pass at least 2 --workers for distributed execution, or pass \
         --allow-local-exec to run locally in the coordinator"
    )))
}

#[async_trait]
impl WorkerResolver for StaticWorkerResolver {
    fn get_urls(&self) -> Result<Vec<Url>, DataFusionError> {
        Ok(self.urls.clone())
    }
}

/// Build a coordinator `SessionContext` wired with `datafusion-distributed`,
/// `VepDistributedCodec`, and the custom task-count / leaf-scale-up handlers
/// for both distributed annotation and distributed cache scanning.
pub fn build_coordinator_context(
    worker_urls: &[String],
    target_partitions: usize,
) -> Result<SessionContext, DataFusionError> {
    let resolver = StaticWorkerResolver::from_strings(worker_urls)?;
    let cfg = SessionConfig::new().with_target_partitions(target_partitions.max(1));
    let state = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_distributed_worker_resolver(resolver)
        .with_distributed_planner()
        .with_distributed_user_codec(VepDistributedCodec)
        .with_distributed_desired_task_count_handler(vep_annotate_desired_task_count_handler)
        .with_distributed_desired_task_count_handler(ensembl_scan_desired_task_count_handler)
        .with_distributed_desired_task_count_handler(variation_build_desired_task_count_handler)
        .with_distributed_desired_task_count_handler(sift_position_desired_task_count_handler)
        .with_distributed_scale_up_leaf_node_handler(vep_annotate_scale_up_leaf_node_handler)
        .with_distributed_scale_up_leaf_node_handler(ensembl_scan_scale_up_leaf_node_handler)
        .with_distributed_scale_up_leaf_node_handler(variation_build_scale_up_leaf_node_handler)
        .with_distributed_scale_up_leaf_node_handler(sift_position_scale_up_leaf_node_handler)
        .build();
    Ok(SessionContext::from(state))
}

/// Fail when several workers were requested but `plan` would run entirely inside
/// the coordinator.
///
/// `datafusion-distributed` only inserts a network boundary above a plan with
/// more than one output partition, and returns the local plan unchanged
/// otherwise. With one partition per task the workers would sit idle without
/// any error, so reject the plan instead.
pub fn ensure_plan_uses_workers(
    plan: &Arc<dyn ExecutionPlan>,
    num_workers: usize,
) -> Result<(), DataFusionError> {
    if plan.is::<DistributedExec>() {
        return Ok(());
    }
    if num_workers > 1 {
        return Err(DataFusionError::Configuration(format!(
            "{num_workers} workers were given, but this plan would run entirely in the coordinator \
             and leave them idle; use --partitions-per-task 2 or higher"
        )));
    }
    log::warn!("This plan runs in the coordinator process; the worker receives no work");
    Ok(())
}

/// Build a `datafusion_distributed::Worker` configured to decode and execute
/// `VepAnnotateExec` and `EnsemblCacheScanExec` plans arriving via Arrow Flight.
pub fn build_worker() -> Worker {
    Worker::from_session_builder(|ctx: WorkerQueryContext| async move {
        Ok(ctx
            .builder
            .with_distributed_user_codec(VepDistributedCodec)
            .build())
    })
}

/// Helper to create a shared Arc codec instance.
pub fn codec_arc() -> Arc<VepDistributedCodec> {
    Arc::new(VepDistributedCodec)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::annotate_exec::{
        BodyCodec, VepAnnotateConfig, VepAnnotateExec, build_output_header, input_sample_names,
        stream_vcf_chunks_to_writer, vep_annotate_scale_up_leaf_node_handler,
    };
    use crate::cache_scan_exec::{
        EnsemblCacheScanExec, EnsemblScanConfig, chrom_eq_filter_matches,
        ensembl_scan_scale_up_leaf_node_handler,
    };
    use crate::parquet_chunks::{collect_parquet_chunks, parquet_chunk_schema};
    use crate::partitioner::{BalancedPartitionSpec, RegionRange};
    use crate::variation_build_exec::{
        VariationBuildConfig, VariationBuildMeta, VepVariationBuildExec, compress_warm_starts,
        decompress_warm_starts, variation_build_scale_up_leaf_node_handler,
    };
    use arrow::array::{
        BinaryArray, BooleanArray, Int8Array, RecordBatch, StringArray, UInt32Array, UInt64Array,
    };
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion_bio_function_vep::parquet_cache::write::VariationParquetShardWriter;
    use datafusion_distributed::ScaleUpLeafNodeEvent;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use std::collections::{BTreeSet, HashSet};
    use std::fs::File;

    #[test]
    fn static_worker_resolver_normalizes_urls() {
        let r = StaticWorkerResolver::from_strings(&[
            "10.186.0.11:9001".to_string(),
            "http://10.186.0.8:9001".to_string(),
        ])
        .unwrap();
        let urls = r.get_urls().unwrap();
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[0].as_str(), "http://10.186.0.11:9001/");
        assert_eq!(urls[1].as_str(), "http://10.186.0.8:9001/");
    }

    #[test]
    fn single_remote_worker_requires_allow_local_exec() {
        // Single remote IP or hostname is rejected without --allow-local-exec
        for ep in [
            "http://10.186.0.11:9001",
            "10.186.0.11:9001",
            "worker-1:9001",
        ] {
            let err = ensure_single_worker_allowed(&[ep.to_string()], false)
                .unwrap_err()
                .to_string();
            assert!(err.contains("--allow-local-exec"), "{ep}: {err}");
            assert!(ensure_single_worker_allowed(&[ep.to_string()], true).is_ok());
        }
        // Single loopback endpoint is allowed without the flag
        for ep in [
            "http://127.0.0.1:9001",
            "127.0.0.1:9001",
            "http://localhost:9001",
            "http://[::1]:9001",
        ] {
            assert!(
                ensure_single_worker_allowed(&[ep.to_string()], false).is_ok(),
                "loopback '{ep}' must be allowed"
            );
        }
        // Multi-worker cluster is always allowed without the flag
        assert!(
            ensure_single_worker_allowed(
                &[
                    "http://10.186.0.11:9001".to_string(),
                    "http://10.186.0.8:9001".to_string()
                ],
                false
            )
            .is_ok()
        );
    }

    #[test]
    fn warm_starts_delta_zstd_roundtrip() {
        let mut warm = BTreeSet::new();
        for p in [100i64, 101, 102, 50_000, 50_001, 248_956_422] {
            warm.insert(p);
        }
        let encoded = compress_warm_starts(&warm).unwrap();
        let decoded = decompress_warm_starts(&encoded).unwrap();
        assert_eq!(decoded.len(), warm.len());
        assert!(decoded.windows(2).all(|w| w[0] < w[1]));
        for p in warm {
            assert!(decoded.binary_search(&p).is_ok());
        }
    }

    #[test]
    fn vep_annotate_exec_payload_roundtrip_checks_all_fields() {
        let cfg = VepAnnotateConfig {
            vcf_path: "/data/input/test.vcf.gz".to_string(),
            cache_dir: "/data/cache".to_string(),
            fasta_path: Some("/data/ref/ref.fa".to_string()),
            options_json: "{\"hgvs\":true}".to_string(),
            local_workers: 2,
            desired_tasks: 4,
            partitions_per_task: 2,
            body_codec: BodyCodec::Bgzf,
        };
        let specs = vec![
            BalancedPartitionSpec {
                partition_idx: 0,
                regions: vec![RegionRange {
                    chrom: "chr1".to_string(),
                    start: Some(1),
                    end: Some(10_000_000),
                }],
                estimated_bytes: 1_000_000,
            },
            BalancedPartitionSpec {
                partition_idx: 1,
                regions: vec![RegionRange {
                    chrom: "chr1".to_string(),
                    start: Some(10_000_001),
                    end: None,
                }],
                estimated_bytes: 500_000,
            },
        ];
        let exec = VepAnnotateExec::new(cfg.clone(), specs.clone());
        let bytes = exec.encode_payload().unwrap();
        let decoded_plan = VepAnnotateExec::decode_payload(&bytes).unwrap();
        assert_eq!(decoded_plan.name(), "VepAnnotateExec");
        let decoded = decoded_plan
            .downcast_ref::<VepAnnotateExec>()
            .expect("VepAnnotateExec");
        assert_eq!(decoded.config, cfg);
        assert_eq!(decoded.tasks.len(), 1);
        assert_eq!(decoded.tasks[0].len(), 2);
        let decoded_specs: Vec<BalancedPartitionSpec> = decoded.tasks[0]
            .iter()
            .flat_map(|slot| slot.iter().cloned())
            .collect();
        assert_eq!(decoded_specs.len(), specs.len());
        let decoded_ids: HashSet<u32> = decoded_specs.iter().map(|s| s.partition_idx).collect();
        assert_eq!(decoded_ids, HashSet::from([0, 1]));
    }

    #[test]
    fn vep_annotate_config_without_body_codec_defaults_to_zstd() {
        let cfg: VepAnnotateConfig = serde_json::from_value(serde_json::json!({
            "vcf_path": "/data/in.vcf.gz",
            "cache_dir": "/data/cache",
            "fasta_path": null,
            "options_json": "{}",
            "local_workers": 1,
            "desired_tasks": 2,
            "partitions_per_task": 2
        }))
        .unwrap();
        assert_eq!(cfg.body_codec, BodyCodec::Zstd);
        let plan = serde_json::to_value(&cfg).unwrap();
        assert!(
            plan.get("body_codec").is_none(),
            "the default codec must not be serialized: {plan}"
        );
        let bgzf = VepAnnotateConfig {
            body_codec: BodyCodec::Bgzf,
            ..cfg
        };
        assert_eq!(
            serde_json::to_value(&bgzf).unwrap()["body_codec"],
            serde_json::json!("bgzf")
        );
        assert_eq!(
            serde_json::to_value(BodyCodec::Bgzf).unwrap(),
            serde_json::json!("bgzf")
        );
    }

    #[test]
    fn output_header_ends_with_column_line_including_samples() {
        let lines = vec![
            "##fileformat=VCFv4.2".to_string(),
            "##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">".to_string(),
            "##datafusion-bio-function-vep=\"x\"".to_string(),
        ];
        let header = String::from_utf8(build_output_header(
            &lines,
            "Consequence annotations. Format: Allele|Consequence",
            &["HG002".to_string(), "HG003".to_string()],
        ))
        .unwrap();
        assert_eq!(
            header,
            "##fileformat=VCFv4.2\n\
             ##FORMAT=<ID=GT,Number=1,Type=String,Description=\"Genotype\">\n\
             ##datafusion-bio-function-vep=\"x\"\n\
             ##INFO=<ID=CSQ,Number=.,Type=String,Description=\"Consequence annotations. Format: Allele|Consequence\">\n\
             #CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tHG002\tHG003\n"
        );
    }

    #[test]
    fn input_sample_names_reads_metadata_and_rejects_bad_json() {
        use arrow::datatypes::Schema;
        use datafusion_bio_format_core::metadata::VCF_SAMPLE_NAMES_KEY;
        let with = |v: &str| {
            Schema::empty().with_metadata(
                [(VCF_SAMPLE_NAMES_KEY.to_string(), v.to_string())]
                    .into_iter()
                    .collect(),
            )
        };
        assert!(input_sample_names(&Schema::empty()).unwrap().is_empty());
        assert_eq!(
            input_sample_names(&with("[\"S1\",\"S2\"]")).unwrap(),
            vec!["S1".to_string(), "S2".to_string()]
        );
        assert!(input_sample_names(&with("S1,S2")).is_err());
    }

    #[test]
    fn output_header_without_samples_has_no_format_column() {
        let header = String::from_utf8(build_output_header(
            &["##fileformat=VCFv4.2".to_string()],
            "d",
            &[],
        ))
        .unwrap();
        assert!(header.ends_with("\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"));
    }

    #[test]
    fn output_header_keeps_a_given_column_line_once() {
        let lines = vec![
            "##fileformat=VCFv4.2".to_string(),
            "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1".to_string(),
        ];
        let header =
            String::from_utf8(build_output_header(&lines, "d", &["OTHER".to_string()])).unwrap();
        assert_eq!(header.matches("#CHROM").count(), 1);
        assert!(header.ends_with("##INFO=<ID=CSQ,Number=.,Type=String,Description=\"d\">\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\tS1\n"));
    }

    #[test]
    fn vep_variation_build_exec_payload_roundtrip_checks_all_fields() {
        let mut warm = BTreeSet::new();
        warm.insert(12_345);
        warm.insert(67_890);
        let warm_bytes = compress_warm_starts(&warm).unwrap();
        let meta = VariationBuildMeta {
            raw_cache_root: "/data/raw".to_string(),
            cache_source_type: "merged".to_string(),
            cache_version: "115".to_string(),
            chrom: "22".to_string(),
            desired_tasks: 4,
            partitions_per_task: 2,
            total_partitions: 8,
        };
        let cfg = VariationBuildConfig {
            meta: meta.clone(),
            warm_starts_zstd: warm_bytes.clone(),
        };
        let exec = VepVariationBuildExec::new(cfg);
        let bytes = exec.encode_payload().unwrap();
        let decoded_plan = VepVariationBuildExec::decode_payload(&bytes).unwrap();
        assert_eq!(decoded_plan.name(), "VepVariationBuildExec");
        let decoded = decoded_plan
            .downcast_ref::<VepVariationBuildExec>()
            .expect("VepVariationBuildExec");
        assert_eq!(decoded.config.meta, meta);
        assert_eq!(decoded.config.warm_starts_zstd, warm_bytes);
    }

    #[test]
    fn ensembl_cache_scan_exec_payload_roundtrip_checks_all_fields() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("22")).unwrap();
        std::fs::write(dir.path().join("22/all_vars.gz"), b"").unwrap();
        std::fs::write(
            dir.path().join("info.txt"),
            "species\thomo_sapiens\nassembly\tGRCh38\ncache_version\t115\nvar_type\ttabix\n\
             variation_cols\tchr,variation_name,start,end,allele_string\n",
        )
        .unwrap();
        let cfg = EnsemblScanConfig {
            raw_cache_root: dir.path().to_str().unwrap().to_string(),
            entity_kind: "variation".to_string(),
            cache_source_type: "merged".to_string(),
            expected_cache_version: Some("115".to_string()),
            chrom_filter: Some("22".to_string()),
            desired_tasks: 2,
            partitions_per_task: 2,
            total_partitions: 4,
            projection: Some(vec![0, 1]),
            preserve_sort_order: false,
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("chrom", DataType::Utf8, false),
            Field::new("start", DataType::Int64, false),
        ]));
        let exec = EnsemblCacheScanExec::new(cfg.clone(), Arc::clone(&schema));
        let bytes = exec.encode_payload().unwrap();
        let decoded_plan = EnsemblCacheScanExec::decode_payload(&bytes).unwrap();
        assert_eq!(decoded_plan.name(), "EnsemblCacheScanExec");
        let decoded = decoded_plan
            .downcast_ref::<EnsemblCacheScanExec>()
            .expect("EnsemblCacheScanExec");
        assert_eq!(decoded.config, cfg);
        assert_eq!(decoded.schema().fields().len(), 2);
    }

    #[test]
    fn scale_up_handlers_assign_every_partition_exactly_once() {
        let session_cfg = SessionConfig::new();
        let cfg = VepAnnotateConfig {
            vcf_path: "/data/in.vcf.gz".to_string(),
            cache_dir: "/data/cache".to_string(),
            fasta_path: None,
            options_json: "{}".to_string(),
            local_workers: 1,
            desired_tasks: 4,
            partitions_per_task: 2,
            body_codec: BodyCodec::Zstd,
        };
        let specs: Vec<BalancedPartitionSpec> = (0..11u32)
            .map(|i| BalancedPartitionSpec {
                partition_idx: i,
                regions: vec![RegionRange {
                    chrom: "chr1".to_string(),
                    start: Some((i as i64) * 100 + 1),
                    end: Some((i as i64 + 1) * 100),
                }],
                estimated_bytes: (11 - i as u64) * 1000,
            })
            .collect();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(VepAnnotateExec::new(cfg, specs));
        let ev = ScaleUpLeafNodeEvent {
            plan: &plan,
            task_count: 4,
            session_config: &session_cfg,
        };
        let resp = vep_annotate_scale_up_leaf_node_handler(ev)
            .expect("handler matched")
            .unwrap();
        let scaled = resp
            .plan
            .downcast_ref::<VepAnnotateExec>()
            .expect("VepAnnotateExec");
        assert_eq!(scaled.tasks.len(), 4);
        let mut seen = Vec::new();
        for task_slots in &scaled.tasks {
            assert_eq!(task_slots.len(), 2);
            for slot in task_slots {
                for sp in slot {
                    seen.push(sp.partition_idx);
                }
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, (0..11u32).collect::<Vec<_>>());

        // Re-scaling an already-scaled node (whose `all_partitions` is empty)
        // must still preserve every partition without silently dropping them!
        let rescaled = vep_annotate_scale_up_leaf_node_handler(ScaleUpLeafNodeEvent {
            plan: &resp.plan,
            task_count: 2,
            session_config: &session_cfg,
        })
        .expect("handler matched on already-scaled node")
        .unwrap();
        let rescaled_exec = rescaled
            .plan
            .downcast_ref::<VepAnnotateExec>()
            .expect("VepAnnotateExec");
        let mut reseen: Vec<u32> = rescaled_exec
            .tasks
            .iter()
            .flat_map(|slots| slots.iter().flat_map(|s| s.iter().map(|p| p.partition_idx)))
            .collect();
        reseen.sort_unstable();
        assert_eq!(reseen, (0..11u32).collect::<Vec<_>>());

        // Check EnsemblCacheScanExec and VepVariationBuildExec scale-up handlers
        let scan_schema = Arc::new(Schema::new(vec![Field::new(
            "chrom",
            DataType::Utf8,
            false,
        )]));
        let scan_plan: Arc<dyn ExecutionPlan> = Arc::new(EnsemblCacheScanExec::new(
            EnsemblScanConfig {
                raw_cache_root: "/raw".into(),
                entity_kind: "exon".into(),
                cache_source_type: "merged".into(),
                expected_cache_version: Some("116".into()),
                chrom_filter: Some("1".into()),
                desired_tasks: 1,
                partitions_per_task: 2,
                total_partitions: 2,
                projection: None,
                preserve_sort_order: false,
            },
            scan_schema,
        ));
        let scan_scaled = ensembl_scan_scale_up_leaf_node_handler(ScaleUpLeafNodeEvent {
            plan: &scan_plan,
            task_count: 3,
            session_config: &session_cfg,
        })
        .unwrap()
        .unwrap();
        let scan_exec = scan_scaled
            .plan
            .downcast_ref::<EnsemblCacheScanExec>()
            .unwrap();
        assert_eq!(scan_exec.config.desired_tasks, 3);
        assert_eq!(scan_exec.config.total_partitions, 6);

        let var_plan: Arc<dyn ExecutionPlan> =
            Arc::new(VepVariationBuildExec::new(VariationBuildConfig {
                meta: VariationBuildMeta {
                    raw_cache_root: "/raw".into(),
                    cache_source_type: "merged".into(),
                    cache_version: "115".into(),
                    chrom: "22".into(),
                    desired_tasks: 1,
                    partitions_per_task: 2,
                    total_partitions: 2,
                },
                warm_starts_zstd: vec![],
            }));
        let var_scaled = variation_build_scale_up_leaf_node_handler(ScaleUpLeafNodeEvent {
            plan: &var_plan,
            task_count: 4,
            session_config: &session_cfg,
        })
        .unwrap()
        .unwrap();
        let var_exec = var_scaled
            .plan
            .downcast_ref::<VepVariationBuildExec>()
            .unwrap();
        assert_eq!(var_exec.config.meta.desired_tasks, 4);
        assert_eq!(var_exec.config.meta.total_partitions, 8);
    }

    #[test]
    fn chrom_eq_filter_matches_strictly() {
        assert!(chrom_eq_filter_matches(&col("chrom").eq(lit("1")), "1"));
        assert!(chrom_eq_filter_matches(&col("chrom").eq(lit("1")), "chr1"));
        assert!(chrom_eq_filter_matches(&lit("22").eq(col("chrom")), "22"));
        assert!(!chrom_eq_filter_matches(&col("chrom").eq(lit("2")), "1"));
        assert!(!chrom_eq_filter_matches(&col("chrom").eq(lit("chr1")), "1"));
        assert!(!chrom_eq_filter_matches(
            &col("chrom").not_eq(lit("1")),
            "1"
        ));
        assert!(!chrom_eq_filter_matches(&col("start").eq(lit(100)), "1"));
    }

    #[tokio::test]
    async fn stream_vcf_chunks_assembles_ordered_and_rejects_seq_gap() {
        let schema = crate::annotate_exec::vcf_chunk_schema();
        let z0 = zstd::bulk::compress(b"chr1\t10\t.\tA\tG\n", 1).unwrap();
        let z1 = zstd::bulk::compress(b"chr1\t20\t.\tC\tT\n", 1).unwrap();
        let z2 = zstd::bulk::compress(b"chr1\t30\t.\tG\tA\n", 1).unwrap();

        // Deliver partition 1 BEFORE partition 0 to test deterministic re-ordering
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![1u32])),
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(BinaryArray::from(vec![z2.as_slice()])),
                Arc::new(UInt64Array::from(vec![1u64])),
            ],
        )
        .unwrap();
        let b0 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 0u32])),
                Arc::new(UInt32Array::from(vec![0u32, 1u32])),
                Arc::new(BinaryArray::from(vec![z0.as_slice(), z1.as_slice()])),
                Arc::new(UInt64Array::from(vec![1u64, 1u64])),
            ],
        )
        .unwrap();

        // Uncompressed VCF assembly
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Ok(b1.clone()), Ok(b0.clone())]),
        ));
        let mut plain_out = Vec::new();
        let stats = stream_vcf_chunks_to_writer(stream, &mut plain_out, false)
            .await
            .unwrap();
        assert_eq!(stats.total_rows, 3);
        assert_eq!(
            plain_out,
            b"chr1\t10\t.\tA\tG\nchr1\t20\t.\tC\tT\nchr1\t30\t.\tG\tA\n"
        );
        assert!(stats.body_sha256.is_some());

        // RFC 8878 zstd passthrough assembly
        let stream_zst = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Ok(b1), Ok(b0)]),
        ));
        let mut zst_out = Vec::new();
        let stats_zst = stream_vcf_chunks_to_writer(stream_zst, &mut zst_out, true)
            .await
            .unwrap();
        assert_eq!(stats_zst.total_rows, 3);
        let decoded = zstd::stream::decode_all(std::io::Cursor::new(zst_out)).unwrap();
        assert_eq!(decoded, plain_out);

        // Missing chunk_seq (starts at 1 instead of 0) must fail
        let bad = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(UInt32Array::from(vec![1u32])),
                Arc::new(BinaryArray::from(vec![z0.as_slice()])),
                Arc::new(UInt64Array::from(vec![1u64])),
            ],
        )
        .unwrap();
        let bad_stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Ok(bad)]),
        ));
        let mut sink = Vec::new();
        let err = stream_vcf_chunks_to_writer(bad_stream, &mut sink, false)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Out-of-order or missing VCF chunk")
        );
    }

    /// One stream batch holding `frames` as consecutive chunks of partition 0.
    fn vcf_chunk_stream(
        frames: &[Vec<u8>],
    ) -> datafusion::physical_plan::SendableRecordBatchStream {
        let schema = crate::annotate_exec::vcf_chunk_schema();
        let n = frames.len();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(UInt32Array::from(vec![0u32; n])),
                Arc::new(UInt32Array::from_iter_values(0..n as u32)),
                Arc::new(BinaryArray::from_iter_values(frames)),
                Arc::new(UInt64Array::from(vec![1u64; n])),
            ],
        )
        .unwrap();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(batch)]),
        ))
    }

    #[tokio::test]
    async fn plain_vcf_assembly_keeps_order_and_hash_over_many_chunks() {
        use sha2::{Digest, Sha256};

        let lines: Vec<String> = (0..500).map(|i| format!("chr1\t{i}\t.\tA\tG\n")).collect();
        let expected = lines.concat();
        let frames: Vec<Vec<u8>> = lines
            .iter()
            .map(|l| zstd::bulk::compress(l.as_bytes(), 1).unwrap())
            .collect();

        let mut out = Vec::new();
        let stats = stream_vcf_chunks_to_writer(vcf_chunk_stream(&frames), &mut out, false)
            .await
            .unwrap();

        assert_eq!(out, expected.as_bytes());
        assert_eq!(stats.body_bytes, expected.len() as u64);
        assert_eq!(
            stats.body_sha256,
            Some(hex::encode(Sha256::digest(expected.as_bytes())))
        );
    }

    #[tokio::test]
    async fn plain_vcf_assembly_reports_a_corrupt_chunk() {
        let good = zstd::bulk::compress(b"chr1\t1\t.\tA\tG\n", 1).unwrap();
        let mut frames = vec![good; 20];
        frames[10] = b"not zstd".to_vec();

        let err = stream_vcf_chunks_to_writer(vcf_chunk_stream(&frames), &mut Vec::new(), false)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("zstd decode failed"), "{err}");
    }

    #[tokio::test]
    async fn plain_vcf_assembly_stops_when_the_writer_fails() {
        struct FullDisk;
        impl std::io::Write for FullDisk {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("disk full"))
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // Many more chunks than the queues hold, so a stuck stage would hang.
        let frames = vec![zstd::bulk::compress(b"chr1\t1\t.\tA\tG\n", 1).unwrap(); 200];

        let err = stream_vcf_chunks_to_writer(vcf_chunk_stream(&frames), &mut FullDisk, false)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("disk full"), "{err}");
    }

    #[tokio::test]
    async fn collect_variation_chunks_splices_ordered_and_rejects_seq_gap() {
        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("tier", DataType::Int8, false),
            Field::new("start", DataType::UInt32, false),
            Field::new("allele_string", DataType::Utf8, false),
            Field::new("failed", DataType::Boolean, false),
        ]));

        let make_shard = |name: &str, tier: i8, starts: Vec<u32>| -> Vec<u8> {
            let p = dir.path().join(name);
            let mut w = VariationParquetShardWriter::create(&p, Arc::clone(&schema)).unwrap();
            let n = starts.len();
            let b = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int8Array::from(vec![tier; n])),
                    Arc::new(UInt32Array::from(starts)),
                    Arc::new(StringArray::from(vec!["A/G"; n])),
                    Arc::new(BooleanArray::from(vec![false; n])),
                ],
            )
            .unwrap();
            w.write(&b).unwrap();
            w.finish().unwrap();
            std::fs::read(&p).unwrap()
        };

        let p0_t0 = make_shard("p0_t0.parquet", 0, vec![10, 20]);
        let p1_t0 = make_shard("p1_t0.parquet", 0, vec![30]);
        let p0_t1 = make_shard("p0_t1.parquet", 1, vec![15, 25]);

        let chunk_schema = parquet_chunk_schema();
        // Deliver out of order across (tier, part_idx) and split p0_t0 across two seq chunks
        let split_at = p0_t0.len() / 2;
        let batch = RecordBatch::try_new(
            Arc::clone(&chunk_schema),
            vec![
                Arc::new(UInt32Array::from(vec![0u32, 1u32, 0u32, 0u32])),
                Arc::new(Int8Array::from(vec![1i8, 0i8, 0i8, 0i8])),
                Arc::new(UInt32Array::from(vec![0u32, 0u32, 0u32, 1u32])),
                Arc::new(UInt32Array::from(vec![2u32, 1u32, 2u32, 0u32])),
                Arc::new(BinaryArray::from(vec![
                    p0_t1.as_slice(),
                    p1_t0.as_slice(),
                    &p0_t0[..split_at],
                    &p0_t0[split_at..],
                ])),
            ],
        )
        .unwrap();

        let out_path = dir.path().join("chr22.parquet");
        let stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&chunk_schema),
            futures::stream::iter(vec![Ok(batch)]),
        ));
        let (rows, _) = collect_parquet_chunks(
            stream,
            &out_path,
            &datafusion_bio_function_vep::parquet_cache::write::variation_writer_properties(
                &schema,
            ),
            |_| Ok(()),
        )
        .await
        .unwrap();
        assert_eq!(rows, 5);

        // Verify PageIndex present and exact (tier, start) order: (0,10), (0,20), (0,30), (1,15), (1,25)
        let f = File::open(&out_path).unwrap();
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&f)
            .unwrap();
        assert!(meta.column_index().is_some());
        assert!(meta.offset_index().is_some());

        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&out_path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let mut got: Vec<(i8, u32)> = Vec::new();
        for b in reader {
            let b = b.unwrap();
            let t = b.column(0).as_any().downcast_ref::<Int8Array>().unwrap();
            let s = b.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
            for r in 0..b.num_rows() {
                got.push((t.value(r), s.value(r)));
            }
        }
        assert_eq!(got, vec![(0, 10), (0, 20), (0, 30), (1, 15), (1, 25)]);

        // Gap in seq must fail
        let bad = RecordBatch::try_new(
            Arc::clone(&chunk_schema),
            vec![
                Arc::new(UInt32Array::from(vec![0u32])),
                Arc::new(Int8Array::from(vec![0i8])),
                Arc::new(UInt32Array::from(vec![2u32])),
                Arc::new(UInt32Array::from(vec![1u32])),
                Arc::new(BinaryArray::from(vec![p1_t0.as_slice()])),
            ],
        )
        .unwrap();
        let bad_stream = Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&chunk_schema),
            futures::stream::iter(vec![Ok(bad)]),
        ));
        let err = collect_parquet_chunks(
            bad_stream,
            &dir.path().join("bad.parquet"),
            &datafusion_bio_function_vep::parquet_cache::write::variation_writer_properties(
                &schema,
            ),
            |_| Ok(()),
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("Out-of-order or missing Parquet chunk")
        );
    }

    #[test]
    fn max_af_from_pairs_parses_comma_separated_multi_allelic() {
        use crate::cache_build::max_af_from_pairs;

        assert!((max_af_from_pairs("A:0.45,G:0.001") - 0.45).abs() < 1e-12);
        assert!((max_af_from_pairs("A:0.001, G:0.025, T:0.003") - 0.025).abs() < 1e-12);
        assert!((max_af_from_pairs("0.12") - 0.12).abs() < 1e-12);
        assert_eq!(max_af_from_pairs("A:NaN,G:inf"), 0.0);
        assert_eq!(max_af_from_pairs(""), 0.0);
    }

    #[test]
    fn warm_cursor_matches_binary_search_across_batches_gaps_and_out_of_order() {
        use crate::variation_build_exec::warm_cursor_contains;

        // Strictly increasing warm set with both dense clusters and huge centromere-like gaps
        let mut warm: Vec<i64> = Vec::new();
        for i in 0..500 {
            warm.push(100 + i * 2);
        }
        for i in 0..500 {
            warm.push(10_000_000 + i * 3);
        }
        warm.push(50_000_000);

        // Deterministic sequence covering: deep start, adjacent hits/misses, duplicates,
        // huge forward jumps, out-of-order regressions, and past-the-end positions.
        let batches: Vec<Vec<i64>> = vec![
            vec![10_000_000, 10_000_001, 10_000_003, 10_000_003, 10_000_150],
            vec![10_001_497, 50_000_000, 50_000_001, 99, 100, 102, 500],
            vec![1098, 1099, 1100, 10_000_000, 50_000_000, 100, 10_000_006],
        ];

        let mut cursor = 0usize;
        let mut prev_pos: Option<i64> = None;
        for batch in &batches {
            for &pos in batch {
                let got = warm_cursor_contains(&warm, pos, &mut cursor, &mut prev_pos);
                let expected = warm.binary_search(&pos).is_ok();
                assert_eq!(got, expected, "mismatch at pos={pos}");
            }
        }

        // Empty warm set
        let mut c2 = 0usize;
        let mut p2 = None;
        assert!(!warm_cursor_contains(&[], 123, &mut c2, &mut p2));
    }
}
