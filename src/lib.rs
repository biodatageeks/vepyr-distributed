//! Distributed variant annotation and Ensembl cache construction for VEPYR
//! built on top of `datafusion-distributed` (Arrow Flight gRPC).

pub mod annotate_exec;
pub mod cache_build;
pub mod cache_scan_exec;
pub mod codec;
pub mod partitioner;
pub mod variation_build_exec;

use async_trait::async_trait;
use datafusion::common::DataFusionError;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedExt, SessionStateBuilderExt, Worker, WorkerQueryContext, WorkerResolver,
};
use std::sync::Arc;
use url::Url;

use crate::annotate_exec::{
    vep_annotate_desired_task_count_handler, vep_annotate_scale_up_leaf_node_handler,
};
use crate::cache_scan_exec::{
    ensembl_scan_desired_task_count_handler, ensembl_scan_scale_up_leaf_node_handler,
};
use crate::codec::VepDistributedCodec;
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
        .with_distributed_scale_up_leaf_node_handler(vep_annotate_scale_up_leaf_node_handler)
        .with_distributed_scale_up_leaf_node_handler(ensembl_scan_scale_up_leaf_node_handler)
        .with_distributed_scale_up_leaf_node_handler(variation_build_scale_up_leaf_node_handler)
        .build();
    Ok(SessionContext::from(state))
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
    use crate::annotate_exec::{VepAnnotateConfig, VepAnnotateExec};
    use crate::partitioner::{BalancedPartitionSpec, RegionRange};
    use crate::variation_build_exec::{
        VariationBuildConfig, VariationBuildMeta, VepVariationBuildExec, compress_warm_starts,
        decompress_warm_starts,
    };
    use std::collections::BTreeSet;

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
    fn warm_starts_delta_zstd_roundtrip() {
        let mut warm = BTreeSet::new();
        for p in [100i64, 101, 102, 50_000, 50_001, 248_956_422] {
            warm.insert(p);
        }
        let encoded = compress_warm_starts(&warm).unwrap();
        let decoded = decompress_warm_starts(&encoded).unwrap();
        assert_eq!(decoded.len(), warm.len());
        for p in warm {
            assert!(decoded.contains(&p));
        }
    }

    #[test]
    fn vep_annotate_exec_payload_roundtrip() {
        let cfg = VepAnnotateConfig {
            vcf_path: "/data/input/test.vcf.gz".to_string(),
            cache_dir: "/data/cache".to_string(),
            fasta_path: Some("/data/ref/ref.fa".to_string()),
            options_json: "{}".to_string(),
            local_workers: 2,
            desired_tasks: 4,
            partitions_per_task: 2,
        };
        let specs = vec![BalancedPartitionSpec {
            partition_idx: 0,
            regions: vec![RegionRange {
                chrom: "chr1".to_string(),
                start: Some(1),
                end: Some(10_000_000),
            }],
            estimated_bytes: 1_000_000,
        }];
        let exec = VepAnnotateExec::new(cfg, specs);
        let bytes = exec.encode_payload().unwrap();
        let decoded = VepAnnotateExec::decode_payload(&bytes).unwrap();
        assert_eq!(decoded.name(), "VepAnnotateExec");
    }

    #[test]
    fn vep_variation_build_exec_payload_roundtrip() {
        let mut warm = BTreeSet::new();
        warm.insert(12_345);
        warm.insert(67_890);
        let cfg = VariationBuildConfig {
            meta: VariationBuildMeta {
                raw_cache_root: "/data/raw".to_string(),
                cache_source_type: "merged".to_string(),
                chrom: "22".to_string(),
                desired_tasks: 4,
                partitions_per_task: 2,
                total_partitions: 8,
            },
            warm_starts_zstd: compress_warm_starts(&warm).unwrap(),
        };
        let exec = VepVariationBuildExec::new(cfg);
        let bytes = exec.encode_payload().unwrap();
        let decoded = VepVariationBuildExec::decode_payload(&bytes).unwrap();
        assert_eq!(decoded.name(), "VepVariationBuildExec");
    }
}
