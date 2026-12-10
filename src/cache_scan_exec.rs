//! Distributed `ExecutionPlan` for intra-chromosome parallel Ensembl raw cache
//! scanning on top of `datafusion-distributed`.
//!
//! Directly reuses `datafusion-bio-format-ensembl-cache`'s `EnsemblCacheTableProvider`
//! and its built-in intra-chromosome partitioners (`bgzf_partitions` for `variation`,
//! `assign_files_ordered` / `assign_files_balanced` over 1 Mb Storable files for
//! `transcript`, `exon`, `regulatory`, `motif`, `translation`), fanning out
//! partitions `0..total_partitions` of a SINGLE chromosome across remote Arrow
//! Flight workers.

use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, col, lit};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_bio_format_ensembl_cache::{
    CacheSourceType, EnsemblCacheOptions, EnsemblCacheTableProvider, EnsemblEntityKind,
};
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedTaskContext,
    ScaleUpLeafNodeEvent, ScaleUpLeafNodeEventResponse,
};
use datafusion_proto::protobuf::proto_error;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Formatter};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnsemblScanConfig {
    pub raw_cache_root: String,
    pub entity_kind: String,
    pub cache_source_type: String,
    pub chrom_filter: Option<String>,
    pub desired_tasks: usize,
    pub partitions_per_task: usize,
    pub total_partitions: usize,
    pub projection: Option<Vec<usize>>,
    pub preserve_sort_order: bool,
}

pub fn parse_entity_kind(s: &str) -> Result<EnsemblEntityKind> {
    match s.to_ascii_lowercase().as_str() {
        "variation" => Ok(EnsemblEntityKind::Variation),
        "transcript" => Ok(EnsemblEntityKind::Transcript),
        "exon" => Ok(EnsemblEntityKind::Exon),
        "translation" => Ok(EnsemblEntityKind::Translation),
        "regulatory" => Ok(EnsemblEntityKind::RegulatoryFeature),
        "motif" => Ok(EnsemblEntityKind::MotifFeature),
        other => Err(DataFusionError::Plan(format!(
            "Unsupported Ensembl entity kind '{other}'"
        ))),
    }
}

pub fn parse_cache_source_type(s: &str) -> Result<CacheSourceType> {
    match s.to_ascii_lowercase().as_str() {
        "ensembl" => Ok(CacheSourceType::Ensembl),
        "refseq" => Ok(CacheSourceType::RefSeq),
        "merged" => Ok(CacheSourceType::Merged),
        other => Err(DataFusionError::Plan(format!(
            "Unsupported cache source type '{other}'"
        ))),
    }
}

pub fn build_local_ensembl_provider(
    cfg: &EnsemblScanConfig,
) -> Result<Arc<dyn TableProvider>> {
    let kind = parse_entity_kind(&cfg.entity_kind)?;
    let source_type = parse_cache_source_type(&cfg.cache_source_type)?;
    let mut opts = EnsemblCacheOptions::new(&cfg.raw_cache_root)
        .with_cache_source_type(source_type);
    opts.target_partitions = Some(cfg.total_partitions.max(1));
    opts.preserve_sort_order = Some(cfg.preserve_sort_order);
    // Allow full intra-chromosome parallelism across the cluster by setting
    // max_storable_partitions >= total_partitions so `EnsemblCacheTableProvider`
    // creates all `total_partitions` slots (each worker only executes its own
    // `partitions_per_task` subset concurrently!).
    opts.max_storable_partitions = Some(cfg.total_partitions.max(4));
    EnsemblCacheTableProvider::for_entity(kind, opts)
        .map_err(|e| DataFusionError::Execution(format!("EnsemblCacheTableProvider failed: {e}")))
}

/// Custom distributed leaf `ExecutionPlan` wrapping `EnsemblCacheTableProvider`.
#[derive(Debug, Clone)]
pub struct EnsemblCacheScanExec {
    pub config: EnsemblScanConfig,
    schema: SchemaRef,
    plan_properties: Arc<PlanProperties>,
}

impl EnsemblCacheScanExec {
    pub fn new(config: EnsemblScanConfig, schema: SchemaRef) -> Self {
        let local_parts = config.partitions_per_task.max(1);
        // Mirror `EnsemblCacheExec`: when `preserve_sort_order` is enabled on a
        // single chromosome, each partition scans consecutive genomic chunks in
        // monotonic `(start ASC)` order, letting DataFusion elide full-table
        // `SortExec` and stream directly into `SortPreservingMergeExec`.
        let eq_props = if config.preserve_sort_order && config.chrom_filter.is_some() {
            if let Ok(si) = schema.index_of("start") {
                let sort_exprs = vec![
                    PhysicalSortExpr::new_default(Arc::new(Column::new("start", si))).asc(),
                ];
                EquivalenceProperties::new_with_orderings(Arc::clone(&schema), [sort_exprs])
            } else {
                EquivalenceProperties::new(Arc::clone(&schema))
            }
        } else {
            EquivalenceProperties::new(Arc::clone(&schema))
        };
        let plan_properties = Arc::new(PlanProperties::new(
            eq_props,
            Partitioning::UnknownPartitioning(local_parts),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            config,
            schema,
            plan_properties,
        }
    }

    pub fn encode_payload(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(&self.config)
            .map_err(|e| proto_error(format!("Failed to serialize EnsemblCacheScanExec: {e}")))
    }

    pub fn decode_payload(buf: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
        let config: EnsemblScanConfig = serde_json::from_slice(buf)
            .map_err(|e| proto_error(format!("Failed to deserialize EnsemblCacheScanExec: {e}")))?;
        let provider = build_local_ensembl_provider(&config)?;
        let full_schema = provider.schema();
        let schema = match config.projection.as_ref() {
            Some(proj) => Arc::new(full_schema.project(proj)?),
            None => full_schema,
        };
        Ok(Arc::new(Self::new(config, schema)))
    }
}

impl DisplayAs for EnsemblCacheScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "EnsemblCacheScanExec(entity={}, chrom={:?}, total_partitions={}, tasks={}, partitions_per_task={})",
            self.config.entity_kind,
            self.config.chrom_filter,
            self.config.total_partitions,
            self.config.desired_tasks,
            self.config.partitions_per_task
        )
    }
}

impl ExecutionPlan for EnsemblCacheScanExec {
    fn name(&self) -> &str {
        "EnsemblCacheScanExec"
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
        let dist_ctx = DistributedTaskContext::from_ctx(&context);
        let global_part = dist_ctx.task_index * self.config.partitions_per_task.max(1) + partition;
        let cfg = self.config.clone();
        let out_schema = Arc::clone(&self.schema);

        let stream = futures::stream::once(async move {
            let result: Result<SendableRecordBatchStream> = async {
                let provider = build_local_ensembl_provider(&cfg)?;
                let local_session_cfg =
                    SessionConfig::new().with_target_partitions(cfg.total_partitions.max(1));
                let local_ctx = SessionContext::new_with_config(local_session_cfg);
                let state = local_ctx.state();

                let filters: Vec<Expr> = match cfg.chrom_filter.as_deref() {
                    Some(ch) => {
                        let source_chrom = ch.strip_prefix("chr").unwrap_or(ch);
                        vec![col("chrom").eq(lit(source_chrom))]
                    }
                    None => vec![],
                };

                let scanned_plan = provider
                    .scan(&state, cfg.projection.as_ref(), &filters, None)
                    .await?;
                let inner_plan: Arc<dyn ExecutionPlan> =
                    if scanned_plan.name() == "SortPreservingMergeExec"
                        && scanned_plan.children().len() == 1
                    {
                        Arc::clone(scanned_plan.children()[0])
                    } else {
                        scanned_plan
                    };
                let actual_parts = inner_plan.properties().partitioning.partition_count();
                if global_part >= actual_parts {
                    return Ok(Box::pin(RecordBatchStreamAdapter::new(
                        Arc::clone(&out_schema),
                        futures::stream::empty(),
                    )) as SendableRecordBatchStream);
                }
                inner_plan.execute(global_part, local_ctx.task_ctx())
            }
            .await;

            match result {
                Ok(inner_stream) => inner_stream,
                Err(e) => Box::pin(RecordBatchStreamAdapter::new(
                    Arc::clone(&out_schema),
                    futures::stream::once(async move { Err(e) }),
                )) as SendableRecordBatchStream,
            }
        })
        .flatten();

        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), stream)))
    }
}

/// `TableProvider` exposing `EnsemblCacheScanExec` to a `datafusion-distributed`
/// `SessionContext`, so standard SQL (`build_export_query`, `SELECT DISTINCT start`,
/// etc.) executes distributed across all cluster workers over Arrow Flight!
#[derive(Debug)]
pub struct DistributedEnsemblTableProvider {
    config: EnsemblScanConfig,
    schema: SchemaRef,
}

impl DistributedEnsemblTableProvider {
    pub fn try_new(config: EnsemblScanConfig) -> Result<Self> {
        let provider = build_local_ensembl_provider(&config)?;
        let schema = provider.schema();
        Ok(Self { config, schema })
    }
}

#[async_trait]
impl TableProvider for DistributedEnsemblTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        // When `chrom_filter` is already pinned on the provider, any `chrom = '...'`
        // predicate is already satisfied exactly by the underlying Ensembl scan.
        Ok(filters
            .iter()
            .map(|f| {
                if self.config.chrom_filter.is_some()
                    && matches!(f, Expr::BinaryExpr(be) if matches!(be.op, datafusion::logical_expr::Operator::Eq) && matches!(be.left.as_ref(), Expr::Column(c) if c.name == "chrom"))
                {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut cfg = self.config.clone();
        cfg.projection = projection.cloned();
        let proj_schema = match projection {
            Some(idx) => Arc::new(self.schema.project(idx)?),
            None => Arc::clone(&self.schema),
        };
        Ok(Arc::new(EnsemblCacheScanExec::new(cfg, proj_schema)))
    }
}

pub fn ensembl_scan_desired_task_count_handler(
    ev: DesiredTaskCountEvent,
) -> Option<Result<DesiredTaskCountEventResponse>> {
    let exec = ev.plan.downcast_ref::<EnsemblCacheScanExec>()?;
    let desired = exec.config.desired_tasks.max(1);
    let nz = std::num::NonZeroUsize::new(desired)?;
    Some(Ok(DesiredTaskCountEventResponse::exact(nz, desired as f64)))
}

pub fn ensembl_scan_scale_up_leaf_node_handler(
    ev: ScaleUpLeafNodeEvent,
) -> Option<Result<ScaleUpLeafNodeEventResponse>> {
    let exec = ev.plan.downcast_ref::<EnsemblCacheScanExec>()?;
    let mut cfg = exec.config.clone();
    cfg.desired_tasks = ev.task_count.max(1);
    cfg.total_partitions = cfg.desired_tasks * cfg.partitions_per_task.max(1);
    Some(Ok(ScaleUpLeafNodeEventResponse::new(Arc::new(
        EnsemblCacheScanExec::new(cfg, exec.schema()),
    ))))
}
