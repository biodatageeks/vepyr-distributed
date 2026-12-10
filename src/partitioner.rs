//! Balanced intra-chromosome genomic partitioner reusing
//! `datafusion-bio-format-vcf::storage::estimate_sizes_from_tbi` and
//! `datafusion-bio-format-core::partition_balancer::balance_partitions`.

use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_core::genomic_filter::GenomicRegion;
use datafusion_bio_format_core::index_utils::discover_vcf_index;
use datafusion_bio_format_core::metadata::{VCF_CONTIGS_INDEXED_KEY, VCF_CONTIGS_KEY};
use datafusion_bio_format_core::partition_balancer::{PartitionAssignment, balance_partitions};
use datafusion_bio_format_vcf::storage::estimate_sizes_from_tbi;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Serializable 1-based closed genomic interval (`None` = open bound).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionRange {
    pub chrom: String,
    pub start: Option<i64>,
    pub end: Option<i64>,
}

/// One globally ordered, byte-balanced partition assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalancedPartitionSpec {
    pub partition_idx: u32,
    pub regions: Vec<RegionRange>,
    pub estimated_bytes: u64,
}

/// Extract ordered contig names and contig lengths from a VCF header, then
/// split the requested chromosomes (or all indexed contigs) into
/// `target_partitions` byte-balanced intra-chromosome genomic partitions using
/// the tabix (`.tbi`) index and `balance_partitions`.
pub fn plan_balanced_vcf_partitions(
    vcf_path: &str,
    target_partitions: usize,
    chrom_filter: Option<&[String]>,
) -> Result<Vec<BalancedPartitionSpec>> {
    let provider = VcfTableProvider::new(
        vcf_path.to_string(),
        Some(vec![]),
        Some(vec![]),
        None,
        false,
    )?;
    let schema = provider.schema();

    let (index_path, _fmt) = discover_vcf_index(vcf_path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Distributed intra-chromosome partitioning requires a tabix/CSI index (.tbi/.csi) for '{vcf_path}'"
        ))
    })?;

    let mut contig_names: Vec<String> = Vec::new();
    let mut contig_lengths: Vec<u64> = Vec::new();

    if let Some(raw) = schema.metadata().get(VCF_CONTIGS_KEY) {
        let entries: Vec<Value> = serde_json::from_str(raw).map_err(|e| {
            DataFusionError::Plan(format!("Failed to parse {VCF_CONTIGS_KEY} metadata: {e}"))
        })?;
        for entry in entries {
            if let Some(id) = entry.get("id").and_then(Value::as_str) {
                let len = entry.get("length").and_then(Value::as_u64).unwrap_or(0);
                contig_names.push(id.to_string());
                contig_lengths.push(len);
            }
        }
    }

    let indexed_contigs: Vec<String> = match schema.metadata().get(VCF_CONTIGS_INDEXED_KEY) {
        Some(raw) => serde_json::from_str(raw).map_err(|e| {
            DataFusionError::Plan(format!(
                "Failed to parse {VCF_CONTIGS_INDEXED_KEY} metadata: {e}"
            ))
        })?,
        None => contig_names.clone(),
    };

    // Preserve VCF header order for indexed contigs so output order matches VEP.
    let mut ordered_contigs: Vec<String> = contig_names
        .iter()
        .filter(|c| indexed_contigs.contains(c))
        .cloned()
        .collect();
    for c in &indexed_contigs {
        if !ordered_contigs.contains(c) {
            ordered_contigs.push(c.clone());
        }
    }

    if let Some(filter) = chrom_filter {
        ordered_contigs.retain(|c| {
            let norm = c.strip_prefix("chr").unwrap_or(c);
            filter
                .iter()
                .any(|f| f == c || f.strip_prefix("chr").unwrap_or(f) == norm)
        });
    }

    if ordered_contigs.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "No indexed contigs matched in '{vcf_path}'"
        )));
    }

    let full_regions: Vec<GenomicRegion> = ordered_contigs
        .iter()
        .map(|chrom| GenomicRegion {
            chrom: chrom.clone(),
            start: None,
            end: None,
            unmapped_tail: false,
        })
        .collect();

    let estimates =
        estimate_sizes_from_tbi(&index_path, &full_regions, &contig_names, &contig_lengths);

    let assignments: Vec<PartitionAssignment> =
        balance_partitions(estimates, target_partitions.max(1));

    let specs = assignments
        .into_iter()
        .enumerate()
        .map(|(idx, pa)| BalancedPartitionSpec {
            partition_idx: idx as u32,
            regions: pa
                .regions
                .into_iter()
                .filter(|r| !r.unmapped_tail)
                .map(|r| RegionRange {
                    chrom: r.chrom,
                    start: r.start.map(|v| v as i64),
                    end: r.end.map(|v| v as i64),
                })
                .collect(),
            estimated_bytes: pa.total_estimated_bytes,
        })
        .filter(|s| !s.regions.is_empty())
        .collect();

    Ok(specs)
}
