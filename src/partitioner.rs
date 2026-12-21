//! Balanced intra-chromosome genomic partitioner reusing
//! `datafusion-bio-format-vcf::storage::estimate_sizes_from_tbi` and
//! `datafusion-bio-format-core::partition_balancer::balance_partitions`.

use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_core::genomic_filter::GenomicRegion;
use datafusion_bio_format_core::index_utils::{IndexFormat, discover_vcf_index};
use datafusion_bio_format_core::metadata::{VCF_CONTIGS_INDEXED_KEY, VCF_CONTIGS_KEY};
use datafusion_bio_format_core::partition_balancer::{
    PartitionAssignment, RegionSizeEstimate, balance_partitions,
};
use datafusion_bio_format_vcf::storage::estimate_sizes_from_tbi;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_function_vep::cache::manifest::{
    CHROM_MANIFEST_FILE, ChromManifest, canonical_chrom_label,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;

/// Default per-(1000 exons / Mb) cost weight applied to multi-chromosome `.tbi`
/// byte estimates (`weight = est_bytes * (1 + beta * exons_k_per_mb)`).
/// Calibrated on whole-genome HG002 per-chromosome annotation timings; override
/// with `VEPYR_EXON_COST_WEIGHT` (`0` disables cost weighting).
const DEFAULT_EXON_COST_WEIGHT: f64 = 0.10;

/// Fallback exon-to-transcript row ratio used only if `exon/chrom_manifest.json`
/// is absent while `transcript/chrom_manifest.json` exists.
const FALLBACK_EXONS_PER_TRANSCRIPT: f64 = 9.0;

/// Serializable 1-based closed genomic interval (`None` = open bound).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegionRange {
    pub chrom: String,
    pub start: Option<i64>,
    pub end: Option<i64>,
}

/// One globally ordered, byte-balanced partition assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BalancedPartitionSpec {
    pub partition_idx: u32,
    pub regions: Vec<RegionRange>,
    pub estimated_bytes: u64,
}

/// Most partitions a run may use, to keep the coordinator's open file
/// descriptors and spool buffers bounded.
pub const MAX_PARTITIONS: usize = 512;

/// Default partition count: two per concurrent stream in the cluster.
///
/// Every partition that touches a chromosome loads that chromosome's context
/// again, so many small partitions waste work. One per stream would avoid most
/// of that but leaves no room to even out slow regions.
pub fn default_partition_count(num_workers: usize, partitions_per_task: usize) -> usize {
    (2 * num_workers.max(1) * partitions_per_task.max(1)).min(MAX_PARTITIONS)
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
    plan_balanced_vcf_partitions_with_cache(vcf_path, target_partitions, chrom_filter, None)
}

/// Like [`plan_balanced_vcf_partitions`], and for multi-chromosome runs scales
/// per-contig `.tbi` byte estimates by exon density from `exon/chrom_manifest.json`
/// (a single tiny JSON manifest read; zero Parquet I/O) so gene-dense chromosomes
/// such as `chr1`, `chr11`, `chr12`, `chr17`, and `chr19` receive proportionally
/// smaller byte slices than gene-poor chromosomes (`chr4`, `chr13`, `chr18`).
/// Falls back transparently to raw `.tbi` bytes when the manifest is unavailable.
pub fn plan_balanced_vcf_partitions_with_cache(
    vcf_path: &str,
    target_partitions: usize,
    chrom_filter: Option<&[String]>,
    cache_dir: Option<&str>,
) -> Result<Vec<BalancedPartitionSpec>> {
    let provider = VcfTableProvider::new(
        vcf_path.to_string(),
        Some(vec![]),
        Some(vec![]),
        None,
        false,
    )?;
    let schema = provider.schema();

    let (index_path, fmt) = discover_vcf_index(vcf_path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "Distributed intra-chromosome partitioning requires a tabix index (.tbi) for '{vcf_path}'"
        ))
    })?;
    if fmt != IndexFormat::TBI {
        return Err(DataFusionError::Plan(format!(
            "Unsupported VCF index '{index_path}' ({fmt:?}); distributed annotation requires a \
             tabix (.tbi) index — create one with `tabix -p vcf {vcf_path}`"
        )));
    }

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

    // Preserve tabix/CSI index contig order (= actual VCF file record order),
    // matching `VcfTableProvider` and sequential VEP output even if `##contig`
    // header declarations appear in a different order.
    let mut ordered_contigs: Vec<String> = indexed_contigs;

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

    let mut estimates =
        estimate_sizes_from_tbi(&index_path, &full_regions, &contig_names, &contig_lengths);

    if estimates.len() > 1 {
        let exon_beta = resolve_env_weight("VEPYR_EXON_COST_WEIGHT", DEFAULT_EXON_COST_WEIGHT, 2.0);
        if exon_beta > 0.0
            && let Some(exon_rows) =
                cache_dir.and_then(|dir| load_manifest_exon_rows(Path::new(dir)))
        {
            apply_contig_cost_weights(&mut estimates, &exon_rows, exon_beta);
        }
    }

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

fn resolve_env_weight(name: &str, default: f64, max: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .map(|v| v.clamp(0.0, max))
        .unwrap_or(default)
}

fn read_manifest_if_present(entity_dir: &Path, entity_name: &str) -> Option<ChromManifest> {
    let manifest_path = entity_dir.join(CHROM_MANIFEST_FILE);
    if !manifest_path.exists() {
        return None;
    }
    match ChromManifest::read_from_entity_dir(entity_dir) {
        Ok(manifest) if !manifest.entries.is_empty() => Some(manifest),
        Ok(_) => None,
        Err(e) => {
            log::warn!(
                "Failed to read {entity_name} cache manifest '{}': {e}; falling back to unweighted or secondary cost estimate",
                manifest_path.display()
            );
            None
        }
    }
}

fn load_manifest_exon_rows(cache_dir: &Path) -> Option<HashMap<String, f64>> {
    if let Some(manifest) = read_manifest_if_present(&cache_dir.join("exon"), "exon") {
        return Some(
            manifest
                .entries
                .into_iter()
                .map(|e| (canonical_chrom_label(&e.chrom), e.rows as f64))
                .collect(),
        );
    }
    if let Some(manifest) = read_manifest_if_present(&cache_dir.join("transcript"), "transcript") {
        return Some(
            manifest
                .entries
                .into_iter()
                .map(|e| {
                    (
                        canonical_chrom_label(&e.chrom),
                        (e.rows as f64) * FALLBACK_EXONS_PER_TRANSCRIPT,
                    )
                })
                .collect(),
        );
    }
    None
}

fn apply_contig_cost_weights(
    estimates: &mut [RegionSizeEstimate],
    exon_rows: &HashMap<String, f64>,
    exon_beta: f64,
) {
    if estimates.len() <= 1 || exon_beta <= 0.0 || exon_rows.is_empty() {
        return;
    }

    for est in estimates.iter_mut() {
        if est.estimated_bytes == 0 {
            continue;
        }
        if let Some(clen) = est.contig_length
            && clen > 0
            && let Some(&rows) = exon_rows.get(&canonical_chrom_label(&est.region.chrom))
            && rows > 0.0
        {
            let exons_k_per_mb = (rows / 1_000.0) / (clen as f64 / 1_000_000.0);
            let mult = 1.0 + exon_beta * exons_k_per_mb;
            est.estimated_bytes = ((est.estimated_bytes as f64) * mult).round().max(1.0) as u64;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_partition_count_is_two_per_stream_within_the_cli_limit() {
        assert_eq!(default_partition_count(1, 2), 4);
        assert_eq!(default_partition_count(4, 2), 16);
        assert_eq!(default_partition_count(8, 2), 32);
        assert_eq!(default_partition_count(0, 0), 2);
        assert_eq!(default_partition_count(1000, 4), MAX_PARTITIONS);
    }

    fn make_est(chrom: &str, bytes: u64, clen: u64) -> RegionSizeEstimate {
        RegionSizeEstimate {
            region: GenomicRegion {
                chrom: chrom.to_string(),
                start: None,
                end: None,
                unmapped_tail: false,
            },
            estimated_bytes: bytes,
            contig_length: Some(clen),
            unmapped_count: 0,
            nonempty_bin_positions: Vec::new(),
            leaf_bin_span: 0,
        }
    }

    #[test]
    fn exon_density_weighting_boosts_gene_dense_contigs_proportionally() {
        let mut ests = vec![
            make_est("chr13", 10_000_000, 114_364_328),
            make_est("chr19", 10_000_000, 58_617_616),
        ];
        let exon_rows = HashMap::from([
            ("chr13".to_string(), 142_500.0), // ~1.25 k exons/Mb
            ("chr19".to_string(), 359_800.0), // ~6.14 k exons/Mb
        ]);
        apply_contig_cost_weights(&mut ests, &exon_rows, DEFAULT_EXON_COST_WEIGHT);
        // chr13: ~1.125x, chr19: ~1.614x -> chr19/chr13 ~1.43x
        assert!(ests[0].estimated_bytes > 11_200_000 && ests[0].estimated_bytes < 11_300_000);
        assert!(ests[1].estimated_bytes > 16_050_000 && ests[1].estimated_bytes < 16_250_000);
    }

    #[test]
    fn exon_density_weighting_is_noop_for_single_contig_or_zero_beta() {
        let exon_rows = HashMap::from([("chr1".to_string(), 744_900.0)]);
        let mut single = vec![make_est("chr1", 12_000_000, 248_956_422)];
        apply_contig_cost_weights(&mut single, &exon_rows, DEFAULT_EXON_COST_WEIGHT);
        assert_eq!(single[0].estimated_bytes, 12_000_000);

        let mut pair = vec![
            make_est("chr1", 12_000_000, 248_956_422),
            make_est("chr2", 12_000_000, 242_193_529),
        ];
        apply_contig_cost_weights(&mut pair, &exon_rows, 0.0);
        assert_eq!(pair[0].estimated_bytes, 12_000_000);
        assert_eq!(pair[1].estimated_bytes, 12_000_000);
    }

    #[test]
    fn load_manifest_exon_rows_prefers_exon_and_falls_back_to_transcript() {
        use datafusion_bio_function_vep::cache::manifest::ChromDatasetEntry;

        let tmp = tempfile::tempdir().unwrap();
        assert!(load_manifest_exon_rows(tmp.path()).is_none());

        // Fallback to transcript/chrom_manifest.json when exon manifest is absent
        let tx_dir = tmp.path().join("transcript");
        std::fs::create_dir_all(&tx_dir).unwrap();
        let tx_manifest = ChromManifest::new(vec![ChromDatasetEntry {
            chrom: "19".to_string(),
            dataset: "chr19.parquet".to_string(),
            rows: 40_000,
        }]);
        tx_manifest.write_to_entity_dir(&tx_dir).unwrap();
        let rows = load_manifest_exon_rows(tmp.path()).unwrap();
        assert_eq!(
            rows.get("chr19").copied(),
            Some(40_000.0 * FALLBACK_EXONS_PER_TRANSCRIPT)
        );

        // Once exon/chrom_manifest.json exists, it takes precedence
        let ex_dir = tmp.path().join("exon");
        std::fs::create_dir_all(&ex_dir).unwrap();
        let ex_manifest = ChromManifest::new(vec![ChromDatasetEntry {
            chrom: "chr19".to_string(),
            dataset: "chr19.parquet".to_string(),
            rows: 359_800,
        }]);
        ex_manifest.write_to_entity_dir(&ex_dir).unwrap();
        let rows = load_manifest_exon_rows(tmp.path()).unwrap();
        assert_eq!(rows.get("chr19").copied(), Some(359_800.0));
    }
}
