//! Distributed coordinator CLI for `vepyr-distributed`.
//!
//! Subcommands:
//! - `annotate`: Balanced intra-chromosome distributed variant annotation over Arrow Flight gRPC
//! - `build-cache`: Distributed intra-chromosome Ensembl cache building over Arrow Flight gRPC

use clap::{Parser, Subcommand};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_core::metadata::VCF_HEADER_RAW_LINES_KEY;
use datafusion_bio_format_vcf::VcfCompressionType;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_function_vep::vcf_sink::{
    AnnotateVcfConfig, ColocatedOptions, annotation_header_lines,
};
use datafusion_distributed::display_plan_ascii;
use serde_json::json;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use vepyr_distributed::annotate_exec::{
    BodyCodec, VepAnnotateConfig, VepAnnotateTableProvider, build_output_header,
    input_sample_names, stream_vcf_chunks_to_writer,
};
use vepyr_distributed::bgzf::{BGZF_EOF, BGZF_LEVEL, BgzfEncoder};
use vepyr_distributed::cache_build::build_distributed_cache;
use vepyr_distributed::partitioner::plan_balanced_vcf_partitions_with_cache;
use vepyr_distributed::{
    TempFileGuard, build_coordinator_context, ensure_plan_uses_workers,
    ensure_single_worker_allowed,
};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn parse_positive_usize(raw: &str) -> Result<usize, String> {
    let val: usize = raw
        .parse()
        .map_err(|e| format!("invalid integer '{raw}': {e}"))?;
    if val == 0 {
        return Err("value must be at least 1".to_string());
    }
    Ok(val)
}

/// Single source of truth for annotation options shared between worker
/// `options_json` and coordinator `AnnotateVcfConfig` (so CSQ header fields
/// can never drift from worker execution options).
/// Output file format, chosen from the `--out` extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    /// Uncompressed `.vcf`.
    Plain,
    /// `.zst`: workers' zstd frames concatenated as-is.
    Zstd,
    /// `.gz` or `.bgz`: workers' BGZF blocks concatenated as-is, readable by
    /// `bcftools` and indexable with `tabix`.
    Bgzf,
}

impl OutputFormat {
    fn from_path(path: &str) -> Result<Self, String> {
        if path.ends_with(".zst") {
            Ok(Self::Zstd)
        } else if path.ends_with(".gz") || path.ends_with(".bgz") {
            Ok(Self::Bgzf)
        } else if path.ends_with(".vcf") {
            Ok(Self::Plain)
        } else {
            Err(format!(
                "Unsupported output extension for '{path}'; expected .vcf, .vcf.zst, .vcf.gz, or .vcf.bgz"
            ))
        }
    }

    fn body_codec(self) -> BodyCodec {
        match self {
            Self::Plain | Self::Zstd => BodyCodec::Zstd,
            Self::Bgzf => BodyCodec::Bgzf,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Plain => "vcf",
            Self::Zstd => "zstd",
            Self::Bgzf => "bgzf",
        }
    }
}

#[derive(Debug, Clone)]
struct AnnotationProfile {
    everything: bool,
    hgvs: bool,
    extended_probes: bool,
    preserve_record_layout: bool,
    check_existing: bool,
    af: bool,
    af_1kg: bool,
    af_gnomade: bool,
    af_gnomadg: bool,
    max_af: bool,
    pubmed: bool,
}

impl AnnotationProfile {
    fn vep_everything() -> Self {
        Self {
            everything: true,
            hgvs: true,
            extended_probes: true,
            preserve_record_layout: true,
            check_existing: true,
            af: true,
            af_1kg: true,
            af_gnomade: true,
            af_gnomadg: true,
            max_af: true,
            pubmed: true,
        }
    }

    fn to_options_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&json!({
            "everything": self.everything,
            "hgvs": self.hgvs,
            "extended_probes": self.extended_probes,
            "preserve_record_layout": self.preserve_record_layout,
            "cache_format": "parquet",
            "check_existing": self.check_existing,
            "af": self.af,
            "af_1kg": self.af_1kg,
            "af_gnomade": self.af_gnomade,
            "af_gnomadg": self.af_gnomadg,
            "max_af": self.max_af,
            "pubmed": self.pubmed,
        }))
    }

    fn to_vcf_config(&self, fasta: &str) -> AnnotateVcfConfig {
        let mut cfg = AnnotateVcfConfig::default();
        cfg.everything = self.everything;
        cfg.hgvs = self.hgvs;
        cfg.extended_probes = self.extended_probes;
        cfg.reference_fasta_path = Some(fasta.to_string());
        cfg.preserve_record_layout = self.preserve_record_layout;
        cfg.colocated = ColocatedOptions {
            check_existing: self.check_existing,
            af: self.af,
            af_1kg: self.af_1kg,
            af_gnomade: self.af_gnomade,
            af_gnomadg: self.af_gnomadg,
            max_af: self.max_af,
            pubmed: self.pubmed,
        };
        cfg
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "vepyr-coord",
    about = "DataFusion Distributed coordinator for VEPYR"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run balanced intra-chromosome distributed variant annotation.
    Annotate {
        /// Comma-separated worker gRPC endpoints (e.g. http://10.186.0.11:9001,http://10.186.0.8:9001).
        #[arg(long, value_delimiter = ',')]
        workers: Vec<String>,
        /// Input indexed VCF (.vcf.gz with .tbi).
        #[arg(long)]
        vcf: String,
        /// Path to VEPYR Parquet cache directory (present at same path on workers).
        #[arg(long)]
        cache: String,
        /// Path to reference FASTA (present at same path on workers).
        #[arg(long)]
        fasta: String,
        /// Output annotated VCF path on coordinator: .vcf, .vcf.zst, or .vcf.gz / .vcf.bgz (BGZF).
        #[arg(long)]
        out: String,
        /// Total byte-balanced genomic partitions across the cluster (default: 2 * num_workers * partitions_per_task).
        #[arg(long)]
        partitions: Option<usize>,
        /// Local `workers` per remote worker node (must be >= 1).
        #[arg(long, default_value_t = 2, value_parser = parse_positive_usize)]
        local_workers: usize,
        /// Local concurrent partition streams per remote worker task
        /// (must be >= 1, and at least 2 when several workers are given).
        #[arg(long, default_value_t = 2, value_parser = parse_positive_usize)]
        partitions_per_task: usize,
        /// Optional comma-separated chromosome filter (e.g. chr1 or chr22).
        #[arg(long, value_delimiter = ',')]
        chrom: Option<Vec<String>>,
        /// Overwrite existing output file if present.
        #[arg(long)]
        overwrite: bool,
        /// Allow single-worker (`M = 1`) execution with a non-loopback worker URL,
        /// acknowledging that `datafusion-distributed` runs 1-task plans in-process
        /// on the coordinator instead of on the remote worker.
        #[arg(long)]
        allow_local_exec: bool,
        /// Print the DataFusion Distributed physical plan.
        #[arg(long)]
        show_plan: bool,
    },
    /// Run distributed intra-chromosome Ensembl cache build for an entity and chromosome.
    BuildCache {
        /// Comma-separated worker gRPC endpoints.
        #[arg(long, value_delimiter = ',')]
        workers: Vec<String>,
        /// Path to raw Ensembl VEP cache root (present at same path on workers).
        #[arg(long)]
        raw_cache: String,
        /// Output Parquet cache root on coordinator.
        #[arg(long)]
        out: String,
        /// Entity: variation | transcript | exon | regulatory | motif |
        /// translation_core | translation_sift | translation (both translation datasets).
        #[arg(long)]
        entity: String,
        /// Cache source type: merged | ensembl | refseq.
        #[arg(long, default_value = "merged")]
        source_type: String,
        /// Chromosome to build (e.g. 1 or 22).
        #[arg(long)]
        chrom: String,
        /// Local scan partitions per worker task (must be >= 1; automatically raised
        /// to 2 with a warning when several workers are given).
        #[arg(long, default_value_t = 2, value_parser = parse_positive_usize)]
        partitions_per_task: usize,
        /// Optional expected Ensembl cache release version to validate against info.txt/root name.
        #[arg(long)]
        cache_version: Option<String>,
        /// Overwrite existing output Parquet shard if present. Without it, `--entity
        /// translation` keeps a finished dataset and builds the missing one.
        #[arg(long)]
        overwrite: bool,
        /// Allow single-worker (`M = 1`) execution with a non-loopback worker URL,
        /// acknowledging that `datafusion-distributed` runs 1-task plans in-process
        /// on the coordinator (requiring worker-equivalent RAM and local raw cache).
        #[arg(long)]
        allow_local_exec: bool,
        /// Print the DataFusion Distributed physical plan.
        #[arg(long)]
        show_plan: bool,
    },
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = Cli::parse();

    enum Outcome {
        Completed(Result<(), Box<dyn std::error::Error>>),
        Interrupted,
    }

    // Run inside a nested scope so `run(cli)` is dropped (running `TempDirGuard`
    // and `TempFileGuard` cleanup) before `main` exits on SIGINT.
    let outcome = {
        tokio::select! {
            res = run(cli) => Outcome::Completed(res),
            sig = tokio::signal::ctrl_c() => {
                if let Err(e) = sig {
                    log::error!("Failed to listen for SIGINT: {e}");
                } else {
                    log::warn!("Interrupted by SIGINT; cleaning up temporary files");
                }
                Outcome::Interrupted
            }
        }
    };

    match outcome {
        Outcome::Completed(Ok(())) => std::process::ExitCode::SUCCESS,
        Outcome::Completed(Err(err)) => {
            eprintln!("Error: {err:?}");
            std::process::ExitCode::FAILURE
        }
        Outcome::Interrupted => std::process::ExitCode::from(130),
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.cmd {
        Command::Annotate {
            workers,
            vcf,
            cache,
            fasta,
            out,
            partitions,
            local_workers,
            partitions_per_task,
            chrom,
            overwrite,
            allow_local_exec,
            show_plan,
        } => {
            use vepyr_distributed::partitioner::{MAX_PARTITIONS, default_partition_count};

            ensure_single_worker_allowed(&workers, allow_local_exec)?;
            let output = OutputFormat::from_path(&out)?;
            let out_path = Path::new(&out);
            if out_path.exists() && !overwrite {
                return Err(format!(
                    "Output file '{out}' already exists and --overwrite is not set"
                )
                .into());
            }

            let t_total = Instant::now();
            let num_nodes = workers.len().max(1);
            let target_parts = partitions
                .unwrap_or_else(|| default_partition_count(num_nodes, partitions_per_task));
            if target_parts == 0 || target_parts > MAX_PARTITIONS {
                return Err(format!(
                    "--partitions must be between 1 and {MAX_PARTITIONS} (got {target_parts}) to keep coordinator open file descriptors and spool buffers bounded"
                )
                .into());
            }

            let t_part = Instant::now();
            let specs = plan_balanced_vcf_partitions_with_cache(
                &vcf,
                target_parts,
                chrom.as_deref(),
                Some(&cache),
            )?;
            let part_s = t_part.elapsed().as_secs_f64();

            log::info!(
                "Planned {} byte-balanced intra-chromosome partitions across {} worker nodes in {:.3}s",
                specs.len(),
                num_nodes,
                part_s
            );
            for s in specs.iter().take(8) {
                let first = &s.regions[0];
                let last = s.regions.last().unwrap();
                log::info!(
                    "  part {:02}: {} region(s) [{}:{:?}..{}:{:?}] est_bytes={}",
                    s.partition_idx,
                    s.regions.len(),
                    first.chrom,
                    first.start,
                    last.chrom,
                    last.end,
                    s.estimated_bytes
                );
            }

            let profile = AnnotationProfile::vep_everything();
            let options_json = profile.to_options_json()?;

            let ann_cfg = VepAnnotateConfig {
                vcf_path: vcf.clone(),
                cache_dir: cache.clone(),
                fasta_path: Some(fasta.clone()),
                options_json,
                local_workers,
                desired_tasks: num_nodes,
                partitions_per_task: partitions_per_task.max(1),
                body_codec: output.body_codec(),
            };

            let ctx = build_coordinator_context(&workers, partitions_per_task.max(1))?;
            let provider = Arc::new(VepAnnotateTableProvider::new(ann_cfg, specs.clone()));
            ctx.register_table("vep_dist", provider)?;

            let df = ctx.sql("SELECT * FROM vep_dist").await?;
            let plan = df.create_physical_plan().await?;
            if show_plan {
                println!(
                    "=== DataFusion Distributed Physical Plan ===\n{}",
                    display_plan_ascii(plan.as_ref(), false)
                );
            }

            ensure_plan_uses_workers(&plan, workers.len())?;

            // Prepare output VCF header from the same `AnnotationProfile`
            let input_provider =
                VcfTableProvider::new(vcf.clone(), Some(vec![]), Some(vec![]), None, false)?;
            let input_schema = input_provider.schema();
            let raw_lines: Vec<String> = input_schema
                .metadata()
                .get(VCF_HEADER_RAW_LINES_KEY)
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            let sample_names = input_sample_names(&input_schema)?;

            let mut vcf_cfg = profile.to_vcf_config(&fasta);
            // Recorded in the provenance header line, as single-node vepyr does.
            if output == OutputFormat::Bgzf {
                vcf_cfg.compression = VcfCompressionType::Bgzf;
            }
            let (header_lines, csq_desc) =
                annotation_header_lines(raw_lines, &vcf, &cache, Some(&out), &vcf_cfg)?;

            let out_tmp = TempFileGuard::sibling_of(out_path);
            let file = File::create(out_tmp.path())?;
            let mut writer = BufWriter::with_capacity(4 * 1024 * 1024, file);

            let header_buf = build_output_header(&header_lines, &csq_desc, &sample_names);
            match output {
                OutputFormat::Plain => writer.write_all(&header_buf)?,
                OutputFormat::Zstd => writer.write_all(&zstd::bulk::compress(&header_buf, 1)?)?,
                OutputFormat::Bgzf => {
                    let mut comp_hdr = Vec::new();
                    BgzfEncoder::new(BGZF_LEVEL)?.encode(&header_buf, &mut comp_hdr)?;
                    writer.write_all(&comp_hdr)?;
                }
            }

            let t_exec = Instant::now();
            let stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
            // Zstd frames and BGZF blocks from the workers are copied through
            // unchanged; only plain output is decompressed here.
            let passthrough = output != OutputFormat::Plain;
            let stats = stream_vcf_chunks_to_writer(stream, &mut writer, passthrough).await?;
            if output == OutputFormat::Bgzf {
                writer.write_all(&BGZF_EOF)?;
            }
            writer.flush()?;
            drop(writer);
            // Replacing a BGZF output invalidates its index: the old .tbi/.csi/.gzi
            // point at the replaced file's blocks. Remove them only once the new
            // file is complete and about to replace the old one: a run that fails
            // earlier keeps the old file with its valid index, and a failed removal
            // stops here, before the old file is replaced, so no reader can pair a
            // stale index with the new file.
            if output == OutputFormat::Bgzf && out_path.exists() {
                for ext in ["tbi", "csi", "gzi"] {
                    let index = format!("{out}.{ext}");
                    match std::fs::remove_file(&index) {
                        Ok(()) => log::warn!(
                            "Removed index '{index}' of the output being replaced; rebuild it with `tabix -p vcf {out}`"
                        ),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            return Err(format!("Cannot remove stale index '{index}': {e}").into());
                        }
                    }
                }
            }

            out_tmp.persist(out_path)?;

            let exec_and_write_s = t_exec.elapsed().as_secs_f64();
            let total_s = t_total.elapsed().as_secs_f64();

            let report = json!({
                "mode": "datafusion_distributed_annotate",
                "workers": workers.len(),
                "partitions": specs.len(),
                "local_workers": local_workers,
                "partitions_per_task": partitions_per_task,
                "rows": stats.total_rows,
                "body_bytes": stats.body_bytes,
                // Compressed bytes received from workers, in `body_codec` format.
                "wire_bytes": stats.wire_zstd_bytes,
                "wire_zstd_bytes": (output.body_codec() == BodyCodec::Zstd)
                    .then_some(stats.wire_zstd_bytes),
                "output_format": output.name(),
                "plan_s": part_s,
                "flight_exec_s": stats.flight_exec_s,
                "assemble_s": stats.assemble_s,
                "exec_and_write_s": exec_and_write_s,
                "total_s": total_s,
                "body_sha256": stats.body_sha256,
                "out": out,
            });
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Command::BuildCache {
            workers,
            raw_cache,
            out,
            entity,
            source_type,
            chrom,
            partitions_per_task,
            cache_version,
            overwrite,
            allow_local_exec,
            show_plan,
        } => {
            ensure_single_worker_allowed(&workers, allow_local_exec)?;
            let results = build_distributed_cache(
                &workers,
                &raw_cache,
                &out,
                &entity,
                &source_type,
                &chrom,
                partitions_per_task,
                cache_version.as_deref(),
                overwrite,
                show_plan,
            )
            .await?;
            let reports: Vec<_> = results
                .iter()
                .map(|res| {
                    json!({
                        "mode": "datafusion_distributed_cache_build",
                        "workers": workers.len(),
                        "partitions_per_task": partitions_per_task,
                        "entity": res.entity,
                        "chrom": res.chrom,
                        "cache_version": res.cache_version,
                        "rows": res.rows,
                        "file_bytes": res.file_bytes,
                        "warm_pass_s": res.warm_pass_s,
                        "write_pass_s": res.write_pass_s,
                        "total_s": res.total_s,
                        "output_path": res.output_path,
                        // The shard existed already and was kept (resumed build).
                        "skipped": res.skipped,
                    })
                })
                .collect();
            // One object for a single dataset; an array when the entity names
            // several (`translation`).
            let report = match <[_; 1]>::try_from(reports) {
                Ok([one]) => one,
                Err(many) => serde_json::Value::Array(many),
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_format_recognizes_supported_extensions_and_rejects_others() {
        assert_eq!(
            OutputFormat::from_path("out.vcf").unwrap(),
            OutputFormat::Plain
        );
        assert_eq!(
            OutputFormat::from_path("out.vcf.zst").unwrap(),
            OutputFormat::Zstd
        );
        assert_eq!(
            OutputFormat::from_path("out.vcf.gz").unwrap(),
            OutputFormat::Bgzf
        );
        assert_eq!(
            OutputFormat::from_path("out.vcf.bgz").unwrap(),
            OutputFormat::Bgzf
        );
        for bad in ["out.bcf", "out.vcf.bz2", "out.parquet", "out"] {
            let err = OutputFormat::from_path(bad).unwrap_err();
            assert!(err.contains("Unsupported output extension"), "{bad}: {err}");
        }
    }

    #[test]
    fn parse_positive_usize_rejects_zero() {
        assert!(parse_positive_usize("0").is_err());
        assert_eq!(parse_positive_usize("1").unwrap(), 1);
        assert_eq!(parse_positive_usize("4").unwrap(), 4);
    }
}
