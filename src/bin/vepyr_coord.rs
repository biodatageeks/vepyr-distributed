//! Distributed coordinator CLI for `vepyr-distributed`.
//!
//! Subcommands:
//! - `annotate`: Balanced intra-chromosome distributed variant annotation over Arrow Flight gRPC
//! - `build-cache`: Distributed intra-chromosome Ensembl cache building over Arrow Flight gRPC

use clap::{Parser, Subcommand};
use datafusion::datasource::TableProvider;
use datafusion_bio_format_core::metadata::VCF_HEADER_RAW_LINES_KEY;
use datafusion_bio_format_vcf::table_provider::VcfTableProvider;
use datafusion_bio_function_vep::vcf_sink::{
    AnnotateVcfConfig, ColocatedOptions, annotation_header_lines,
};
use datafusion_distributed::display_plan_ascii;
use serde_json::json;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::Arc;
use std::time::Instant;
use vepyr_distributed::annotate_exec::{
    VepAnnotateConfig, VepAnnotateTableProvider, stream_vcf_chunks_to_writer,
};
use vepyr_distributed::build_coordinator_context;
use vepyr_distributed::cache_build::build_distributed_cache_chrom;
use vepyr_distributed::partitioner::plan_balanced_vcf_partitions;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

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
        /// Output annotated VCF path on coordinator.
        #[arg(long)]
        out: String,
        /// Total byte-balanced genomic partitions across the cluster (default: 4 * num_workers * local_workers).
        #[arg(long)]
        partitions: Option<usize>,
        /// Local `workers` per remote worker node.
        #[arg(long, default_value_t = 2)]
        local_workers: usize,
        /// Local concurrent partition streams per remote worker task.
        #[arg(long, default_value_t = 1)]
        partitions_per_task: usize,
        /// Optional comma-separated chromosome filter (e.g. chr1 or chr22).
        #[arg(long, value_delimiter = ',')]
        chrom: Option<Vec<String>>,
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
        /// Entity: variation | transcript | exon | regulatory | motif | translation.
        #[arg(long)]
        entity: String,
        /// Cache source type: merged | ensembl | refseq.
        #[arg(long, default_value = "merged")]
        source_type: String,
        /// Chromosome to build (e.g. 1 or 22).
        #[arg(long)]
        chrom: String,
        /// Local scan partitions per worker task.
        #[arg(long, default_value_t = 2)]
        partitions_per_task: usize,
        /// Print the DataFusion Distributed physical plan.
        #[arg(long)]
        show_plan: bool,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = Cli::parse();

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
            show_plan,
        } => {
            let t_total = Instant::now();
            let num_nodes = workers.len().max(1);
            let target_parts = partitions.unwrap_or(num_nodes * partitions_per_task.max(1) * 4);

            let t_part = Instant::now();
            let specs = plan_balanced_vcf_partitions(&vcf, target_parts, chrom.as_deref())?;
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

            let options_json = serde_json::to_string(&json!({
                "everything": true,
                "hgvs": true,
                "extended_probes": true,
                "preserve_record_layout": true,
                "cache_format": "parquet",
                "check_existing": true,
                "af": true,
                "af_1kg": true,
                "af_gnomade": true,
                "af_gnomadg": true,
                "max_af": true,
                "pubmed": true
            }))?;

            let ann_cfg = VepAnnotateConfig {
                vcf_path: vcf.clone(),
                cache_dir: cache.clone(),
                fasta_path: Some(fasta.clone()),
                options_json,
                local_workers,
                desired_tasks: num_nodes,
                partitions_per_task: partitions_per_task.max(1),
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

            // Prepare output VCF header first
            let input_provider =
                VcfTableProvider::new(vcf.clone(), Some(vec![]), Some(vec![]), None, false)?;
            let raw_lines: Vec<String> = input_provider
                .schema()
                .metadata()
                .get(VCF_HEADER_RAW_LINES_KEY)
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            let mut vcf_cfg = AnnotateVcfConfig::default();
            vcf_cfg.everything = true;
            vcf_cfg.hgvs = true;
            vcf_cfg.extended_probes = true;
            vcf_cfg.reference_fasta_path = Some(fasta.clone());
            vcf_cfg.preserve_record_layout = true;
            vcf_cfg.colocated = ColocatedOptions {
                check_existing: true,
                af: true,
                af_1kg: true,
                af_gnomade: true,
                af_gnomadg: true,
                max_af: true,
                pubmed: true,
            };

            let (header_lines, csq_desc) =
                annotation_header_lines(raw_lines, &vcf, &cache, Some(&out), &vcf_cfg)?;

            let zstd_passthrough = out.ends_with(".zst");
            let file = File::create(&out)?;
            let mut writer = BufWriter::with_capacity(4 * 1024 * 1024, file);

            let mut header_buf = Vec::new();
            let mut chrom_header_line: Option<String> = None;
            for line in &header_lines {
                if line.starts_with("#CHROM") {
                    chrom_header_line = Some(line.clone());
                } else {
                    writeln!(header_buf, "{line}")?;
                }
            }
            writeln!(
                header_buf,
                "##INFO=<ID=CSQ,Number=.,Type=String,Description=\"{csq_desc}\">"
            )?;
            if let Some(ch) = chrom_header_line {
                writeln!(header_buf, "{ch}")?;
            }
            if zstd_passthrough {
                let comp_hdr = zstd::bulk::compress(&header_buf, 1)?;
                writer.write_all(&comp_hdr)?;
            } else {
                writer.write_all(&header_buf)?;
            }

            let t_exec = Instant::now();
            let stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
            let stats = stream_vcf_chunks_to_writer(stream, &mut writer, zstd_passthrough).await?;
            writer.flush()?;
            drop(writer);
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
                "wire_zstd_bytes": stats.wire_zstd_bytes,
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
            show_plan,
        } => {
            let res = build_distributed_cache_chrom(
                &workers,
                &raw_cache,
                &out,
                &entity,
                &source_type,
                &chrom,
                partitions_per_task,
                show_plan,
            )
            .await?;
            let report = json!({
                "mode": "datafusion_distributed_cache_build",
                "workers": workers.len(),
                "partitions_per_task": partitions_per_task,
                "entity": res.entity,
                "chrom": res.chrom,
                "rows": res.rows,
                "file_bytes": res.file_bytes,
                "warm_pass_s": res.warm_pass_s,
                "write_pass_s": res.write_pass_s,
                "total_s": res.total_s,
                "output_path": res.output_path,
            });
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
    }

    Ok(())
}
