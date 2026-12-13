# Agent guide for vepyr-distributed

vepyr-distributed runs vepyr's Ensembl VEP annotation and cache building across
several machines with `datafusion-distributed` (Arrow Flight). Its output must
match Ensembl VEP byte for byte, whatever the number of workers or partitions.

- `src/bin/vepyr_coord.rs`: the coordinator CLI (`annotate`, cache building).
- `src/bin/vepyr_worker.rs`: the worker daemon.
- `src/annotate_exec.rs`: per-partition annotation on workers and output assembly on the coordinator.
- `src/partitioner.rs`: splits the input VCF into byte-balanced genomic partitions.
- `src/codec.rs`: serializes the custom execution plans sent to workers.
- `src/cache_scan_exec.rs`, `src/variation_build_exec.rs`, `src/cache_build.rs`: distributed cache building.

Checks before a pull request (CI runs the same):

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
```

## Review guidelines

Flag as important:

- Anything that can change annotation output: record order, partition boundaries,
  duplicate or lost records at partition edges, header handling, or which
  partitions reach which worker. Output must stay identical for any number of
  workers, partitions and `--partitions-per-task`.
- Changes to `VepDistributedCodec` or to fields of the custom execution plans
  that the coordinator and older or newer workers would decode differently.
- Work that silently runs on the coordinator instead of the workers.
- Errors that are dropped, `unwrap`/`expect` on data from files or the network,
  and temporary files left behind on error.
- Unbounded memory: whole partitions or whole files collected in memory, or
  channels and queues without a limit.

Ask for evidence when a change claims a speedup or touches the files listed
above: timings, and a matching VCF body SHA-256 against Ensembl VEP (see
`docs/cluster-deployment.md`).

Don't flag formatting or lint issues; CI checks them.
