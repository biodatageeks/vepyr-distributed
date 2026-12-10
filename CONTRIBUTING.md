# Contributing to vepyr-distributed

## Commit convention

Commits and squash-merge PR titles follow [Conventional Commits](https://www.conventionalcommits.org/):

| Prefix | Meaning |
| --- | --- |
| `fix: ...` | Bug fix (patch) |
| `feat: ...` | New feature or distributed operator (minor) |
| `perf: ...` | Performance optimization without behavior change |
| `feat!: ...` | Breaking CLI or wire-codec change (major) |
| `chore:`, `docs:`, `refactor:`, `test:`, `ci:` | Maintenance, documentation, refactoring, tests, CI |

## Local verification checklist

Before opening a pull request, verify formatting, lints, and unit tests pass cleanly:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --lib
```

When modifying `VepDistributedCodec`, `VepAnnotateExec`, `EnsemblCacheScanExec`, or `VepVariationBuildExec`, also verify end-to-end SHA-256 VCF body parity on a local multi-worker Arrow Flight cluster against reference Ensembl VEP 116 output (see [docs/cluster-deployment.md](docs/cluster-deployment.md)).
