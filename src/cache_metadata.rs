//! Cache-root files written beside the entity shards: `reference_policy.json`
//! and `chr_synonyms.txt`.
//!
//! Mirrors single-node `datafusion-bio-function-vep`
//! `cache::reference_policy::CacheReferencePolicy::preserve` and
//! `cache::synonyms::preserve_chromosome_synonyms`, which are crate-private
//! there. vepyr refuses a merged or RefSeq cache without the policy, since it
//! cannot tell whether the native cache used BAM-edited transcripts.

use arrow::datatypes::Schema;
use datafusion::common::{DataFusionError, Result};
use datafusion_bio_format_ensembl_cache::{
    VEP_CACHE_BAM_EDITED_METADATA_KEY, VEP_CACHE_SOURCE_TYPE_METADATA_KEY,
    VEP_CACHE_VERSION_METADATA_KEY,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::Path;

use crate::TempFileGuard;

pub const REFERENCE_POLICY_FILE: &str = "reference_policy.json";
pub const CHROM_SYNONYMS_FILE: &str = "chr_synonyms.txt";

/// Entity directories whose shards must agree with the root policy.
const POLICY_ENTITIES: &[&str] = &[
    "variation",
    "transcript",
    "exon",
    "translation_core",
    "translation_sift",
    "regulatory",
    "motif",
];

/// Field order and names match the upstream JSON exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheReferencePolicy {
    schema_version: u32,
    cache_source_type: String,
    cache_version: String,
    bam_edited: bool,
}

fn bam_edited_from_schema(schema: &Schema) -> Result<Option<bool>> {
    schema
        .metadata()
        .get(VEP_CACHE_BAM_EDITED_METADATA_KEY)
        .map(|value| match value.as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(DataFusionError::Execution(format!(
                "invalid {VEP_CACHE_BAM_EDITED_METADATA_KEY} '{value}': expected true or false"
            ))),
        })
        .transpose()
}

fn source_type_from_schema(schema: &Schema) -> Result<&str> {
    let raw = schema
        .metadata()
        .get(VEP_CACHE_SOURCE_TYPE_METADATA_KEY)
        .ok_or_else(|| {
            DataFusionError::Execution(format!(
                "cache schema is missing {VEP_CACHE_SOURCE_TYPE_METADATA_KEY}"
            ))
        })?;
    match raw.as_str() {
        "ensembl" | "merged" | "refseq" => Ok(raw),
        other => Err(DataFusionError::Execution(format!(
            "unsupported {VEP_CACHE_SOURCE_TYPE_METADATA_KEY} '{other}'; expected one of ensembl, merged, refseq"
        ))),
    }
}

impl CacheReferencePolicy {
    /// The policy declared by a native cache's provider schema.
    pub fn from_native_schema(schema: &Schema) -> Result<Self> {
        Ok(Self {
            schema_version: 1,
            cache_source_type: source_type_from_schema(schema)?.to_owned(),
            cache_version: schema
                .metadata()
                .get(VEP_CACHE_VERSION_METADATA_KEY)
                .ok_or_else(|| {
                    DataFusionError::Execution(
                        "native cache schema is missing cache version".to_string(),
                    )
                })?
                .clone(),
            bam_edited: bam_edited_from_schema(schema)?.ok_or_else(|| {
                DataFusionError::Execution("native cache schema is missing BAM policy".to_string())
            })?,
        })
    }

    pub fn read(root: &Path) -> Result<Option<Self>> {
        let path = root.join(REFERENCE_POLICY_FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(DataFusionError::Execution(format!(
                    "failed to read cache reference policy '{}': {error}",
                    path.display()
                )));
            }
        };
        let policy: Self = serde_json::from_slice(&bytes).map_err(|error| {
            DataFusionError::Execution(format!(
                "invalid cache reference policy '{}': {error}",
                path.display()
            ))
        })?;
        if policy.schema_version != 1
            || !matches!(
                policy.cache_source_type.as_str(),
                "ensembl" | "merged" | "refseq"
            )
            || policy.cache_version.is_empty()
            || !policy.cache_version.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(DataFusionError::Execution(format!(
                "invalid cache reference policy '{}': expected schema_version=1, a cache source type and decimal cache_version",
                path.display()
            )));
        }
        Ok(Some(policy))
    }

    /// A shard may omit the BAM key, but must not contradict the source,
    /// release or BAM declaration of the policy.
    fn reconcile(&self, shard: &Schema) -> Result<()> {
        let source = source_type_from_schema(shard)?;
        let version = shard.metadata().get(VEP_CACHE_VERSION_METADATA_KEY);
        if source != self.cache_source_type
            || version.map(String::as_str) != Some(self.cache_version.as_str())
        {
            return Err(DataFusionError::Execution(format!(
                "cache reference policy identity source={} version={} conflicts with shard source={source} version={version:?}",
                self.cache_source_type, self.cache_version,
            )));
        }
        if let Some(shard_policy) = bam_edited_from_schema(shard)?
            && shard_policy != self.bam_edited
        {
            return Err(DataFusionError::Execution(format!(
                "cache reference policy bam_edited={} conflicts with shard {VEP_CACHE_BAM_EDITED_METADATA_KEY}={shard_policy}",
                self.bam_edited
            )));
        }
        Ok(())
    }

    /// Write the policy to `output`, refusing to relabel a destination that was
    /// converted from a different native cache, or that holds a shard that
    /// contradicts it.
    ///
    /// When `skip_shard` is `Some(path)` (used by `--overwrite`), that specific
    /// target shard is skipped during reconciliation so a corrupt or truncated
    /// shard can be rebuilt in place while all other shards are still checked.
    pub fn preserve(
        &self,
        native_root: &Path,
        output: &Path,
        skip_shard: Option<&Path>,
    ) -> Result<()> {
        let needs_write = match Self::read(output)? {
            Some(existing) if existing == *self => false,
            Some(existing) => {
                return Err(DataFusionError::Execution(format!(
                    "cannot resume cache '{}': existing reference policy {existing:?} conflicts with native cache '{}' policy {self:?}; use the original native cache or rebuild into a new destination",
                    output.display(),
                    native_root.display()
                )));
            }
            None => true,
        };
        for entity in POLICY_ENTITIES {
            let entries = match std::fs::read_dir(output.join(entity)) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for entry in entries {
                let path = entry?.path();
                if path.extension().and_then(|ext| ext.to_str()) != Some("parquet") {
                    continue;
                }
                if skip_shard.is_some_and(|skip| skip == path) {
                    continue;
                }
                self.reconcile(&read_shard_schema(&path)?).map_err(|error| {
                    DataFusionError::Execution(format!(
                        "cannot refresh '{}' from native cache '{}': existing shard '{}': {error}",
                        output.join(REFERENCE_POLICY_FILE).display(),
                        native_root.display(),
                        path.display()
                    ))
                })?;
            }
        }
        if !needs_write {
            return Ok(());
        }
        let mut bytes = serde_json::to_vec_pretty(self).map_err(|error| {
            DataFusionError::Execution(format!(
                "failed to serialize cache reference policy: {error}"
            ))
        })?;
        bytes.push(b'\n');
        // Match native metadata permissions, like upstream.
        let permissions = std::fs::metadata(native_root.join("info.txt"))?.permissions();
        write_atomic(&output.join(REFERENCE_POLICY_FILE), &bytes, permissions)
    }
}

fn read_shard_schema(path: &Path) -> Result<Schema> {
    let file = std::fs::File::open(path).map_err(|e| {
        DataFusionError::Execution(format!(
            "failed to open Parquet shard '{}': {e}",
            path.display()
        ))
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
        DataFusionError::Execution(format!(
            "failed to read Parquet shard schema '{}': {e}",
            path.display()
        ))
    })?;
    Ok(builder.schema().as_ref().clone())
}

/// Write `bytes` to `destination` through a sibling temporary file, so readers
/// never see a partial file, with `permissions` set before it becomes visible.
fn write_atomic(destination: &Path, bytes: &[u8], permissions: std::fs::Permissions) -> Result<()> {
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = TempFileGuard::sibling_of(destination);
    {
        let mut file = std::fs::File::create(tmp.path()).map_err(|e| {
            DataFusionError::Execution(format!("failed to create '{}': {e}", tmp.path().display()))
        })?;
        file.write_all(bytes)?;
        file.set_permissions(permissions)?;
        file.sync_all()?;
    }
    tmp.persist(destination)
}

/// Copy the native `chr_synonyms.txt` to `output`, or remove a stale copy when
/// the native cache has none: absence is authoritative too.
pub fn preserve_chromosome_synonyms(raw: &Path, output: &Path) -> Result<()> {
    let source = raw.join(CHROM_SYNONYMS_FILE);
    let destination = output.join(CHROM_SYNONYMS_FILE);
    let bytes = match std::fs::read(&source) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return match std::fs::remove_file(&destination) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(DataFusionError::Execution(format!(
                    "failed to remove obsolete chromosome synonyms {}: {error}",
                    destination.display()
                ))),
            };
        }
        Err(error) => {
            return Err(DataFusionError::Execution(format!(
                "failed to read chromosome synonyms {}: {error}",
                source.display()
            )));
        }
    };
    let permissions = std::fs::metadata(&source)?.permissions();
    if std::fs::read(&destination).is_ok_and(|existing| existing == bytes) {
        if std::fs::metadata(&destination)?.permissions() != permissions {
            std::fs::set_permissions(&destination, permissions)?;
        }
        return Ok(());
    }
    write_atomic(&destination, &bytes, permissions)
}

/// Refresh both root files from the native cache before any shard is written,
/// as the single-node build does for every entity.
pub fn preserve_root_metadata(
    native_schema: &Schema,
    raw: &Path,
    output: &Path,
    skip_shard: Option<&Path>,
) -> Result<()> {
    CacheReferencePolicy::from_native_schema(native_schema)?.preserve(raw, output, skip_shard)?;
    preserve_chromosome_synonyms(raw, output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn native_schema(source: &str, bam: Option<&str>) -> Schema {
        let mut metadata = HashMap::from([
            (
                VEP_CACHE_SOURCE_TYPE_METADATA_KEY.to_string(),
                source.to_string(),
            ),
            (
                VEP_CACHE_VERSION_METADATA_KEY.to_string(),
                "116".to_string(),
            ),
        ]);
        if let Some(bam) = bam {
            metadata.insert(
                VEP_CACHE_BAM_EDITED_METADATA_KEY.to_string(),
                bam.to_string(),
            );
        }
        Schema::new_with_metadata(Vec::<arrow::datatypes::Field>::new(), metadata)
    }

    #[test]
    fn policy_json_matches_upstream_layout() {
        let tmp = tempfile::tempdir().unwrap();
        let (raw, out) = (tmp.path().join("raw"), tmp.path().join("out"));
        std::fs::create_dir_all(&raw).unwrap();
        std::fs::write(raw.join("info.txt"), "bam\tx.bam\n").unwrap();
        preserve_root_metadata(&native_schema("merged", Some("true")), &raw, &out, None).unwrap();
        assert_eq!(
            std::fs::read_to_string(out.join(REFERENCE_POLICY_FILE)).unwrap(),
            "{\n  \"schema_version\": 1,\n  \"cache_source_type\": \"merged\",\n  \"cache_version\": \"116\",\n  \"bam_edited\": true\n}\n"
        );
        assert!(!out.join(CHROM_SYNONYMS_FILE).exists());
    }

    #[test]
    fn schema_without_bam_policy_is_rejected() {
        let err =
            CacheReferencePolicy::from_native_schema(&native_schema("merged", None)).unwrap_err();
        assert!(err.to_string().contains("BAM policy"), "{err}");
    }

    #[test]
    fn overwrite_skips_corrupt_target_shard_only() {
        let tmp = tempfile::tempdir().unwrap();
        let (raw, out) = (tmp.path().join("raw"), tmp.path().join("out"));
        std::fs::create_dir_all(&raw).unwrap();
        std::fs::write(raw.join("info.txt"), "bam\tx.bam\n").unwrap();
        let target = out.join("variation/chr22.parquet");
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, b"NOT_A_PARQUET_FILE").unwrap();

        let schema = native_schema("merged", Some("true"));
        // Without skipping the target shard, reconciliation fails on the corrupt footer.
        let err = preserve_root_metadata(&schema, &raw, &out, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("failed to read Parquet shard schema"), "{err}");

        // Skipping the target shard allows `--overwrite` recovery.
        preserve_root_metadata(&schema, &raw, &out, Some(&target)).unwrap();
        assert!(out.join(REFERENCE_POLICY_FILE).exists());

        // A corrupt shard in a *different* entity is still rejected.
        let other = out.join("exon/chr22.parquet");
        std::fs::create_dir_all(other.parent().unwrap()).unwrap();
        std::fs::write(&other, b"ALSO_CORRUPT").unwrap();
        let err2 = preserve_root_metadata(&schema, &raw, &out, Some(&target))
            .unwrap_err()
            .to_string();
        assert!(err2.contains("exon/chr22.parquet"), "{err2}");
    }
}
