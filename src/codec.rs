//! Custom `PhysicalExtensionCodec` for serializing `VepAnnotateExec`,
//! `EnsemblCacheScanExec`, `VepVariationBuildExec`, `SiftPositionScanExec` and
//! `SiftShardExec` across Arrow Flight gRPC boundaries in `datafusion-distributed`.

use datafusion::common::{Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::proto_error;
use prost::Message;
use std::sync::Arc;

use crate::annotate_exec::VepAnnotateExec;
use crate::cache_scan_exec::EnsemblCacheScanExec;
use crate::translation_sift::{SiftPositionScanExec, SiftShardExec};
use crate::variation_build_exec::VepVariationBuildExec;

/// Bump whenever coordinator and workers must agree on a behaviour change, so a
/// mixed-version cluster fails at plan decoding instead of writing output with
/// mismatched parts. 2: workers write multisample `genotypes` columns, which
/// the coordinator's `#CHROM` line declares. 3: `SiftPositionScanExec` carries
/// the transcript ranges, and workers write the `translation_sift` Parquet parts
/// (`SiftShardExec`).
const CURRENT_PROTOCOL_VERSION: u32 = 3;
const TAG_VEP_ANNOTATE: u32 = 1;
const TAG_ENSEMBL_SCAN: u32 = 2;
const TAG_VARIATION_BUILD: u32 = 3;
const TAG_SIFT_POSITION_SCAN: u32 = 4;
const TAG_SIFT_SHARD: u32 = 5;

#[derive(Clone, PartialEq, ::prost::Message)]
struct VepExtensionEnvelope {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(bytes, tag = "2")]
    payload: Vec<u8>,
    #[prost(uint32, tag = "3")]
    protocol_version: u32,
}

/// Extension codec registered on both coordinator and remote workers via
/// `DistributedExt::with_distributed_user_codec`.
#[derive(Debug, Default, Clone)]
pub struct VepDistributedCodec;

fn decode_envelope(buf: &[u8]) -> Result<VepExtensionEnvelope> {
    let env = VepExtensionEnvelope::decode(buf)
        .map_err(|e| proto_error(format!("Failed to decode VepExtensionEnvelope: {e}")))?;
    if env.protocol_version != CURRENT_PROTOCOL_VERSION {
        return Err(proto_error(format!(
            "VepExtensionEnvelope protocol_version mismatch: worker expects {}, got {} (upgrade coordinator/worker to matching versions)",
            CURRENT_PROTOCOL_VERSION, env.protocol_version
        )));
    }
    Ok(env)
}

impl PhysicalExtensionCodec for VepDistributedCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let env = decode_envelope(buf)?;
        if env.kind == TAG_SIFT_SHARD {
            return SiftShardExec::decode_payload(&env.payload, inputs);
        }
        if !inputs.is_empty() {
            return internal_err!(
                "VepDistributedCodec leaf plans expect 0 inputs, got {}",
                inputs.len()
            );
        }
        match env.kind {
            TAG_VEP_ANNOTATE => VepAnnotateExec::decode_payload(&env.payload),
            TAG_ENSEMBL_SCAN => EnsemblCacheScanExec::decode_payload(&env.payload),
            TAG_VARIATION_BUILD => VepVariationBuildExec::decode_payload(&env.payload),
            TAG_SIFT_POSITION_SCAN => SiftPositionScanExec::decode_payload(&env.payload),
            other => Err(proto_error(format!(
                "Unknown VepExtensionEnvelope kind tag: {other}"
            ))),
        }
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let env = if let Some(ann) = node.downcast_ref::<VepAnnotateExec>() {
            VepExtensionEnvelope {
                kind: TAG_VEP_ANNOTATE,
                payload: ann.encode_payload()?,
                protocol_version: CURRENT_PROTOCOL_VERSION,
            }
        } else if let Some(scan) = node.downcast_ref::<EnsemblCacheScanExec>() {
            VepExtensionEnvelope {
                kind: TAG_ENSEMBL_SCAN,
                payload: scan.encode_payload()?,
                protocol_version: CURRENT_PROTOCOL_VERSION,
            }
        } else if let Some(sift) = node.downcast_ref::<SiftPositionScanExec>() {
            VepExtensionEnvelope {
                kind: TAG_SIFT_POSITION_SCAN,
                payload: sift.encode_payload()?,
                protocol_version: CURRENT_PROTOCOL_VERSION,
            }
        } else if let Some(shard) = node.downcast_ref::<SiftShardExec>() {
            VepExtensionEnvelope {
                kind: TAG_SIFT_SHARD,
                payload: shard.encode_payload()?,
                protocol_version: CURRENT_PROTOCOL_VERSION,
            }
        } else if let Some(vbuild) = node.downcast_ref::<VepVariationBuildExec>() {
            VepExtensionEnvelope {
                kind: TAG_VARIATION_BUILD,
                payload: vbuild.encode_payload()?,
                protocol_version: CURRENT_PROTOCOL_VERSION,
            }
        } else {
            return Err(proto_error(format!(
                "VepDistributedCodec cannot encode ExecutionPlan '{}'",
                node.name()
            )));
        };
        env.encode(buf)
            .map_err(|e| proto_error(format!("Failed to encode VepExtensionEnvelope: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_mismatched_protocol_version() {
        // 2 is the last version with the old `SiftPositionScanExec` payload.
        for protocol_version in [2, CURRENT_PROTOCOL_VERSION + 1] {
            let env = VepExtensionEnvelope {
                kind: TAG_SIFT_POSITION_SCAN,
                payload: vec![],
                protocol_version,
            };
            let mut buf = Vec::new();
            env.encode(&mut buf).unwrap();

            let err = decode_envelope(&buf).unwrap_err();
            assert!(err.to_string().contains("protocol_version mismatch"));
        }
    }
}
