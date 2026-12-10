//! Custom `PhysicalExtensionCodec` for serializing `VepAnnotateExec` and
//! `EnsemblCacheScanExec` across Arrow Flight gRPC boundaries in
//! `datafusion-distributed`.

use datafusion::common::{Result, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use datafusion_proto::protobuf::proto_error;
use prost::Message;
use std::sync::Arc;

use crate::annotate_exec::VepAnnotateExec;
use crate::cache_scan_exec::EnsemblCacheScanExec;
use crate::variation_build_exec::VepVariationBuildExec;

const TAG_VEP_ANNOTATE: u32 = 1;
const TAG_ENSEMBL_SCAN: u32 = 2;
const TAG_VARIATION_BUILD: u32 = 3;

#[derive(Clone, PartialEq, ::prost::Message)]
struct VepExtensionEnvelope {
    #[prost(uint32, tag = "1")]
    kind: u32,
    #[prost(bytes, tag = "2")]
    payload: Vec<u8>,
}

/// Extension codec registered on both coordinator and remote workers via
/// `DistributedExt::with_distributed_user_codec`.
#[derive(Debug, Default, Clone)]
pub struct VepDistributedCodec;

impl PhysicalExtensionCodec for VepDistributedCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _ctx: &TaskContext,
        _proto_converter: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !inputs.is_empty() {
            return internal_err!(
                "VepDistributedCodec leaf plans expect 0 inputs, got {}",
                inputs.len()
            );
        }
        let env = VepExtensionEnvelope::decode(buf)
            .map_err(|e| proto_error(format!("Failed to decode VepExtensionEnvelope: {e}")))?;
        match env.kind {
            TAG_VEP_ANNOTATE => VepAnnotateExec::decode_payload(&env.payload),
            TAG_ENSEMBL_SCAN => EnsemblCacheScanExec::decode_payload(&env.payload),
            TAG_VARIATION_BUILD => VepVariationBuildExec::decode_payload(&env.payload),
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
            }
        } else if let Some(scan) = node.downcast_ref::<EnsemblCacheScanExec>() {
            VepExtensionEnvelope {
                kind: TAG_ENSEMBL_SCAN,
                payload: scan.encode_payload()?,
            }
        } else if let Some(vbuild) = node.downcast_ref::<VepVariationBuildExec>() {
            VepExtensionEnvelope {
                kind: TAG_VARIATION_BUILD,
                payload: vbuild.encode_payload()?,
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
