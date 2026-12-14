//! The force arm of Data.SwapFenceLineage, served only on cell control mTLS.

use std::sync::Arc;

use rtdb_adapter_api::{data::v1 as proto, data_paths};
use rtdb_cell::control::ControlPlane;
use tonic::{Request, Response, Status, body::Body, server::NamedService};
use tonic_prost::ProstCodec;

use crate::protocol::{Verb, fences, status::{status_from_verb_anomaly, unsupported_status}};


#[derive(Clone)]
pub(super) struct OperatorFences(pub Option<Arc<ControlPlane>>);

impl NamedService for OperatorFences {
    const NAME: &'static str = data_paths::SERVICE;
}

impl OperatorFences {
    async fn swap(&self, request: Request<proto::SwapFenceLineageRequest>) -> Result<Response<proto::SwapFenceLineageReply>, Status> {
        let plane = self.0.as_ref().ok_or_else(|| unsupported_status("SwapFenceLineage", "This listener hosts no control plane"))?;
        let request = request.into_inner();
        let actor = fences::operator_actor(&request)?;
        let namespace = fences::operator_namespace(&request)?;
        let proposal = fences::proposal(&request)?;
        let swap = plane.force_swap_fence_lineage(namespace, &proposal).await
            .map_err(|error| status_from_verb_anomaly(Verb::SwapFenceLineage, error, true))?;
        Ok(Response::new(fences::reply(actor, namespace, swap)))
    }

    fn dispatch(&self, request: http::Request<Body>) -> crate::dispatch::HttpReply {
        if request.uri().path() != data_paths::SWAP_FENCE_LINEAGE {
            return Box::pin(async { Ok(unsupported_status("data.method", "Unknown operator data RPC").into_http()) });
        }
        crate::dispatch::unary_route!(
            self.clone(), request, swap, proto::SwapFenceLineageRequest, proto::SwapFenceLineageReply,
            ProstCodec::default(), Some(1024 * 1024), None
        )
    }
}

crate::dispatch::http_service!(OperatorFences);
