//! The force arm of Data.SwapFenceLineage, served only on cell control mTLS.

use std::{convert::Infallible, future::Future, pin::Pin, sync::Arc, task::{Context, Poll}};

use rtdb_adapter_api::{data::v1 as proto, data_paths};
use rtdb_cell::control::ControlPlane;
use tonic::{Request, Response, Status, body::Body, server::{Grpc, NamedService, UnaryService}};
use tonic_prost::ProstCodec;
use tower::Service;

use rtdb_adapter_protocol::{RefusalEffect, fences, status::{status_from_anomaly, unsupported_status}};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

#[derive(Clone)]
pub(super) struct OperatorFences(pub Option<Arc<ControlPlane>>);

impl NamedService for OperatorFences {
    const NAME: &'static str = data_paths::SERVICE;
}

impl UnaryService<proto::SwapFenceLineageRequest> for OperatorFences {
    type Response = proto::SwapFenceLineageReply;
    type Future = BoxFuture<Result<Response<Self::Response>, Status>>;

    fn call(&mut self, request: Request<proto::SwapFenceLineageRequest>) -> Self::Future {
        let plane = self.0.clone();
        Box::pin(async move {
            let plane = plane.ok_or_else(|| unsupported_status("SwapFenceLineage", "This listener hosts no control plane"))?;
            let request = request.into_inner();
            let namespace = fences::operator_namespace(&request)?;
            let proposal = fences::proposal(&request)?;
            let swap = plane.force_swap_fence_lineage(namespace, &proposal).await
                .map_err(|error| status_from_anomaly(error, RefusalEffect::MayHaveApplied))?;
            Ok(Response::new(fences::reply(swap)))
        })
    }
}

impl Service<http::Request<Body>> for OperatorFences {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let service = self.clone();
        Box::pin(async move {
            if request.uri().path() != data_paths::SWAP_FENCE_LINEAGE {
                return Ok(unsupported_status("data.method", "Unknown operator data RPC").into_http());
            }
            let mut grpc = Grpc::new(ProstCodec::default()).max_decoding_message_size(1024 * 1024);
            Ok(grpc.unary(service, request).await)
        })
    }
}
