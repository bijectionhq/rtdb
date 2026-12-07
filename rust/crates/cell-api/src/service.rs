//! Passive tonic HTTP/2 `tower::Service` for `rtdb.cell.v1` (`/rtdb.cell.v1.Cell/*`).
//!
//! Dispatches `Heads`, `SealsAfter`, `ForkFilterOpening`, `Create`, `Drop`, `Fork`, `Restore`,
//! `Suspend`, `Resume`, `PoolWatch`, `GrantRoots`, and `Capabilities` through `rtdb-cell` ports
//! only (no `rtdb-session` handles), rendering every error via `rtdb_wire::error_codec`.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::Future;
use rtdb_value::error::{Anomaly, Result};
use rtdb_wire::cell::v1 as proto;
use rtdb_wire::data::v1::Empty;
use rtdb_wire::error_codec::status_from_anomaly;
use rtdb_wire::session::v1::{Capabilities, Feature, ServiceLimits};
use tonic::body::Body;
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::decode::{DecodedForkFilterOpeningRequest, DecodedHeadsRequest};

pub const CELL_SERVICE_NAME: &str = "rtdb.cell.v1.Cell";

/// Returns typed `rtdb.session.v1.Capabilities` for `rtdb.cell.v1`.
pub fn cell_capabilities() -> Capabilities {
    Capabilities {
        features: vec![
            Feature::ExactRead as i32,
            Feature::RowDeadlines as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: crate::decode::MAX_HEADS_QUERIES as u32,
            max_change_groups: crate::decode::MAX_HEADS_QUERIES as u32,
            max_wait_millis: 60_000,
            min_key_bytes: 1,
            max_key_bytes: 4_096,
            max_row_deadlines: 1_024,
        }),
    }
}

/// Cell-side control port driven by [`CellService`].
#[async_trait]
pub trait CellPort: Send + Sync + 'static {
    async fn heads(&self, request: DecodedHeadsRequest) -> Result<proto::HeadsReply>;
    async fn seals_after(&self, request: proto::SealsAfterRequest) -> Result<proto::SealsAfterReply>;
    async fn fork_filter_opening(
        &self,
        request: DecodedForkFilterOpeningRequest,
    ) -> Result<proto::ForkFilterOpeningReply>;
    async fn create(&self, request: proto::CreateRequest) -> Result<proto::CreateReply>;
    async fn drop_database(&self, request: proto::DropRequest) -> Result<proto::DropReply>;
    async fn fork(&self, request: proto::ForkRequest) -> Result<proto::ForkReply>;
    async fn restore(&self, request: proto::RestoreRequest) -> Result<proto::RestoreReply>;
    async fn suspend(&self, request: proto::SuspendRequest) -> Result<proto::SuspendReply>;
    async fn resume(&self, request: proto::ResumeRequest) -> Result<proto::ResumeReply>;
    async fn grant_roots(&self, request: proto::GrantRootsRequest) -> Result<proto::GrantRootsReply>;
    fn capabilities(&self) -> Capabilities {
        cell_capabilities()
    }
}

/// Passive tonic gRPC handler for `rtdb.cell.v1.Cell`.
#[derive(Clone)]
pub struct CellService<P: CellPort> {
    port: Arc<P>,
}

impl<P: CellPort> CellService<P> {
    pub fn new(port: Arc<P>) -> Self {
        Self { port }
    }
}

impl<P: CellPort> NamedService for CellService<P> {
    const NAME: &'static str = CELL_SERVICE_NAME;
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

fn map_err(anomaly: Anomaly) -> Status {
    status_from_anomaly(&anomaly)
}

impl<P: CellPort> Service<http::Request<Body>> for CellService<P> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let port = Arc::clone(&self.port);
        match req.uri().path() {
            "/rtdb.cell.v1.Cell/Heads" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::HeadsRequest> for Method<P> {
                    type Response = proto::HeadsReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::HeadsRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let decoded = DecodedHeadsRequest::try_from(request.into_inner()).map_err(map_err)?;
                            port.heads(decoded).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/SealsAfter" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::SealsAfterRequest> for Method<P> {
                    type Response = proto::SealsAfterReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::SealsAfterRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.seals_after(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/ForkFilterOpening" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::ForkFilterOpeningRequest> for Method<P> {
                    type Response = proto::ForkFilterOpeningReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ForkFilterOpeningRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let decoded = DecodedForkFilterOpeningRequest::try_from(request.into_inner()).map_err(map_err)?;
                            port.fork_filter_opening(decoded).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Create" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::CreateRequest> for Method<P> {
                    type Response = proto::CreateReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::CreateRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.create(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Drop" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::DropRequest> for Method<P> {
                    type Response = proto::DropReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::DropRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.drop_database(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Fork" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::ForkRequest> for Method<P> {
                    type Response = proto::ForkReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ForkRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.fork(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Restore" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::RestoreRequest> for Method<P> {
                    type Response = proto::RestoreReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::RestoreRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.restore(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Suspend" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::SuspendRequest> for Method<P> {
                    type Response = proto::SuspendReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::SuspendRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.suspend(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Resume" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::ResumeRequest> for Method<P> {
                    type Response = proto::ResumeReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ResumeRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.resume(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/GrantRoots" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<proto::GrantRootsRequest> for Method<P> {
                    type Response = proto::GrantRootsReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::GrantRootsRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.grant_roots(request.into_inner()).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.cell.v1.Cell/Capabilities" => {
                struct Method<P>(Arc<P>);
                impl<P: CellPort> UnaryService<Empty> for Method<P> {
                    type Response = Capabilities;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, _request: Request<Empty>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move { Ok(Response::new(port.capabilities())) })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            _ => Box::pin(async move {
                let status = status_from_anomaly(&Anomaly::from_code(
                    rtdb_value::error::Code::new("rtdb.cell-api/unimplemented", rtdb_value::error::Kind::Unsupported),
                    "Unknown rtdb.cell.v1.Cell RPC method",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct StubPort;
    #[async_trait]
    impl CellPort for StubPort {
        async fn heads(&self, _: DecodedHeadsRequest) -> Result<proto::HeadsReply> { Ok(proto::HeadsReply::default()) }
        async fn seals_after(&self, _: proto::SealsAfterRequest) -> Result<proto::SealsAfterReply> { Ok(proto::SealsAfterReply::default()) }
        async fn fork_filter_opening(&self, _: DecodedForkFilterOpeningRequest) -> Result<proto::ForkFilterOpeningReply> { Ok(proto::ForkFilterOpeningReply::default()) }
        async fn create(&self, _: proto::CreateRequest) -> Result<proto::CreateReply> { Ok(proto::CreateReply::default()) }
        async fn drop_database(&self, _: proto::DropRequest) -> Result<proto::DropReply> { Ok(proto::DropReply::default()) }
        async fn fork(&self, _: proto::ForkRequest) -> Result<proto::ForkReply> { Ok(proto::ForkReply::default()) }
        async fn restore(&self, _: proto::RestoreRequest) -> Result<proto::RestoreReply> { Ok(proto::RestoreReply::default()) }
        async fn suspend(&self, _: proto::SuspendRequest) -> Result<proto::SuspendReply> { Ok(proto::SuspendReply::default()) }
        async fn resume(&self, _: proto::ResumeRequest) -> Result<proto::ResumeReply> { Ok(proto::ResumeReply::default()) }
        async fn grant_roots(&self, _: proto::GrantRootsRequest) -> Result<proto::GrantRootsReply> { Ok(proto::GrantRootsReply::default()) }
    }

    #[tokio::test]
    async fn unknown_cell_rpc_path_returns_unimplemented_with_rtdb_error_bin() {
        let mut service = CellService::new(Arc::new(StubPort));
        let req = http::Request::builder()
            .uri("/rtdb.cell.v1.Cell/NoSuchMethod")
            .body(Body::empty())
            .unwrap();
        let resp = service.call(req).await.unwrap();
        assert!(resp.headers().contains_key(rtdb_wire::error_codec::ERROR_BIN_HEADER));
    }
}
