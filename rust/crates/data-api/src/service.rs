//! Passive tonic HTTP/2 `tower::Service` for `rtdb.data.v1` (`/rtdb.data.v1.Data/*`).
//!
//! Dispatches `Read`, `Submit`, `Changes`, `ChangesMany`, `Erase`, `Hold`, `LogicalCensus`,
//! and `Capabilities` through one session-layer port (`DataPort`), rendering every error via
//! `rtdb_wire::error_codec::status_from_anomaly` (`rtdb-error-bin` always present).

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::Future;
use rtdb_value::error::{Anomaly, Result};
use rtdb_wire::data::v1 as proto;
use rtdb_wire::error_codec::status_from_anomaly;
use rtdb_wire::session::v1::{Capabilities, Feature, ServiceLimits};
use tonic::body::Body;
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower::Service;

use crate::decode::{DecodedChangesMany, DecodedDatabaseId};

pub const DATA_SERVICE_NAME: &str = "rtdb.data.v1.Data";

/// Returns typed `rtdb.session.v1.Capabilities` for `rtdb.data.v1`.
pub fn data_capabilities() -> Capabilities {
    Capabilities {
        features: vec![
            Feature::ExactRead as i32,
            Feature::ChangesProgressOnly as i32,
            Feature::ChangesAppliedPositions as i32,
            Feature::RowDeadlines as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: 10_000,
            max_change_groups: crate::decode::MAX_CHANGES_MANY_ENTRIES as u32,
            max_wait_millis: 60_000,
            min_key_bytes: 1,
            max_key_bytes: 4_096,
            max_row_deadlines: 1_024,
        }),
    }
}

/// Session-side execution port driven by [`DataService`].
/// `rtdb-data-api` holds no direct cell, writer, or storage handles.
#[async_trait]
pub trait DataPort: Send + Sync + 'static {
    async fn read(&self, database_id: DecodedDatabaseId, request: proto::ReadRequest) -> Result<proto::ReadReply>;
    async fn submit(&self, database_id: DecodedDatabaseId, request: proto::SubmitRequest) -> Result<proto::SubmitReply>;
    async fn changes(&self, database_id: DecodedDatabaseId, request: proto::ChangesRequest) -> Result<proto::ChangesReply>;
    async fn changes_many(&self, request: DecodedChangesMany) -> Result<proto::ChangesManyReply>;
    async fn erase(&self, database_id: DecodedDatabaseId, request: proto::EraseRequest) -> Result<proto::EraseReply>;
    async fn hold(&self, database_id: DecodedDatabaseId, request: proto::HoldRequest) -> Result<proto::HoldReply>;
    async fn logical_census(&self, database_id: DecodedDatabaseId, request: proto::LogicalCensusRequest) -> Result<proto::LogicalCensusReply>;
    fn capabilities(&self) -> Capabilities {
        data_capabilities()
    }
}

/// Passive tonic gRPC handler for `rtdb.data.v1.Data`.
#[derive(Clone)]
pub struct DataService<P: DataPort> {
    port: Arc<P>,
}

impl<P: DataPort> DataService<P> {
    pub fn new(port: Arc<P>) -> Self {
        Self { port }
    }
}

impl<P: DataPort> NamedService for DataService<P> {
    const NAME: &'static str = DATA_SERVICE_NAME;
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

fn map_err(anomaly: Anomaly) -> Status {
    status_from_anomaly(&anomaly)
}

impl<P: DataPort> Service<http::Request<Body>> for DataService<P> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let port = Arc::clone(&self.port);
        match req.uri().path() {
            "/rtdb.data.v1.Data/Read" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::ReadRequest> for Method<P> {
                    type Response = proto::ReadReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ReadRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.read(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/Submit" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::SubmitRequest> for Method<P> {
                    type Response = proto::SubmitReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::SubmitRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.submit(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/Changes" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::ChangesRequest> for Method<P> {
                    type Response = proto::ChangesReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ChangesRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.changes(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/ChangesMany" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::ChangesManyRequest> for Method<P> {
                    type Response = proto::ChangesManyReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ChangesManyRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let decoded = DecodedChangesMany::try_from(request.into_inner()).map_err(map_err)?;
                            port.changes_many(decoded).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/Erase" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::EraseRequest> for Method<P> {
                    type Response = proto::EraseReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::EraseRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.erase(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/Hold" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::HoldRequest> for Method<P> {
                    type Response = proto::HoldReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::HoldRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.hold(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/LogicalCensus" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::LogicalCensusRequest> for Method<P> {
                    type Response = proto::LogicalCensusReply;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::LogicalCensusRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            let body = request.into_inner();
                            let db = DecodedDatabaseId::from_wire(&body.database_id).map_err(map_err)?;
                            port.logical_census(db, body).await.map(Response::new).map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.data.v1.Data/Capabilities" => {
                struct Method<P>(Arc<P>);
                impl<P: DataPort> UnaryService<proto::Empty> for Method<P> {
                    type Response = Capabilities;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, _request: Request<proto::Empty>) -> Self::Future {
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
                    rtdb_value::error::Code::new("rtdb.data-api/unimplemented", rtdb_value::error::Kind::Unsupported),
                    "Unknown rtdb.data.v1.Data RPC method",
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
    impl DataPort for StubPort {
        async fn read(&self, _: DecodedDatabaseId, _: proto::ReadRequest) -> Result<proto::ReadReply> { Ok(proto::ReadReply::default()) }
        async fn submit(&self, _: DecodedDatabaseId, _: proto::SubmitRequest) -> Result<proto::SubmitReply> { Ok(proto::SubmitReply::default()) }
        async fn changes(&self, _: DecodedDatabaseId, _: proto::ChangesRequest) -> Result<proto::ChangesReply> { Ok(proto::ChangesReply::default()) }
        async fn changes_many(&self, _: DecodedChangesMany) -> Result<proto::ChangesManyReply> { Ok(proto::ChangesManyReply::default()) }
        async fn erase(&self, _: DecodedDatabaseId, _: proto::EraseRequest) -> Result<proto::EraseReply> { Ok(proto::EraseReply::default()) }
        async fn hold(&self, _: DecodedDatabaseId, _: proto::HoldRequest) -> Result<proto::HoldReply> { Ok(proto::HoldReply::default()) }
        async fn logical_census(&self, _: DecodedDatabaseId, _: proto::LogicalCensusRequest) -> Result<proto::LogicalCensusReply> { Ok(proto::LogicalCensusReply::default()) }
    }

    #[tokio::test]
    async fn unknown_rpc_path_returns_unimplemented_with_rtdb_error_bin() {
        let mut service = DataService::new(Arc::new(StubPort));
        let req = http::Request::builder()
            .uri("/rtdb.data.v1.Data/NoSuchMethod")
            .body(Body::empty())
            .unwrap();
        let resp = service.call(req).await.unwrap();
        assert!(resp.headers().contains_key(rtdb_wire::error_codec::ERROR_BIN_HEADER));
    }
}
