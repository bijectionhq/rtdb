//! Tonic HTTP/2 `tower::Service` for `rtdb.v1` (`/rtdb.v1.Rtdb/*`), session-backed native
//! service implementation, and single-listener HTTP/2 gRPC path router (`GrpcPathRouter`, Pass N §3.3).
//!
//! `GrpcPathRouter` routes requests by gRPC service prefix (`/rtdb.v1.Rtdb/`,
//! `/rtdb.data.v1.Data/`, `/rtdb.cell.v1.Cell/`, or Flight SQL) on one HTTP/2 listener.
//! An unassembled service is absent (`None`) and answers with typed `UNIMPLEMENTED`
//! carrying `rtdb-error-bin` (Amendment 9).

pub mod changes;
pub mod query;
pub mod replica;
pub mod session_service;

pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver};
pub use session_service::{NativeCall, NativeSessionService, Output};

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::Future;
use rtdb_value::error::{Anomaly, Code, Kind, Result};
use rtdb_wire::error_codec::status_from_anomaly;
use rtdb_wire::session::v1::{ArrowFrame, Capabilities, Feature, ServiceLimits};
use rtdb_wire::v1 as proto;
use tonic::body::Body;
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use tower::Service;

pub const NATIVE_SERVICE_NAME: &str = "rtdb.v1.Rtdb";

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Returns typed `rtdb.session.v1.Capabilities` for `rtdb.v1`.
pub fn native_capabilities() -> Capabilities {
    Capabilities {
        features: vec![
            Feature::ExactRead as i32,
            Feature::ChangesProgressOnly as i32,
            Feature::ChangesAppliedPositions as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: 10_000,
            max_change_groups: 1_024,
            max_wait_millis: 60_000,
            min_key_bytes: 1,
            max_key_bytes: 4_096,
            max_row_deadlines: 0,
        }),
    }
}

/// Session-side execution port driven by [`NativeGrpcService`].
#[async_trait]
pub trait NativePort: Send + Sync + 'static {
    async fn transact(&self, request: proto::TransactRequest) -> Result<proto::TransactionReceipt>;
    async fn tx_status(&self, request: proto::TxStatusRequest) -> Result<proto::TxStatusResponse>;
    async fn query(&self, request: proto::QueryRequest) -> Result<ArrowFrame>;
    async fn changes(&self, request: proto::ChangesRequest) -> Result<ArrowFrame>;
    fn capabilities(&self) -> Capabilities {
        native_capabilities()
    }
}

/// Passive tonic gRPC handler for `rtdb.v1.Rtdb`.
#[derive(Clone)]
pub struct NativeGrpcService<P: NativePort> {
    port: Arc<P>,
}

impl<P: NativePort> NativeGrpcService<P> {
    pub fn new(port: Arc<P>) -> Self {
        Self { port }
    }
}

impl<P: NativePort> NamedService for NativeGrpcService<P> {
    const NAME: &'static str = NATIVE_SERVICE_NAME;
}

fn map_err(anomaly: Anomaly) -> Status {
    status_from_anomaly(&anomaly)
}

impl<P: NativePort> Service<http::Request<Body>> for NativeGrpcService<P> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let port = Arc::clone(&self.port);
        match req.uri().path() {
            "/rtdb.v1.Rtdb/Transact" => {
                struct Method<P>(Arc<P>);
                impl<P: NativePort> UnaryService<proto::TransactRequest> for Method<P> {
                    type Response = proto::TransactionReceipt;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::TransactRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.transact(request.into_inner())
                                .await
                                .map(Response::new)
                                .map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.v1.Rtdb/TxStatus" => {
                struct Method<P>(Arc<P>);
                impl<P: NativePort> UnaryService<proto::TxStatusRequest> for Method<P> {
                    type Response = proto::TxStatusResponse;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::TxStatusRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.tx_status(request.into_inner())
                                .await
                                .map(Response::new)
                                .map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.v1.Rtdb/Query" => {
                struct Method<P>(Arc<P>);
                impl<P: NativePort> UnaryService<proto::QueryRequest> for Method<P> {
                    type Response = ArrowFrame;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::QueryRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.query(request.into_inner())
                                .await
                                .map(Response::new)
                                .map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.v1.Rtdb/Changes" => {
                struct Method<P>(Arc<P>);
                impl<P: NativePort> UnaryService<proto::ChangesRequest> for Method<P> {
                    type Response = ArrowFrame;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, request: Request<proto::ChangesRequest>) -> Self::Future {
                        let port = Arc::clone(&self.0);
                        Box::pin(async move {
                            port.changes(request.into_inner())
                                .await
                                .map(Response::new)
                                .map_err(map_err)
                        })
                    }
                }
                Box::pin(async move {
                    let mut grpc = Grpc::new(ProstCodec::default());
                    Ok(grpc.unary(Method(port), req).await)
                })
            }
            "/rtdb.v1.Rtdb/Capabilities" => {
                struct Method<P>(Arc<P>);
                impl<P: NativePort> UnaryService<rtdb_wire::data::v1::Empty> for Method<P> {
                    type Response = Capabilities;
                    type Future = BoxFuture<std::result::Result<Response<Self::Response>, Status>>;
                    fn call(&mut self, _request: Request<rtdb_wire::data::v1::Empty>) -> Self::Future {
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
                    Code::new("rtdb.native-api/unimplemented", Kind::Unsupported),
                    "Unknown rtdb.v1.Rtdb RPC method",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

/// Multiplexes assembled gRPC services (`rtdb.v1`, `rtdb.data.v1`, `rtdb.cell.v1`, Flight SQL)
/// onto one HTTP/2 listener by gRPC path prefix. An unassembled service is absent.
#[derive(Clone, Default)]
pub struct GrpcPathRouter<N, D, C, F> {
    pub native: Option<N>,
    pub data: Option<D>,
    pub cell: Option<C>,
    pub flight_sql: Option<F>,
}

impl<N, D, C, F> Service<http::Request<Body>> for GrpcPathRouter<N, D, C, F>
where
    N: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone + Send + 'static,
    N::Future: Send + 'static,
    D: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone + Send + 'static,
    D::Future: Send + 'static,
    C: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone + Send + 'static,
    C::Future: Send + 'static,
    F: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone + Send + 'static,
    F::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let path = req.uri().path();
        if path.starts_with("/rtdb.v1.Rtdb/")
            && let Some(mut svc) = self.native.clone()
        {
            return Box::pin(svc.call(req));
        }
        if path.starts_with("/rtdb.data.v1.Data/")
            && let Some(mut svc) = self.data.clone()
        {
            return Box::pin(svc.call(req));
        }
        if path.starts_with("/rtdb.cell.v1.Cell/")
            && let Some(mut svc) = self.cell.clone()
        {
            return Box::pin(svc.call(req));
        }
        if path.starts_with("/arrow.flight.protocol.FlightService/")
            && let Some(mut svc) = self.flight_sql.clone()
        {
            return Box::pin(svc.call(req));
        }
        Box::pin(async move {
            let status = status_from_anomaly(&Anomaly::from_code(
                Code::new("rtdb.native-api/service-absent", Kind::Unsupported),
                "Requested gRPC service is not assembled on this listener",
            ));
            Ok(status.into_http())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct StubNative;
    #[async_trait]
    impl NativePort for StubNative {
        async fn transact(&self, _: proto::TransactRequest) -> Result<proto::TransactionReceipt> {
            Ok(proto::TransactionReceipt::default())
        }
        async fn tx_status(&self, _: proto::TxStatusRequest) -> Result<proto::TxStatusResponse> {
            Ok(proto::TxStatusResponse::default())
        }
        async fn query(&self, _: proto::QueryRequest) -> Result<ArrowFrame> {
            Ok(ArrowFrame::default())
        }
        async fn changes(&self, _: proto::ChangesRequest) -> Result<ArrowFrame> {
            Ok(ArrowFrame::default())
        }
    }

    #[tokio::test]
    async fn unassembled_service_in_router_returns_unimplemented_with_rtdb_error_bin() {
        let native = NativeGrpcService::new(Arc::new(StubNative));
        let mut router = GrpcPathRouter {
            native: Some(native.clone()),
            data: Option::<NativeGrpcService<StubNative>>::None,
            cell: Option::<NativeGrpcService<StubNative>>::None,
            flight_sql: Option::<NativeGrpcService<StubNative>>::None,
        };
        let req = http::Request::builder()
            .uri("/rtdb.cell.v1.Cell/Heads")
            .body(Body::empty())
            .unwrap();
        let resp = router.call(req).await.unwrap();
        assert!(resp.headers().contains_key(rtdb_wire::error_codec::ERROR_BIN_HEADER));
    }
}
