//! Tonic HTTP/2 `tower::Service` for `rtdb.v1` (`/rtdb.v1.Rtdb/*`), session-backed native
//! service implementation, and single-listener HTTP/2 gRPC path router (`GrpcPathRouter`, Pass N §3.3).
//!
//! `GrpcPathRouter` routes requests by gRPC service prefix (`/rtdb.v1.Rtdb/`,
//! `/rtdb.data.v1.Data/`, `/rtdb.cell.v1.Cell/`, or Flight SQL) on one HTTP/2 listener; every gRPC service is served
//! behind the listener's admission (`rtdb_session::admission::grpc`).
//! An unassembled service is absent (`None`) and answers with typed `UNIMPLEMENTED`
//! carrying `rtdb-error-bin` (Amendment 9).

pub mod changes;
pub mod query;
pub mod replica;
pub mod session_service;

pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver};
pub use session_service::{NativeCall, NativeService, Output};

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::Future;
use rtdb_value::error::{Anomaly, Code, Kind, Result};
use rtdb_wire::session::v1::{ArrowFrame, Capabilities, Feature, ServiceLimits};
use rtdb_wire::v1 as proto;
use tonic::body::Body;
use tonic::server::{Grpc, NamedService, UnaryService};
use tonic::{Request, Response, Status};
use tonic_prost::ProstCodec;
use rtdb_session::admission::grpc::AdmittedService;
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
    async fn transact(&self, request: proto::TransactRequest) -> Result<proto::Receipt>;
    async fn tx_status(&self, request: proto::TxStatusRequest) -> Result<proto::Receipt>;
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
    crate::error::anomaly(anomaly)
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
                    type Response = proto::Receipt;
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
                    type Response = proto::Receipt;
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
                let status = crate::error::anomaly(Anomaly::from_code(
                    Code::new("rtdb.native-api/unimplemented", Kind::Unsupported),
                    "Unknown rtdb.v1.Rtdb RPC method",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

/// The gRPC services one listener serves beside Flight SQL, each behind the listener's admission. The root assembles
/// what is served; an unassembled service is absent.
#[derive(Clone, Default)]
pub struct GrpcServices {
    pub native: Option<AdmittedService>,
    pub data: Option<AdmittedService>,
    pub cell: Option<AdmittedService>,
}

/// Multiplexes the assembled gRPC services (`rtdb.v1`, `rtdb.data.v1`, `rtdb.cell.v1`) and Flight SQL onto one HTTP/2
/// listener by gRPC path prefix. A path of an absent service is answered `UNIMPLEMENTED` with `rtdb-error-bin`.
#[derive(Clone)]
pub struct GrpcPathRouter<F> {
    services: GrpcServices,
    flight_sql: F,
}

impl<F> GrpcPathRouter<F> {
    pub fn new(services: GrpcServices, flight_sql: F) -> Self {
        Self { services, flight_sql }
    }
}

impl<F, B> Service<http::Request<B>> for GrpcPathRouter<F>
where
    F: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + Clone + Send + 'static,
    F::Future: Send + 'static,
    B: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    B::Error: Into<tonic::codegen::StdError>,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let req = req.map(Body::new);
        let path = req.uri().path();
        let admitted = if path.starts_with("/rtdb.v1.Rtdb/") {
            Some(self.services.native.clone())
        } else if path.starts_with("/rtdb.data.v1.Data/") {
            Some(self.services.data.clone())
        } else if path.starts_with("/rtdb.cell.v1.Cell/") {
            Some(self.services.cell.clone())
        } else {
            None
        };
        let flight_sql = path.starts_with("/arrow.flight.protocol.FlightService/");
        match admitted {
            Some(Some(mut service)) => Box::pin(async move { service.call(req).await }),
            None if flight_sql => {
                let mut flight_sql = self.flight_sql.clone();
                Box::pin(async move { flight_sql.call(req).await })
            }
            Some(None) | None => Box::pin(async move {
                let status = crate::error::anomaly(Anomaly::from_code(
                    Code::new("rtdb.native-api/service-absent", Kind::Unsupported),
                    "Requested gRPC service is not assembled on this listener",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unassembled_service_in_router_returns_unimplemented_with_rtdb_error_bin() {
        let flight_sql = tower::service_fn(|_: http::Request<Body>| async {
            Ok::<_, Infallible>(http::Response::new(Body::empty()))
        });
        let mut router = GrpcPathRouter::new(GrpcServices::default(), flight_sql);
        let req = http::Request::builder()
            .uri("/rtdb.cell.v1.Cell/Heads")
            .body(Body::empty())
            .unwrap();
        let resp = router.call(req).await.unwrap();
        assert!(resp.headers().contains_key("rtdb-error-bin"));
        let flight = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/Handshake")
            .body(Body::empty())
            .unwrap();
        assert!(!router.call(flight).await.unwrap().headers().contains_key("rtdb-error-bin"));
    }
}
