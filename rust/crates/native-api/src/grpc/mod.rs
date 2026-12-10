//! `rtdb.v1` (`/rtdb.v1.Rtdb/*`) as a tonic gRPC service through the session ([`NativeService`]), its client
//! ([`NativeClient`]), and the single-listener HTTP/2 gRPC path router (`GrpcPathRouter`, Pass N §3.3).
//!
//! `GrpcPathRouter` routes requests by gRPC service prefix (`/rtdb.v1.Rtdb/`,
//! `/rtdb.data.v1.Data/`, `/rtdb.cell.v1.Cell/`, `/rtdb.admin.v1.Admin/`, or Flight SQL) on one HTTP/2 listener; every gRPC service is served
//! behind the listener's admission (`rtdb_session::admission::grpc`).
//! An unassembled service is absent (`None`) and answers with typed `UNIMPLEMENTED`
//! carrying `rtdb-error-bin` (Amendment 9).

pub fn cursor_expired() -> tonic::Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        rtdb_session::errors::CURSOR_EXPIRED,
        "Resume from a fresh query",
    ))
}

mod changes;
pub mod client;
pub(crate) mod frames;
pub mod query;
pub mod replica;
pub mod session_service;

pub use client::NativeClient;
pub use replica::{ExactReplicaAttachment, ExactReplicaRead, ExactReplicaResolver};
pub use session_service::{MAX_MESSAGE_BYTES, NativeCall, NativeService, Output};

use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Future;
use rtdb_value::error::{Anomaly, Code};
use rtdb_wire::session::v1::{Capabilities, Feature, ServiceLimits};
use tonic::body::Body;
use rtdb_session::admission::grpc::AdmittedService;
use tower::Service;

use session_service::{MAX_CHANGE_GROUPS, MAX_PAGE_ROWS, MAX_WAIT};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// gRPC paths of `rtdb.v1.Rtdb`.
pub mod native_paths {
    pub const SERVICE: &str = "rtdb.v1.Rtdb";
    pub const CAPABILITIES: &str = "/rtdb.v1.Rtdb/Capabilities";
    pub const QUERY: &str = "/rtdb.v1.Rtdb/Query";
    pub const TRANSACT: &str = "/rtdb.v1.Rtdb/Transact";
    pub const TX_STATUS: &str = "/rtdb.v1.Rtdb/TxStatus";
    pub const CHANGES: &str = "/rtdb.v1.Rtdb/Changes";
}

/// The typed `rtdb.session.v1.Capabilities` of `rtdb.v1`: the features it serves and the limits it enforces.
pub fn native_capabilities() -> Capabilities {
    Capabilities {
        features: vec![
            Feature::ExactRead as i32,
            Feature::ChangesProgressOnly as i32,
            Feature::ChangesAppliedPositions as i32,
        ],
        limits: Some(ServiceLimits {
            max_page_rows: MAX_PAGE_ROWS,
            max_change_groups: MAX_CHANGE_GROUPS,
            max_wait_millis: u64::try_from(MAX_WAIT.as_millis()).unwrap_or(u64::MAX),
            min_key_bytes: crate::transact::MIN_KEY_BYTES as u32,
            max_key_bytes: crate::transact::MAX_KEY_BYTES as u32,
            max_row_deadlines: 0,
        }),
    }
}

/// The gRPC services one listener serves beside Flight SQL, each behind the listener's admission. The root assembles
/// what is served; an unassembled service is absent.
#[derive(Clone, Default)]
pub struct GrpcServices {
    pub native: Option<AdmittedService>,
    pub data: Option<AdmittedService>,
    pub cell: Option<AdmittedService>,
    pub admin: Option<AdmittedService>,
}

/// Multiplexes the assembled gRPC services (`rtdb.v1`, `rtdb.data.v1`, `rtdb.cell.v1`, `rtdb.admin.v1`) and Flight SQL
/// onto one HTTP/2 listener by gRPC path prefix. A path of an absent service is answered `UNIMPLEMENTED` with `rtdb-error-bin`.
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
        } else if path.starts_with("/rtdb.admin.v1.Admin/") {
            Some(self.services.admin.clone())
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
                let status = rtdb_wire::grpc::anomaly(Anomaly::from_code(
                    crate::errors::SERVICE_ABSENT,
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
