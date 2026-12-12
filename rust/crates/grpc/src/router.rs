//! Dispatches the services assembled on one HTTP/2 listener by gRPC service name.

use std::{
    collections::BTreeMap, convert::Infallible, future::Future, pin::Pin,
    task::{Context, Poll},
};

use rtdb_value::error::Anomaly;
use rtdb_wire::grpc::pool::{FAMILY_RELAY_CAPABILITIES_PATH, FAMILY_SCAN_PATH, authorized_pool_feature};
use tonic::{body::Body, server::NamedService};
use tower::{Service, util::BoxCloneSyncService};

use crate::{admission::AdmittedService, origin::{CellIngressConnection, routed_origin_refused, take_routed_client}, server::ConnectionExtensions};

type HttpService = BoxCloneSyncService<http::Request<Body>, http::Response<Body>, Infallible>;
type Response = Result<http::Response<Body>, Infallible>;

#[derive(Clone, Default)]
pub struct GrpcPathRouter {
    services: BTreeMap<&'static str, HttpService>,
}

impl GrpcPathRouter {
    pub fn register_admitted(&mut self, service: AdmittedService) {
        self.insert(service.name(), BoxCloneSyncService::new(service));
    }

    /// Register the Flight service, which performs admission inside its session protocol.
    pub fn register_flight<S, E>(&mut self, service: S)
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService + Clone + Send + Sync + 'static,
        S::Future: Send + 'static,
        E: Clone + Send + Sync + 'static,
    {
        let gated = tower::service_fn(move |request: http::Request<Body>| {
            let mut service = service.clone();
            async move {
                match require_egress::<E>(request.extensions()) {
                    Ok(_) => service.call(request).await,
                    Err(status) => Ok(status.into_http()),
                }
            }
        });
        self.insert(S::NAME, BoxCloneSyncService::new(gated));
    }

    fn insert(&mut self, name: &'static str, service: HttpService) {
        assert!(self.services.insert(name, service).is_none(), "duplicate gRPC service {name}");
    }
}

impl<B> Service<http::Request<B>> for GrpcPathRouter
where
    B: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    B::Error: Into<tonic::codegen::StdError>,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Response> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        if let Some(ConnectionExtensions(extensions)) = request.extensions_mut().remove::<ConnectionExtensions>() {
            request.extensions_mut().extend(extensions);
        }
        let ingress = request.extensions_mut().remove::<CellIngressConnection>();
        if matches!(request.uri().path(), FAMILY_SCAN_PATH | FAMILY_RELAY_CAPABILITIES_PATH) && ingress.is_none() {
            return Box::pin(async { Ok(routed_origin_refused().into_http()) });
        }
        match take_routed_client(request.headers_mut(), ingress) {
            Ok(Some(origin)) if origin.authorized_pool.is_some() && authorized_pool_feature(request.uri().path()).is_none() => {
                return Box::pin(async { Ok(routed_origin_refused().into_http()) });
            }
            Ok(Some(origin)) => { request.extensions_mut().insert(origin); }
            Ok(None) => {}
            Err(status) => return Box::pin(async move { Ok(status.into_http()) }),
        }
        let service = request.uri().path().strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .and_then(|(name, _)| self.services.get(name));
        match service.cloned() {
            Some(mut service) => service.call(request.map(Body::new)),
            None => Box::pin(async {
                let status = rtdb_wire::grpc::anomaly(Anomaly::from_code(
                    crate::errors::SERVICE_ABSENT,
                    "Requested gRPC service is not assembled on this listener",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

/// Obtain the transport's answer-egress fence before serving a data request.
pub fn require_egress<E: Send + Sync + 'static>(extensions: &http::Extensions) -> Result<&E, tonic::Status> {
    extensions.get().ok_or_else(|| rtdb_wire::grpc::anomaly(Anomaly::from_code(
        crate::errors::MISSING_EGRESS,
        "The request has no answer-egress fence",
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct Fence;

    #[derive(Clone)]
    struct FlightProbe;

    impl NamedService for FlightProbe {
        const NAME: &'static str = "arrow.flight.protocol.FlightService";
    }

    impl Service<http::Request<Body>> for FlightProbe {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = std::future::Ready<Response>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<Body>) -> Self::Future {
            std::future::ready(Ok(http::Response::new(Body::empty())))
        }
    }

    #[tokio::test]
    async fn unassembled_service_in_router_returns_unimplemented_with_rtdb_error_bin() {
        let mut router = GrpcPathRouter::default();
        router.register_flight::<_, Fence>(FlightProbe);
        for path in ["/rtdb.cell.v1.Cell/Heads", "/arrow.flight.protocol.FlightServiceOther/Handshake"] {
            let request = http::Request::builder().uri(path).body(Body::empty()).unwrap();
            let response = router.call(request).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "12");
            assert!(response.headers().contains_key("rtdb-error-bin"));
        }
        let mut flight = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/Handshake")
            .body(Body::empty())
            .unwrap();
        flight.extensions_mut().insert(Fence);
        assert!(!router.call(flight).await.unwrap().headers().contains_key("rtdb-error-bin"));
    }

    #[tokio::test]
    async fn every_flight_rpc_refuses_a_request_without_an_egress_fence() {
        let mut router = GrpcPathRouter::default();
        router.register_flight::<_, Fence>(FlightProbe);
        for method in [
            "Handshake", "ListFlights", "GetFlightInfo", "PollFlightInfo", "GetSchema",
            "DoGet", "DoPut", "DoExchange", "DoAction", "ListActions",
        ] {
            let request = http::Request::builder()
                .uri(format!("/{}/{method}", FlightProbe::NAME))
                .body(Body::empty())
                .unwrap();
            let response = router.call(request).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "7", "{method}");
            let status = tonic::Status::from_header_map(response.headers()).unwrap();
            let anomaly = rtdb_wire::grpc::decode_status_anomaly(&status).unwrap();
            assert_eq!(anomaly.kind, rtdb_value::error::Kind::Forbidden(
                rtdb_value::error::ForbiddenKind::PermissionDenied,
            ), "{method}");
            assert_eq!(anomaly.effect(), rtdb_value::error::OutcomeEffect::NotApplied, "{method}");
            assert_eq!(anomaly.message.as_deref(), Some("The request has no answer-egress fence"));
        }
    }

    #[tokio::test]
    async fn a_cross_pool_origin_cannot_reach_flight_session_admission() {
        let mut router = GrpcPathRouter::default();
        router.register_flight::<_, Fence>(FlightProbe);
        let mut request = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/Handshake")
            .body(Body::empty())
            .unwrap();
        let target = "owner".to_owned().try_into().unwrap();
        let home = "home".to_owned().try_into().unwrap();
        crate::origin::set_routed_client(request.headers_mut(), &target, &home, [7; 32], None);
        request.extensions_mut().insert(CellIngressConnection(target));
        request.extensions_mut().insert(Fence);
        let response = router.call(request).await.unwrap();
        assert_eq!(tonic::Status::from_header_map(response.headers()).unwrap().code(), tonic::Code::PermissionDenied);
    }

}
