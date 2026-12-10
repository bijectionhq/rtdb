//! Dispatches the services assembled on one HTTP/2 listener by gRPC service name.

use std::{
    collections::BTreeMap, convert::Infallible, future::Future, pin::Pin,
    task::{Context, Poll},
};

use rtdb_value::error::Anomaly;
use tonic::{body::Body, server::NamedService};
use tower::{Service, util::BoxCloneSyncService};

use crate::admission::AdmittedService;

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
    pub fn register_flight<S>(&mut self, service: S)
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService + Clone + Send + Sync + 'static,
        S::Future: Send + 'static,
    {
        self.insert(S::NAME, BoxCloneSyncService::new(service));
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

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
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

#[cfg(test)]
mod tests {
    use super::*;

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
        router.register_flight(FlightProbe);
        for path in ["/rtdb.cell.v1.Cell/Heads", "/arrow.flight.protocol.FlightServiceOther/Handshake"] {
            let request = http::Request::builder().uri(path).body(Body::empty()).unwrap();
            let response = router.call(request).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "12");
            assert!(response.headers().contains_key("rtdb-error-bin"));
        }
        let flight = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/Handshake")
            .body(Body::empty())
            .unwrap();
        assert!(!router.call(flight).await.unwrap().headers().contains_key("rtdb-error-bin"));
    }
}
