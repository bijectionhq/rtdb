//! Dispatches HTTP/2 calls by gRPC service name.

#[path = "router_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_step;

use std::{
    convert::Infallible, future::Future, pin::Pin, sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll},
};

use bijection_effects::Monotonic;
use rtdb_grpc_transport::router::GrpcPathRouter;

use rtdb_value::{ending::WriteState, error::Anomaly};
use rtdb_wire::pool_relay::{authorized_pool_feature, ingress_only_path};
use rtdb_wire::grpc::anomaly;
use tonic::{body::Body, server::NamedService};
use tower::Service;

use crate::{admission::AdmittedService, deadline, egress::AnswerConnection, origin::{CellIngressConnection, RequestOrigin, routed_origin_refused, take_routed_client}, relayed_call::Opening, request_body::RequestMemory, status::{map_status, stopped}};

/// Direct and member-relayed connections carry one client identity.
/// A cell ingress carries a destination, with a separate client identity on each call.
pub(crate) enum ConnectionPeer {
    Client { origin: RequestOrigin, extensions: http::Extensions },
    Ingress(CellIngressConnection),
}

/// Tonic clones the connection info for each multiplexed request.
#[derive(Clone)]
pub(crate) struct ConnectionExtensions(Arc<Connection>);

struct Connection {
    peer: ConnectionPeer,
    answer: AnswerConnection,
}

impl ConnectionExtensions {
    pub(crate) fn new(peer: ConnectionPeer, answer: AnswerConnection) -> Self {
        Self(Arc::new(Connection { peer, answer }))
    }

    fn attach(&self, call: &mut http::Extensions) {
        match &self.0.peer {
            ConnectionPeer::Client { origin, extensions } => {
                if !extensions.is_empty() { call.extend(extensions.clone()); }
                call.insert(origin.clone());
            }
            ConnectionPeer::Ingress(ingress) => { call.insert(ingress.clone()); }
        }
        call.insert(self.0.answer.clone());
    }
}

/// The one call of a relayed session, which every request on its connection carries.
#[derive(Clone)]
pub(crate) struct RelayedCall(Arc<Mutex<Opening>>);

impl RelayedCall {
    pub(crate) fn new() -> Self { Self(Arc::new(Mutex::new(Opening::Unused))) }

    pub(crate) fn takes(&self) -> bool { self.0.lock().unwrap_or_else(PoisonError::into_inner).takes() }
}

type Response = Result<http::Response<Body>, Infallible>;
type Answer = Pin<Box<dyn Future<Output = Response> + Send>>;

/// The Flight methods that prepare, run or read a statement, in the order of [`router_step::Method`].
const STATEMENT_METHODS: [&[u8]; 5] = [b"GetFlightInfo", b"GetSchema", b"DoGet", b"DoPut", b"DoAction"];

#[derive(Clone)]
pub struct ListenerRouter {
    services: Arc<GrpcPathRouter<AdmittedService>>,
    /// Dates the arrival of each call, its end, and what its client leaves unread.
    clock: Arc<dyn Monotonic>,
}

impl ListenerRouter {
    pub fn new(clock: Arc<dyn Monotonic>) -> Self {
        Self { services: Arc::default(), clock }
    }

    pub(crate) fn clock(&self) -> &Arc<dyn Monotonic> { &self.clock }

    pub fn routes(&mut self) -> &mut GrpcPathRouter<AdmittedService> {
        Arc::make_mut(&mut self.services)
    }

    /// Register the Flight service, which performs admission and per-session `statement_timeout` enforcement
    /// inside its session protocol: a request's message arrives before that, charged to `unadmitted`.
    /// The router enforces only the wire `grpc-timeout` deadline header so per-session `SET statement_timeout`
    /// (lower, higher, or `0`) is never defeated by a static router cap.
    pub fn register_flight<S>(&mut self, service: S, unadmitted: RequestMemory)
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService + Clone + Send + Sync + 'static,
        S::Future: Send + 'static,
    {
        let clock = Arc::clone(&self.clock);
        let timed = move |request: http::Request<Body>| {
            flight_answer(service.clone(), unadmitted.clone(), Arc::clone(&clock), request)
        };
        self.routes().register(AdmittedService::flight(timed, S::NAME));
    }

    /// Takes a call only from where its path may be asked, and marks it with the client that another node names for it.
    fn admit<B>(&self, mut request: http::Request<B>) -> Answer
    where
        B: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        B::Error: Into<tonic::codegen::StdError>,
    {
        match admit_origin(&mut request) {
            Ok(()) => self.dispatch(request),
            Err(status) => Box::pin(async move { Ok(status.into_http()) }),
        }
    }

    /// Hands a call to the service that its path names.
    fn dispatch<B>(&self, mut request: http::Request<B>) -> Answer
    where
        B: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        B::Error: Into<tonic::codegen::StdError>,
    {
        match self.services.route(request.uri().path()).cloned() {
            Some(mut service) => {
                let connection = request.extensions_mut().remove::<AnswerConnection>().unwrap_or_default();
                let clock = Arc::clone(&self.clock);
                let call = service.call(request.map(Body::new));
                Box::pin(async move { call.await.map(|response| crate::egress::watch_response(response, connection, clock)) })
            }
            None => Box::pin(async {
                let status = anomaly(Anomaly::from_code(
                    crate::errors::SERVICE_ABSENT,
                    "Requested gRPC service is not assembled on this listener",
                ));
                Ok(status.into_http())
            }),
        }
    }
}

fn admit_origin<B>(request: &mut http::Request<B>) -> Result<(), tonic::Status> {
    let ingress = request.extensions().get::<CellIngressConnection>().cloned();
    if router_step::missing_ingress(ingress_only_path(request.uri().path()), &ingress) {
        return Err(routed_origin_refused());
    }
    if let Some(origin) = take_routed_client(request.headers_mut(), ingress)? {
        if router_step::cross_pool_path_refused(&origin.authorized_pool, authorized_pool_feature(request.uri().path())) {
            return Err(routed_origin_refused());
        }
        request.extensions_mut().insert(origin);
    }
    Ok(())
}

fn flight_deadline(request: &http::Request<Body>, clock: &dyn Monotonic) -> Result<Option<deadline::CallEnd>, tonic::Status> {
    let end = deadline::of_request(request, None, clock).map_err(map_status)?;
    end.map(|end| router_step::flight_start(end, end.has_come(clock))).transpose()
        .map_err(|end| anomaly(stopped(end.stop, WriteState::NotSent)))
}

/// Serves a Flight call until its wire `grpc-timeout` deadline; per-session `statement_timeout` is enforced inside Flight SQL.
async fn flight_answer<S>(
    mut service: S, unadmitted: RequestMemory, clock: Arc<dyn Monotonic>, request: http::Request<Body>,
) -> Response
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>,
{
    let method = router_step::flight_method(request.uri().path().as_bytes(), &STATEMENT_METHODS);
    let end = match flight_deadline(&request, clock.as_ref()) {
        Ok(end) => end,
        Err(status) => return Ok(status.into_http()),
    };
    let served = service.call(unadmitted.meter(request, false, Arc::clone(&clock)));
    match end {
        None => served.await,
        Some(end) => {
            let write = crate::refusal_step::flight_write(router_step::may_write(method));
            deadline::within(clock, end.at, move || anomaly(stopped(end.stop, write)), served).await
        }
    }
}

impl<B> Service<http::Request<B>> for ListenerRouter
where
    B: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
    B::Error: Into<tonic::codegen::StdError>,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Answer;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        if let Some(connection) = request.extensions_mut().remove::<ConnectionExtensions>() {
            connection.attach(request.extensions_mut());
        }
        if request.extensions_mut().remove::<RelayedCall>().is_some_and(|session| !session.takes()) {
            return Box::pin(async {
                Ok(anomaly(Anomaly::from_code(crate::errors::STATUS_FORBIDDEN, "A relayed session carries one call")).into_http())
            });
        }
        self.admit(request)
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use tonic::Status;

    fn unadmitted() -> RequestMemory {
        RequestMemory::unadmitted(&rtdb_budget::memory::MemoryBudget::new(1 << 20), 1 << 16)
    }

    #[derive(Clone, Default)]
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

    #[test]
    fn only_a_final_upload_or_action_segment_may_have_written() {
        use router_step::Method::{DoAction, DoGet, DoPut, GetFlightInfo, GetSchema, Other};

        for (path, expected, write) in [
            ("/rpc/GetFlightInfo", GetFlightInfo, WriteState::Reads),
            ("/rpc/GetSchema", GetSchema, WriteState::Reads),
            ("/DoPut/DoGet", DoGet, WriteState::Reads),
            ("/rpc/DoPut", DoPut, WriteState::MaybeHeld),
            ("/DoGet/DoAction", DoAction, WriteState::MaybeHeld),
            ("DoPut", Other, WriteState::Reads),
            ("/DoAction/", Other, WriteState::Reads),
            ("/rpc/doput", Other, WriteState::Reads),
        ] {
            let method = router_step::flight_method(path.as_bytes(), &STATEMENT_METHODS);
            assert_eq!(method, expected, "{path}");
            assert_eq!(crate::refusal_step::flight_write(router_step::may_write(method)), write, "{path}");
        }
    }

    #[tokio::test]
    async fn direct_connections_cannot_dispatch_peer_directory_calls_even_with_routing_headers() {
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        let pool = rtdb_domain::names::PoolName::try_from("pool-a".to_owned()).unwrap();
        for path in rtdb_wire::peer_paths::DIRECTORY {
            let mut request = http::Request::post(path).body(Body::empty()).unwrap();
            crate::origin::set_routed_client(request.headers_mut(), &pool, &pool, [1; 32], None);
            let refused = router.call(request).await.unwrap();
            assert_eq!(Status::from_header_map(refused.headers()).unwrap().code(), tonic::Code::PermissionDenied);
            let request = http::Request::post(path).body(Body::empty()).unwrap();
            let refused = router.call(request).await.unwrap();
            assert_eq!(Status::from_header_map(refused.headers()).unwrap().code(), tonic::Code::PermissionDenied);

            let mut routed = http::Request::post(path).body(Body::empty()).unwrap();
            routed.extensions_mut().insert(CellIngressConnection::new(pool.clone()));
            crate::origin::set_routed_client(routed.headers_mut(), &pool, &pool, [1; 32], None);
            let dispatched = router.call(routed).await.unwrap();
            assert_eq!(Status::from_header_map(dispatched.headers()).unwrap().code(), tonic::Code::Unimplemented);
        }
    }

    #[tokio::test]
    async fn unassembled_service_in_router_returns_unimplemented_with_rtdb_error_bin() {
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(FlightProbe::default(), unadmitted());
        for path in ["/rtdb.admin.v1.Admin/DatabaseStatus", "/arrow.flight.protocol.FlightServiceOther/Handshake"] {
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

    #[test]
    fn client_calls_receive_the_transport_origin_without_replacing_request_extensions() {
        let origin = RequestOrigin {
            proof: rtdb_crypto::ConnectionProof::Keyed([7; 32]),
            listener: rtdb_auth::ListenerAuth::Tls,
            remote: Some("192.0.2.1:12345".parse().unwrap()),
            ..Default::default()
        };
        let peer = ConnectionPeer::Client { origin: origin.clone(), extensions: http::Extensions::new() };
        let connection = ConnectionExtensions::new(peer, AnswerConnection::default());
        let mut call = http::Extensions::new();
        call.insert(17u32);
        call.insert(RequestOrigin::default());
        connection.attach(&mut call);
        let installed = call.get::<RequestOrigin>().unwrap();
        assert_eq!(installed.listener, origin.listener);
        assert_eq!(installed.proof, origin.proof);
        assert_eq!(installed.remote, origin.remote);
        assert_eq!(call.get::<u32>(), Some(&17));
        assert!(call.get::<CellIngressConnection>().is_none());
    }

    #[test]
    fn multiplexed_ingress_keeps_the_connection_end_and_certifies_each_origin() {
        use rtdb_crypto::ConnectionProof;
        use rtdb_domain::names::PoolName;

        let pool = PoolName::try_from("orders".to_owned()).unwrap();
        let peer = ConnectionPeer::Ingress(CellIngressConnection::new(pool.clone()));
        let answer = AnswerConnection::default();
        let connection = ConnectionExtensions::new(peer, answer.clone());
        let mut ends = Vec::new();
        for key in [[3; 32], [7; 32]] {
            let mut call = http::Request::post(rtdb_wire::rtdb_paths::CHANGES).body(()).unwrap();
            let info = connection.clone();
            assert!(Arc::ptr_eq(&connection.0, &info.0));
            info.attach(call.extensions_mut());
            assert!(call.extensions().get::<RequestOrigin>().is_none());
            assert!(admit_origin(&mut call).is_err());
            crate::origin::set_routed_client(call.headers_mut(), &pool, &pool, key, None);
            admit_origin(&mut call).unwrap();
            assert_eq!(call.extensions().get::<RequestOrigin>().unwrap().proof, ConnectionProof::Keyed(key));
            assert!(call.extensions().get::<CellIngressConnection>().is_some());
            ends.push(call.extensions_mut().remove::<AnswerConnection>().unwrap());
        }
        assert!(ends.iter().all(|end| !end.ended().is_cancelled()));
        answer.ended().cancel();
        assert!(ends.iter().all(|end| end.ended().is_cancelled()));
    }

    #[tokio::test]
    async fn a_relayed_session_carries_one_call_and_every_other_connection_any_number() {
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(FlightProbe::default(), unadmitted());
        let mut refused = async |session: &ConnectionExtensions| {
            let request = http::Request::builder().uri("/arrow.flight.protocol.FlightService/Handshake")
                .extension(session.clone()).body(Body::empty()).unwrap();
            router.call(request).await.unwrap().headers().contains_key("rtdb-error-bin")
        };
        let session = |extensions| ConnectionExtensions::new(
            ConnectionPeer::Client { origin: RequestOrigin::default(), extensions }, AnswerConnection::default(),
        );
        let relayed = || {
            let mut extensions = http::Extensions::new();
            extensions.insert(RelayedCall::new());
            session(extensions)
        };
        let (first, second, direct) = (relayed(), relayed(), session(http::Extensions::new()));
        assert!(!refused(&first).await);
        assert!(refused(&first).await && refused(&first).await);
        assert!(!refused(&second).await, "each session has a call of its own");
        assert!(!refused(&direct).await && !refused(&direct).await);
    }

    #[tokio::test]
    async fn listener_clones_share_the_table_until_a_route_is_registered() {
        let mut original = ListenerRouter::new(rtdb_effects::system::monotonic());
        let mut extended = original.clone();
        assert!(Arc::ptr_eq(&original.services, &extended.services));
        extended.register_flight(FlightProbe, unadmitted());
        assert!(!Arc::ptr_eq(&original.services, &extended.services));
        let mut serving = extended.clone();
        let request = || http::Request::post("/arrow.flight.protocol.FlightService/Handshake").body(Body::empty()).unwrap();
        assert!(original.call(request()).await.unwrap().headers().contains_key("rtdb-error-bin"));
        assert!(!serving.call(request()).await.unwrap().headers().contains_key("rtdb-error-bin"));
        assert!(Arc::ptr_eq(&extended.services, &serving.services));
    }

    #[tokio::test]
    async fn every_flight_method_reaches_the_registered_service() {
        let probe = FlightProbe::default();
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(probe.clone(), unadmitted());
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert_eq!(Service::<http::Request<Body>>::poll_ready(&mut router, &mut cx), Poll::Ready(Ok(())));
        let methods = [
            "Handshake", "ListFlights", "GetFlightInfo", "PollFlightInfo", "GetSchema",
            "DoGet", "DoPut", "DoExchange", "DoAction", "ListActions",
        ];
        for method in methods {
            let request = http::Request::builder()
                .uri(format!("/{}/{method}", FlightProbe::NAME))
                .body(Body::empty())
                .unwrap();
            let response = router.call(request).await.unwrap();
            assert!(!response.headers().contains_key("grpc-status"), "{method}");
        }
    }

    /// Never answers a call.
    #[derive(Clone)]
    struct Hanging;

    impl NamedService for Hanging {
        const NAME: &'static str = FlightProbe::NAME;
    }

    impl Service<http::Request<Body>> for Hanging {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = std::future::Pending<Response>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<Body>) -> Self::Future {
            std::future::pending()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_flight_call_ends_at_its_deadline_and_an_upload_or_action_may_have_applied() {
        use rtdb_value::error::{InterruptedKind, Kind, OutcomeEffect::{MayHaveApplied, NotApplied}};

        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(Hanging, unadmitted());
        for (method, timeout, effect) in [
            ("DoPut", "4S", MayHaveApplied), ("DoAction", "4S", MayHaveApplied), ("DoGet", "4S", NotApplied),
            ("GetFlightInfo", "4S", NotApplied), ("DoPut", "0S", NotApplied),
        ] {
            let request = http::Request::builder()
                .uri(format!("/{}/{method}", Hanging::NAME))
                .header(rtdb_wire::grpc::TIMEOUT_HEADER, timeout)
                .body(Body::empty())
                .unwrap();
            let status = Status::from_header_map(router.call(request).await.unwrap().headers()).unwrap();
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{method} {timeout}");
            let error = rtdb_wire::grpc::decode_status_anomaly(&status).unwrap();
            assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
            assert_eq!(error.effect(), effect, "{method} {timeout}");
        }
        let malformed = http::Request::builder()
            .uri(format!("/{}/DoPut", Hanging::NAME))
            .header(rtdb_wire::grpc::TIMEOUT_HEADER, "5x")
            .body(Body::empty())
            .unwrap();
        let status = Status::from_header_map(router.call(malformed).await.unwrap().headers()).unwrap();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test(start_paused = true)]
    async fn flight_router_enforces_only_wire_grpc_timeout_so_session_statement_timeout_controls_execution() {
        use std::time::Duration;

        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(Hanging, unadmitted());
        let request = |method: &str| http::Request::builder().uri(format!("/{}/{method}", Hanging::NAME)).body(Body::empty()).unwrap();
        for method in ["DoGet", "GetFlightInfo", "DoPut", "Handshake"] {
            let waited = tokio::time::timeout(Duration::from_secs(60), router.call(request(method))).await;
            assert!(waited.is_err(), "{method} must not be killed by a static router cap when no grpc-timeout header is set");
        }
    }

    #[tokio::test]
    async fn only_the_owner_feed_accepts_a_distinct_authorizing_pool() {
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        let target = rtdb_domain::names::PoolName::try_from("owner".to_owned()).unwrap();
        let home = rtdb_domain::names::PoolName::try_from("home".to_owned()).unwrap();
        let feed = rtdb_wire::rtdb_paths::CHANGES;
        let other = format!("{feed}/");
        for (path, authorized, code) in [
            (feed, &home, tonic::Code::Unimplemented),
            (other.as_str(), &home, tonic::Code::PermissionDenied),
            (other.as_str(), &target, tonic::Code::Unimplemented),
        ] {
            let mut request = http::Request::post(path).body(Body::empty()).unwrap();
            request.extensions_mut().insert(CellIngressConnection::new(target.clone()));
            crate::origin::set_routed_client(request.headers_mut(), &target, authorized, [7; 32], None);
            let response = router.call(request).await.unwrap();
            assert_eq!(Status::from_header_map(response.headers()).unwrap().code(), code, "{path}");
        }
    }

    #[tokio::test]
    async fn a_cross_pool_origin_cannot_reach_flight_session_admission() {
        let mut router = ListenerRouter::new(rtdb_effects::system::monotonic());
        router.register_flight(FlightProbe::default(), unadmitted());
        let mut request = http::Request::builder()
            .uri("/arrow.flight.protocol.FlightService/Handshake")
            .body(Body::empty())
            .unwrap();
        let target = "owner".to_owned().try_into().unwrap();
        let home = "home".to_owned().try_into().unwrap();
        crate::origin::set_routed_client(request.headers_mut(), &target, &home, [7; 32], None);
        request.extensions_mut().insert(CellIngressConnection::new(target));
        let response = router.call(request).await.unwrap();
        assert_eq!(tonic::Status::from_header_map(response.headers()).unwrap().code(), tonic::Code::PermissionDenied);
    }
}
