//! The one admission in front of every gRPC service on the shared HTTP/2 listener (Pass N §2 `Admission`, §3.3).
//!
//! The listener's accepted connection publishes its [`RequestOrigin`] as tonic connect info, so every request carries it in
//! its extensions. [`Admission`] reads it with the request's `authorization` and `x-rtdb-capability-chain` headers, logs
//! the caller in once, reserves the call's memory and inserts the resulting [`Admitted`] into the request extensions.
//! A [`Route::Public`] path answers public verification material: it reads no credential and logs no caller in, and its
//! handler finds a [`PublicCall`] instead, which carries no principal.
//! A service is reachable on the listener only as an [`AdmittedService`], which only [`AdmissionLayer::admit`] builds,
//! so no gRPC service is served un-admitted. Flight SQL keeps its own session admission and is not wrapped;
//! the router ends its calls at their deadline.

use std::{convert::Infallible, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

use rtdb_auth::{Authenticator, Principal, TrustRootLookup};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, shares::{Share, Shares}};
use logkeeper_contract::effects::{Monotonic, Tick, WallClock};
use rtdb_value::{ending::{Stop, WriteState}, error::{Anomaly, Overload}};
use rtdb_wire::grpc::anomaly;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::{Status, body::Body, server::NamedService};
use tower::{Layer, Service, util::BoxCloneSyncService};

use rtdb_auth::chain::ChainAdmission;

use super::{
    deadline,
    login::{self, Credentials, LoginPlaces},
    origin::{GATEWAY_RELAY_WITNESS_HEADER, ISOLATED_WATCH_FORWARD, RequestOrigin, routed_origin_refused},
    request_body::{DecodeMemory, RequestMemory},
    status::stopped,
};

type BoxFuture<T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'static>>;

/// How admission treats one RPC path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Route {
    /// A call that needs no connection credential. Its handler either reads public material or forwards a statement
    /// that carries its own authority. It uses the ordinary concurrent-call limit.
    Public,
    /// A signed same-pool exchange or a client-authenticated family member exchange.
    FamilyMember,
    /// A private ingress probe of the target listener's family relay feature.
    FamilyRelayCapabilities,
    /// A call a direct client makes, under the concurrent-call limit.
    Ordinary,
    /// A data read, which a pool member may also relay on its client's behalf.
    Read,
    /// A writer call, which a pool member may also relay on its client's behalf.
    Writer,
    /// A live change feed that verifies cross-pool owner scope and placement in its handler.
    /// A pool member may also use the existing same-pool writer relay.
    OwnerChanges,
    /// A sealed change feed that verifies cross-pool owner scope and placement in its handler.
    OwnerSealedChanges,
    /// A long-lived watch session: a direct keyed TLS connection only, charged to the bounded watch memory scope and
    /// outside the concurrent-call limit.
    Watch,
}

/// The routes a gRPC service serves, and how it renders an admission refusal.
pub trait AdmittedRoutes {
    /// The route of `path`; `None` for a path the service does not serve, which it answers itself.
    fn route(path: &str) -> Option<Route>;

    /// The status an admission refusal of `path` answers with on this service's wire.
    fn refusal(_path: &str, status: Status) -> Status {
        status
    }

    /// How far the write of a call of `path` may be, once its handler had the request.
    fn write_state(path: &str) -> WriteState;

    /// How long the statement of a call of `path` may run on this node; `None` for no limit, and for a call that runs no
    /// statement, such as a watch or a feed.
    fn statement_time(&self, path: &str) -> Option<Duration>;

    /// The status of a call that `stop` ended while its write stood at `write`.
    fn stopped(stop: Stop, write: WriteState) -> Status {
        anomaly(stopped(stop, write))
    }
}

/// One admitted call: who it is for, the connection it arrived on, and the memory and cancellation it runs under.
/// Only [`Admission`] builds one; a handler reads it from its request extensions with [`Admitted::of`].
#[derive(Clone)]
pub struct Admitted {
    principal: Arc<Principal>,
    origin: RequestOrigin,
    routed_delivery: bool,
    memory: Arc<MemoryBudget>,
    decoded: DecodeMemory,
    scope: Arc<CallScope>,
    /// When the call ends, and what ends it.
    end: Option<deadline::CallEnd>,
    /// The caller's place among its own calls; a watch session has none.
    _share: Option<Arc<ActorShare>>,
}

struct CallScope {
    cancellation: CancellationToken,
    _reservation: Arc<MemoryReservation>,
    _permit: Option<OwnedSemaphorePermit>,
    _nameless: Option<OwnedSemaphorePermit>,
}

impl Drop for CallScope {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

impl Admitted {
    /// The admission of the call `request` carries; a request that reached a handler without one is a wiring fault.
    pub fn of<T>(request: &tonic::Request<T>) -> Result<Self, Status> {
        request.extensions().get::<Self>().cloned().ok_or_else(|| Status::internal("The call reached its handler unadmitted"))
    }

    pub fn principal(&self) -> &Arc<Principal> {
        &self.principal
    }

    pub fn origin(&self) -> RequestOrigin {
        self.origin.clone()
    }

    /// Whether a gateway routes this call's answers, so each answer is fenced by a routed cutoff.
    pub fn routed_delivery(&self) -> bool {
        self.routed_delivery
    }

    /// When the call ends: at the `grpc-timeout` that its caller states, or once the time that this node gives it has run
    /// out. The admission ends the call then; a handler reads it to answer more exactly, and to hand the rest of the time on.
    pub fn deadline(&self) -> Option<Tick> {
        self.end.map(|end| end.at)
    }

    /// Whether [`Self::deadline`] is the time that this node gives the call, and not the one that its caller states.
    pub fn ends_by_node_time(&self) -> bool {
        self.end.is_some_and(|end| matches!(end.stop, Stop::StatementTime))
    }

    /// The memory scope the call charges: the node's, or the bounded watch scope for a watch session.
    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    /// Cancelled when the listener stops or the last holder of the call's admission drops.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.scope.cancellation
    }
}

/// The memory and cancellation of an admitted [`Route::Public`] call.
/// [`AdmissionLayer`] constructs it without a principal.
#[derive(Clone)]
pub struct PublicCall {
    memory: Arc<MemoryBudget>,
    decoded: DecodeMemory,
    scope: Arc<CallScope>,
}

impl PublicCall {
    /// The public admission `request` carries; a request that reached a handler without one is a wiring fault.
    pub fn of<T>(request: &tonic::Request<T>) -> Result<Self, Status> {
        request.extensions().get::<Self>().cloned().ok_or_else(|| Status::internal("The call reached its handler unadmitted"))
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    /// Cancelled when the listener stops or the last holder of the call's admission drops.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.scope.cancellation
    }
}

impl DecodeMemory {
    /// Where the messages of the call with these `extensions` are charged: the memory that admitted it, until its handler ends.
    pub fn of(extensions: &http::Extensions) -> Self {
        extensions.get::<Admitted>().map(|call| &call.decoded)
            .or_else(|| extensions.get::<PublicCall>().map(|call| &call.decoded))
            .cloned().unwrap_or_else(Self::alone)
    }
}

/// The calls each actor has in flight, by its receipt namespace.
pub type ActorShares = Shares<[u8; 32]>;
/// The shares of `total` places among the actors that can log in. One has every place where no other can: a single
/// account, and no trust roots by which a capability chain could name somebody else.
pub fn actor_shares(total: usize, authenticator: &Authenticator, chains: bool) -> Arc<ActorShares> {
    if !chains && authenticator.has_one_account() { ActorShares::of_one(total) } else { ActorShares::of(total) }
}

/// One call's place in its actor's share.
pub type ActorShare = Share<[u8; 32]>;

/// What admission inserts for one call: a logged-in caller, or a public call with none.
enum Entered {
    Caller(Admitted),
    Public(PublicCall),
}

struct Inner {
    authenticator: Arc<Authenticator>,
    chains: Option<ChainAdmission>,
    memory: Arc<MemoryBudget>,
    watch_memory: Arc<MemoryBudget>,
    permits: Arc<Semaphore>,
    /// The places of calls that need no credential: a quarter of all of them.
    nameless: Arc<Semaphore>,
    /// Where a caller waits while it is not known. It takes one of `permits` only once it is.
    logins: LoginPlaces,
    shares: Arc<ActorShares>,
    /// Where the messages of public calls and family exchanges are charged while they arrive.
    unadmitted: RequestMemory,
    /// Tells when a call has reached its end.
    clock: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    cancellation: CancellationToken,
}

/// The admission installed once in front of the gRPC services of one listener.
#[derive(Clone)]
pub struct AdmissionLayer(Arc<Inner>);

/// The largest message a public call or a family exchange is expected to bring.
const UNADMITTED_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// The bounded memory scope every watch session of one listener shares.
pub const WATCH_MEMORY_BYTES: usize = 256 * 1024 * 1024;

impl AdmissionLayer {
    /// `trust_roots` absent: the listener admits no capability chain. `cancellation` stops every admitted call.
    pub fn new(
        authenticator: Arc<Authenticator>,
        trust_roots: Option<Arc<dyn TrustRootLookup>>,
        memory: &Arc<MemoryBudget>,
        clock: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        cancellation: CancellationToken,
        maximum_concurrent_calls: usize,
    ) -> Self {
        let shares = actor_shares(maximum_concurrent_calls, &authenticator, trust_roots.is_some());
        Self(Arc::new(Inner {
            chains: trust_roots.map(|roots| ChainAdmission::new(Arc::clone(&authenticator), roots)),
            authenticator,
            memory: Arc::clone(memory),
            watch_memory: memory.scope_with_limit(WATCH_MEMORY_BYTES),
            permits: Arc::new(Semaphore::new(maximum_concurrent_calls)),
            nameless: Arc::new(Semaphore::new(maximum_concurrent_calls.div_ceil(4))),
            logins: LoginPlaces::new(maximum_concurrent_calls),
            shares,
            unadmitted: RequestMemory::unadmitted(memory, UNADMITTED_MESSAGE_BYTES),
            clock,
            wall,
            cancellation,
        }))
    }

    /// The chain admission a call reuses for a further chain it presents (a watch subscription's).
    pub fn chains(&self) -> Option<&ChainAdmission> {
        self.0.chains.as_ref()
    }

    /// `service` behind this admission, as the one form a gRPC service is served in.
    pub fn admit<S>(&self, service: S) -> AdmittedService
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + AdmittedRoutes
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        AdmittedService(BoxCloneSyncService::new(self.layer(service)), S::NAME)
    }

    async fn admission(&self, headers: &http::HeaderMap, origin: Option<&RequestOrigin>, route: Route) -> Result<Entered, Status> {
        let inner = &self.0;
        if inner.cancellation.is_cancelled() {
            return Err(Status::unavailable("The listener is stopping"));
        }
        let origin = origin.cloned().ok_or_else(|| Status::unavailable("The call arrived on no accepted connection"))?;
        if origin.authorized_pool.is_some() && !matches!(route, Route::OwnerChanges | Route::OwnerSealedChanges | Route::FamilyMember | Route::FamilyRelayCapabilities) {
            return Err(routed_origin_refused());
        }
        if route == Route::FamilyMember && !origin.relayed && origin.authorized_pool.is_none() {
            return Err(routed_origin_refused());
        }
        if origin.relayed && !matches!(route, Route::Read | Route::Writer | Route::OwnerChanges | Route::FamilyMember) {
            return Err(Status::permission_denied("The peer relay serves only data reads and writer calls"));
        }
        let delivery_route = headers.get(GATEWAY_RELAY_WITNESS_HEADER);
        let public = route == Route::Public || route == Route::FamilyRelayCapabilities
            || (route == Route::FamilyMember && origin.relayed
                && !headers.contains_key(rtdb_auth::CAPABILITY_CHAIN_HEADER));
        let full = || anomaly(Anomaly::overloaded(Overload::Connections, "The concurrent-call limit is reached"));
        let place = || Arc::clone(&inner.permits).try_acquire_owned().map_err(|_| full());
        let (memory, permit) = match route {
            Route::Watch => {
                if !origin.proof.is_keyed() || origin.relayed || delivery_route.is_some() {
                    return Err(Status::permission_denied("A watch session requires a direct TLS client certificate"));
                }
                (&inner.watch_memory, None)
            }
            _ if public => (&inner.memory, Some(place()?)),
            Route::Public | Route::Ordinary | Route::Read | Route::Writer | Route::OwnerChanges | Route::OwnerSealedChanges | Route::FamilyMember | Route::FamilyRelayCapabilities => {
                // Nobody is logged in for a call that could not run.
                if inner.permits.available_permits() == 0 { return Err(full()); }
                (&inner.memory, None)
            }
        };
        let header_bytes = headers.iter().fold(4096usize, |bytes, (key, value)| {
            bytes.saturating_add(key.as_str().len().saturating_add(value.len()).saturating_mul(16))
        });
        let reservation = memory.reserve(header_bytes).map_err(|error| anomaly(match route {
            Route::Watch => Anomaly::overloaded(Overload::WatchSessionBytes, "The watch-session memory limit is reached"),
            Route::Public | Route::Ordinary | Route::Read | Route::Writer | Route::OwnerChanges | Route::OwnerSealedChanges | Route::FamilyMember | Route::FamilyRelayCapabilities => error,
        }))?;
        // Nobody can be held to a share of what a stranger may call, so all of it together leaves places to the
        // callers who log in and to the pool members.
        let stranger = matches!(route, Route::Public | Route::FamilyRelayCapabilities);
        let nameless = stranger.then(|| Arc::clone(&inner.nameless).try_acquire_owned()).transpose()
            .map_err(|_| anomaly(Anomaly::overloaded(Overload::Connections, "The concurrent calls without a caller are in use")))?;
        let scope = |permit| Arc::new(CallScope {
            cancellation: inner.cancellation.child_token(),
            _reservation: reservation,
            _permit: permit,
            _nameless: nameless,
        });
        if public {
            return Ok(Entered::Public(PublicCall { memory: Arc::clone(memory), decoded: DecodeMemory::new(memory), scope: scope(permit) }));
        }
        let credentials = Credentials::parse(headers)?;
        let chain = login::capability_chain(headers)?;
        let peer = origin.remote.map(|address| address.ip().to_string());
        let logging_in = async {
            match chain {
                Some(raw) => {
                    let chains = inner.chains.as_ref()
                        .ok_or_else(|| login::unauthenticated("capability chains require configured trust roots"))?;
                    login::admit_chain(
                        &inner.authenticator, origin.listener, &credentials, peer.as_deref(), "gRPC",
                        chains, raw, origin.proof, inner.wall.now(),
                    ).await
                }
                None if credentials.raw().is_none() => Err(login::unauthenticated("Pool requests require their own credentials")),
                None => login::configured(&inner.authenticator, origin.listener, &credentials, peer.as_deref(), "gRPC").await,
            }
        };
        let principal = inner.cancellation.run_until_cancelled(inner.logins.run(origin.remote, logging_in)).await
            .ok_or_else(|| Status::unavailable("The listener is stopping"))??;
        let (share, permit) = match route {
            Route::Watch => (None, None),
            _ => {
                let share = inner.shares.take(principal.receipt_namespace().into_bytes()).ok_or_else(|| {
                    anomaly(Anomaly::overloaded(Overload::Connections, "The caller's share of the concurrent calls is in use"))
                })?;
                (Some(Arc::new(share)), Some(place()?))
            }
        };
        let scope = scope(permit);
        let routed_delivery = delivery_route.is_some_and(|value| value == "forward" || value == ISOLATED_WATCH_FORWARD);
        Ok(Entered::Caller(Admitted { principal, origin, routed_delivery, memory: Arc::clone(memory), decoded: DecodeMemory::new(memory), scope, end: None, _share: share }))
    }
}

impl<S> Layer<S> for AdmissionLayer {
    type Service = Admission<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Admission { layer: self.clone(), inner }
    }
}

/// One gRPC service behind the listener's admission.
#[derive(Clone)]
pub struct Admission<S> {
    layer: AdmissionLayer,
    inner: S,
}

impl<S> Service<http::Request<Body>> for Admission<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + AdmittedRoutes + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, mut request: http::Request<Body>) -> Self::Future {
        let layer = self.layer.clone();
        let mut inner = self.inner.clone();
        Box::pin(async move {
            let Some(route) = S::route(request.uri().path()) else { return inner.call(request).await };
            if rtdb_effects::buggify!("grpc::delay_rpc_admission") {
                rtdb_effects::yield_now().await;
            }
            let path = request.uri().path().to_owned();
            let refused = |status| Ok(S::refusal(&path, status).into_http());
            let clock = Arc::clone(&layer.0.clock);
            let end = match deadline::of_request(&request, inner.statement_time(&path), clock.as_ref()) {
                Ok(end) => end,
                Err(status) => return refused(status),
            };
            let unsent = |stop| Err(anomaly(stopped(stop, WriteState::NotSent)));
            let admitted = if let Some(end) = end.filter(|end| end.has_come(clock.as_ref())) {
                unsent(end.stop)
            } else {
                let logging_in = layer.admission(request.headers(), request.extensions().get::<RequestOrigin>(), route);
                match end {
                    None => logging_in.await,
                    Some(end) => deadline::before(clock.as_ref(), end.at, logging_in).await.unwrap_or_else(|| unsent(end.stop)),
                }
            };
            let served = match admitted {
                Ok(Entered::Caller(mut admitted)) => {
                    admitted.end = end;
                    let memory = RequestMemory::admitted(admitted.memory());
                    request.extensions_mut().insert(admitted);
                    inner.call(memory.meter(request, route == Route::Watch))
                }
                Ok(Entered::Public(call)) => {
                    request.extensions_mut().insert(call);
                    inner.call(layer.0.unadmitted.meter(request, false))
                }
                Err(status) => return refused(status),
            };
            let Some(end) = end else { return served.await };
            let expired = S::stopped(end.stop, S::write_state(&path));
            deadline::within(clock, end.at, expired, served).await
        })
    }
}

/// A gRPC service as the listener serves it: behind its admission.
#[derive(Clone)]
pub struct AdmittedService(BoxCloneSyncService<http::Request<Body>, http::Response<Body>, Infallible>, &'static str);

impl AdmittedService {
    pub(crate) fn name(&self) -> &'static str {
        self.1
    }
}

impl Service<http::Request<Body>> for AdmittedService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        self.0.call(request)
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use rtdb_auth::AuthConfig;
    use rtdb_crypto::ConnectionProof;

    use super::*;

    /// A service that answers OK with whether it saw an admission, routing `/t.T/Watch` as a watch and `/t.T/Write`
    /// as a writer call.
    #[derive(Clone)]
    struct Probe;

    impl NamedService for Probe {
        const NAME: &'static str = "t.T";
    }

    impl AdmittedRoutes for Probe {
        fn route(path: &str) -> Option<Route> {
            match path {
                "/t.T/Watch" => Some(Route::Watch),
                "/t.T/Write" => Some(Route::Writer),
                "/t.T/Read" => Some(Route::Ordinary),
                "/t.T/DataRead" => Some(Route::Read),
                "/t.T/Public" => Some(Route::Public),
                _ => None,
            }
        }

        fn write_state(path: &str) -> WriteState {
            if path == "/t.T/Write" { WriteState::MaybeHeld } else { WriteState::Reads }
        }

        fn statement_time(&self, path: &str) -> Option<Duration> {
            (path == "/t.T/DataRead").then_some(Duration::from_millis(200))
        }
    }

    impl Service<http::Request<Body>> for Probe {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let admitted = request.extensions().get::<Admitted>().is_some();
            let public = request.extensions().get::<PublicCall>().is_some();
            let hangs = request.headers().contains_key("x-hang");
            Box::pin(async move {
                if hangs { std::future::pending::<()>().await; }
                let mut response = http::Response::new(Body::empty());
                response.headers_mut().insert("x-admitted", if admitted { "1" } else { "0" }.parse().unwrap());
                response.headers_mut().insert("x-public", if public { "1" } else { "0" }.parse().unwrap());
                Ok(response)
            })
        }
    }

    async fn layer() -> AdmissionLayer {
        let memory = MemoryBudget::new(1 << 24);
        let authenticator = Authenticator::open(
            AuthConfig::InsecureLocalRoot, Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        AdmissionLayer::new(authenticator, None, &memory, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), CancellationToken::new(), 4)
    }

    fn request(path: &str, relayed: bool, proof: ConnectionProof) -> http::Request<Body> {
        let mut request = http::Request::builder().uri(path).body(Body::empty()).unwrap();
        request.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
        request.extensions_mut().insert(RequestOrigin {
            proof,
            listener: rtdb_auth::ListenerAuth::from_tls(proof.is_keyed()),
            remote: Some(SocketAddr::from(([127, 0, 0, 1], 9))),
            relayed,
            authorized_pool: None,
        });
        request
    }

    fn admitted(response: &http::Response<Body>) -> bool {
        response.headers().get("x-admitted").is_some_and(|value| value == "1")
    }

    #[tokio::test]
    async fn password_admission_uses_transport_tls_without_requiring_a_client_certificate() {
        let memory = MemoryBudget::new(1 << 24);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
            Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let layer = AdmissionLayer::new(auth, None, &memory, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), CancellationToken::new(), 4);
        let request = http::Request::builder()
            .header("authorization", "Basic cnRkYjpzZWNyZXQ=")
            .body(Body::empty()).unwrap();
        let mut origin = RequestOrigin::default();

        let error = layer.admission(request.headers(), Some(&origin), Route::Ordinary).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("require a TLS listener"));
        origin.listener = rtdb_auth::ListenerAuth::Tls;
        assert!(matches!(layer.admission(request.headers(), Some(&origin), Route::Ordinary).await, Ok(Entered::Caller(_))));
    }

    #[tokio::test]
    async fn a_trusted_login_is_admitted_and_reaches_the_service() {
        let mut service = layer().await.admit(Probe);
        let response = service.call(request("/t.T/Read", false, ConnectionProof::Anonymous)).await.unwrap();
        assert!(admitted(&response));
    }

    fn timed(path: &str, timeout: &str) -> http::Request<Body> {
        let mut request = request(path, false, ConnectionProof::Anonymous);
        request.headers_mut().insert(deadline::GRPC_TIMEOUT_HEADER, timeout.parse().unwrap());
        request
    }

    #[tokio::test]
    async fn a_call_ends_at_its_deadline_and_a_write_never_answers_that_it_did_not_apply() {
        use rtdb_value::error::{InterruptedKind, Kind, OutcomeEffect};

        let mut service = layer().await.admit(Probe);
        for (path, effect) in [("/t.T/Read", OutcomeEffect::NotApplied), ("/t.T/Write", OutcomeEffect::MayHaveApplied)] {
            let mut hanging = timed(path, "200m");
            hanging.headers_mut().insert("x-hang", "1".parse().unwrap());
            let ended = service.call(hanging).await.unwrap();
            let status = Status::from_header_map(ended.headers()).unwrap();
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{path}");
            let error = rtdb_wire::grpc::decode_status_anomaly(&status).unwrap();
            assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
            assert_eq!(error.effect(), effect, "{path}");
        }
    }

    #[tokio::test]
    async fn a_statement_ends_at_the_shorter_of_its_time_and_the_deadline_of_its_call() {
        let mut service = layer().await.admit(Probe);
        for (timeout, code) in [(None, crate::errors::STATEMENT_TIMEOUT), (Some("30S"), crate::errors::STATEMENT_TIMEOUT), (Some("50m"), crate::errors::STATUS_DEADLINE_EXCEEDED)] {
            let mut hanging = request("/t.T/DataRead", false, ConnectionProof::Anonymous);
            if let Some(timeout) = timeout {
                hanging.headers_mut().insert(deadline::GRPC_TIMEOUT_HEADER, timeout.parse().unwrap());
            }
            hanging.headers_mut().insert("x-hang", "1".parse().unwrap());
            let status = Status::from_header_map(service.call(hanging).await.unwrap().headers()).unwrap();
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
            assert_eq!(status.message(), stopped_message(&code));
        }
    }

    fn stopped_message(code: &rtdb_value::error::Code) -> String {
        use rtdb_value::ending::Stop;
        let stop = if *code == crate::errors::STATEMENT_TIMEOUT { Stop::StatementTime } else { Stop::CallDeadline };
        anomaly(stopped(stop, WriteState::Reads)).message().to_owned()
    }

    #[tokio::test]
    async fn a_call_whose_deadline_has_passed_or_cannot_be_read_never_reaches_the_service() {
        let mut service = layer().await.admit(Probe);
        for (timeout, code) in [("0m", tonic::Code::DeadlineExceeded), ("5x", tonic::Code::InvalidArgument)] {
            for path in ["/t.T/Read", "/t.T/Public"] {
                let refused = service.call(timed(path, timeout)).await.unwrap();
                assert!(refused.headers().get("x-admitted").is_none(), "{path} {timeout}");
                assert_eq!(Status::from_header_map(refused.headers()).unwrap().code(), code, "{path} {timeout}");
            }
        }
    }

    #[tokio::test]
    async fn a_path_the_service_does_not_route_passes_through_unadmitted() {
        let mut service = layer().await.admit(Probe);
        let response = service.call(request("/t.T/Other", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(!admitted(&response) && response.headers().get("x-admitted").is_some());
    }

    #[tokio::test]
    async fn a_relayed_connection_serves_only_data_reads_and_writer_calls() {
        let mut service = layer().await.admit(Probe);
        let refused = service.call(request("/t.T/Read", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
        let written = service.call(request("/t.T/Write", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(admitted(&written));
        let read = service.call(request("/t.T/DataRead", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(admitted(&read));
    }

    #[tokio::test]
    async fn a_watch_session_requires_a_keyed_direct_connection() {
        let mut service = layer().await.admit(Probe);
        let refused = service.call(request("/t.T/Watch", false, ConnectionProof::Anonymous)).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
    }

    #[tokio::test]
    async fn a_request_without_credentials_or_chain_is_refused() {
        let mut service = layer().await.admit(Probe);
        let mut bare = request("/t.T/Read", false, ConnectionProof::Anonymous);
        bare.headers_mut().remove("authorization");
        let refused = service.call(bare).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
        assert_eq!(refused.headers().get("grpc-status").unwrap(), &(tonic::Code::Unauthenticated as i32).to_string());
    }

    #[tokio::test]
    async fn a_request_on_no_accepted_connection_is_refused() {
        let mut service = layer().await.admit(Probe);
        let mut orphan = http::Request::builder().uri("/t.T/Read").body(Body::empty()).unwrap();
        orphan.headers_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
        let refused = service.call(orphan).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
    }

    #[tokio::test]
    async fn a_capability_chain_without_trust_roots_is_refused() {
        let mut service = layer().await.admit(Probe);
        let mut chained = request("/t.T/Read", false, ConnectionProof::Anonymous);
        chained.headers_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, "chain".parse().unwrap());
        let refused = service.call(chained).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
    }

    fn public(response: &http::Response<Body>) -> bool {
        response.headers().get("x-public").is_some_and(|value| value == "1")
    }

    #[tokio::test]
    async fn a_public_call_reads_no_credential_and_carries_no_principal() {
        let mut service = layer().await.admit(Probe);
        let mut bare = request("/t.T/Public", false, ConnectionProof::Anonymous);
        bare.headers_mut().remove("authorization");
        let answered = service.call(bare).await.unwrap();
        assert!(public(&answered));
        assert!(!admitted(&answered), "a public call logs no caller in");

        let mut chained = request("/t.T/Public", false, ConnectionProof::Anonymous);
        chained.headers_mut().insert("authorization", "Basic bm9ib2R5Ondyb25n".parse().unwrap());
        chained.headers_mut().insert(rtdb_auth::CAPABILITY_CHAIN_HEADER, "chain".parse().unwrap());
        let answered = service.call(chained).await.unwrap();
        assert!(public(&answered) && !admitted(&answered), "a wrong password or an unadmittable chain is never read");
    }

    #[tokio::test]
    async fn a_public_call_is_direct_and_under_the_concurrent_call_limit() {
        let layer = layer().await;
        let mut service = layer.admit(Probe);
        let relayed = service.call(request("/t.T/Public", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(relayed.headers().get("x-public").is_none(), "the peer relay needs a data read or writer call");

        let held: Vec<_> = (0..4).map(|_| Arc::clone(&layer.0.permits).try_acquire_owned().unwrap()).collect();
        let exhausted = service.call(request("/t.T/Public", false, ConnectionProof::Anonymous)).await.unwrap();
        assert!(exhausted.headers().get("x-public").is_none());
        assert_eq!(exhausted.headers().get("grpc-status").unwrap(), &(tonic::Code::ResourceExhausted as i32).to_string());
        drop(held);
        assert!(public(&service.call(request("/t.T/Public", false, ConnectionProof::Anonymous)).await.unwrap()));
    }

    #[tokio::test]
    async fn an_ordinary_call_finds_no_public_admission() {
        let mut service = layer().await.admit(Probe);
        let response = service.call(request("/t.T/Read", false, ConnectionProof::Anonymous)).await.unwrap();
        assert!(admitted(&response) && !public(&response));
    }

    #[tokio::test]
    async fn admission_preserves_the_budget_that_refused_the_call() {
        use rtdb_wire::grpc::decode_status_anomaly;

        let layer = layer().await;
        let origin = RequestOrigin { proof: ConnectionProof::Keyed([7; 32]), ..RequestOrigin::default() };
        let headers = http::HeaderMap::new();
        let permits: Vec<_> = (0..4).map(|_| Arc::clone(&layer.0.permits).try_acquire_owned().unwrap()).collect();
        let refused = layer.admission(&headers, Some(&origin), Route::Ordinary).await.err().unwrap();
        assert_eq!(decode_status_anomaly(&refused).unwrap().overload(), Some(Overload::Connections));
        drop(permits);

        let _full = layer.0.memory.reserve(layer.0.memory.available_bytes()).unwrap();
        let ordinary = layer.admission(&headers, Some(&origin), Route::Ordinary).await.err().unwrap();
        let error = decode_status_anomaly(&ordinary).unwrap();
        assert_eq!(error.busy_code(), Some("rtdb/memory-budget-exceeded"));
        assert_eq!(error.overload(), None);

        let watch = layer.admission(&headers, Some(&origin), Route::Watch).await.err().unwrap();
        assert_eq!(decode_status_anomaly(&watch).unwrap().overload(), Some(Overload::WatchSessionBytes));
    }

    #[tokio::test]
    async fn one_actor_leaves_places_for_another() {
        use rtdb_wire::grpc::decode_status_anomaly;

        let layer = layer().await;
        let call = request("/t.T/Read", false, ConnectionProof::Anonymous);
        let origin = call.extensions().get::<RequestOrigin>().cloned().unwrap();
        let mut held = Vec::new();
        for _ in 0..3 { held.push(layer.admission(call.headers(), Some(&origin), Route::Ordinary).await.ok().unwrap()); }
        let refused = layer.admission(call.headers(), Some(&origin), Route::Ordinary).await.err().unwrap();
        assert_eq!(decode_status_anomaly(&refused).unwrap().overload(), Some(Overload::Connections));
        assert_eq!(layer.0.permits.available_permits(), 1, "the refused call returned its place");
        held.pop();
        assert!(layer.admission(call.headers(), Some(&origin), Route::Ordinary).await.is_ok());
        drop(held);
        assert_eq!(layer.0.shares.holders(), 0);
    }

    #[tokio::test]
    async fn calls_without_a_caller_leave_places_for_those_who_log_in() {
        let layer = layer().await;
        let call = request("/t.T/Read", false, ConnectionProof::Anonymous);
        let origin = call.extensions().get::<RequestOrigin>().cloned().unwrap();
        let held = layer.admission(&http::HeaderMap::new(), Some(&origin), Route::Public).await.ok().unwrap();
        assert!(layer.admission(&http::HeaderMap::new(), Some(&origin), Route::Public).await.is_err());
        assert!(layer.admission(call.headers(), Some(&origin), Route::Ordinary).await.is_ok());
        drop(held);
        assert!(layer.admission(&http::HeaderMap::new(), Some(&origin), Route::Public).await.is_ok());
    }

    #[tokio::test]
    async fn callers_that_nobody_knows_yet_take_no_place_from_calls() {
        use futures::FutureExt;

        let layer = layer().await;
        let call = request("/t.T/Read", false, ConnectionProof::Anonymous);
        let origin = call.extensions().get::<RequestOrigin>().cloned().unwrap();
        let elsewhere = Some(SocketAddr::from(([192, 0, 2, 1], 9)));
        let _waiting: Vec<_> = [origin.remote, origin.remote, origin.remote, elsewhere].map(|remote| {
            let mut login = Box::pin(layer.0.logins.run(remote, std::future::pending::<Result<(), Status>>()));
            assert!(login.as_mut().now_or_never().is_none());
            login
        }).into_iter().collect();
        assert_eq!(layer.0.permits.available_permits(), 4);
        let admitted = layer.admission(call.headers(), Some(&origin), Route::Ordinary).await;
        assert!(admitted.is_ok(), "a caller that waits for nothing is admitted beside them");
        assert_eq!(layer.0.permits.available_permits(), 3);
    }

    #[tokio::test]
    async fn the_only_account_has_every_place() {
        let memory = MemoryBudget::new(1 << 24);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
            Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let total = |chains| {
            let shares = actor_shares(4, &auth, chains);
            std::iter::from_fn(|| shares.take([0; 32])).collect::<Vec<_>>().len()
        };
        assert_eq!(total(false), 4);
        assert_eq!(total(true), 3, "a capability chain can name another caller");
    }

    #[tokio::test]
    async fn a_cross_pool_origin_requires_a_scoped_handler() {
        let layer = layer().await;
        let origin = RequestOrigin {
            proof: ConnectionProof::Keyed([7; 32]),
            remote: Some(SocketAddr::from(([127, 0, 0, 1], 9))),
            authorized_pool: Some("home".to_owned().try_into().unwrap()),
            ..RequestOrigin::default()
        };
        let request = request("/t.T/Read", false, origin.proof);
        for route in [Route::Public, Route::Ordinary, Route::Read, Route::Writer, Route::Watch] {
            let refusal = layer.admission(request.headers(), Some(&origin), route).await.err().unwrap();
            assert_eq!(refusal.code(), tonic::Code::PermissionDenied, "{route:?}");
        }
    }
    #[tokio::test]
    async fn routed_family_member_requires_the_callers_capability_chain() {
        let layer = layer().await;
        let mut origin = RequestOrigin {
            proof: ConnectionProof::Keyed([7; 32]),
            authorized_pool: Some("home".to_owned().try_into().unwrap()),
            ..RequestOrigin::default()
        };
        let request = request("/t.T/Read", false, origin.proof);
        let refused = layer.admission(&http::HeaderMap::new(), Some(&origin), Route::FamilyMember).await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::Unauthenticated);

        origin.authorized_pool = None;
        let refused = layer.admission(request.headers(), Some(&origin), Route::FamilyMember).await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);

        origin.relayed = true;
        assert!(matches!(layer.admission(&http::HeaderMap::new(), Some(&origin), Route::FamilyMember).await,
            Ok(Entered::Public(_))));
    }

}
