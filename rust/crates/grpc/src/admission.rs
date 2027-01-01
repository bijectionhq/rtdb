//! The one admission in front of every gRPC service on the shared HTTP/2 listener (Pass N §2 `Admission`, §3.3).
//!
//! The listener's accepted connection publishes its [`RequestOrigin`] as tonic connect info, so every request carries it in
//! its extensions. [`Admission`] reads it with the request's `authorization` header, logs
//! the caller in once, reserves the call's memory and inserts the resulting [`Admitted`] into the request extensions.
//! A [`Route::Public`] path answers public verification material: it reads no credential and logs no caller in, and its
//! handler finds a [`PublicCall`] instead, which carries no principal.
//! Session protocols acquire a pending place before decoding, then exchange it for a caller's share after authentication.

use std::{convert::Infallible, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

use rtdb_auth::{Authenticator, Principal, PolicyLookup};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::{Monotonic, Tick, WallClock};
use rtdb_value::{ending::{Stop, WriteState}, error::{Anomaly, Overload}};
use rtdb_wire::grpc::anomaly;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tonic::{Status, body::Body, server::NamedService};
use tower::{Layer, Service};

use rtdb_auth::bearer::BearerAdmission;

#[path = "admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

pub use admission_step::Route;
use admission_step::{ConnectionRefusal, Seat};

use super::{
    deadline,
    login::{self, Credentials, LoginPlaces},
    origin::{DelegationMode, RequestOrigin, parse_delegation, routed_origin_refused},
    request_body::{DecodeMemory, RequestMemory},
    status::stopped,
};

type BoxFuture<T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'static>>;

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
        admission_step::require_admission(request.extensions().get::<Self>().cloned())
            .map_err(|_| Status::internal("The call reached its handler unadmitted"))
    }

    pub fn bind_table_read<'a>(
        mut self, database: &str, tables: impl Iterator<Item = &'a rtdb_domain::typed_tables::TableName>,
    ) -> Result<Self, Status> {
        self.principal = self.principal.bind_table_read(database, tables, &self.memory).map_err(anomaly)?;
        Ok(self)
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
        crate::refusal_step::by_statement_time(self.end.map(|end| end.stop))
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
        admission_step::require_admission(request.extensions().get::<Self>().cloned())
            .map_err(|_| Status::internal("The call reached its handler unadmitted"))
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    /// Cancelled when the listener stops or the last holder of the call's admission drops.
    pub fn cancellation(&self) -> &CancellationToken {
        &self.scope.cancellation
    }
}

pub use rtdb_auth::admission::{ActorShare, ActorShares, actor_shares};

/// What admission inserts for one call: a logged-in caller, or a public call with none.
enum Entered {
    Caller(Admitted),
    Public(PublicCall),
}

/// One listener's limits from the first request headers through authenticated execution.
pub struct CallLimits {
    permits: Arc<Semaphore>,
    /// The places of calls that need no credential: a quarter of all of them.
    nameless: Arc<Semaphore>,
    /// Where a caller waits while it is not known. It takes one of `permits` only once it is.
    logins: LoginPlaces,
    shares: Arc<ActorShares>,
}

impl CallLimits {
    pub fn new(total: usize, auth: &Authenticator, bearers: bool) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(total)),
            nameless: Arc::new(Semaphore::new(admission_step::nameless_places(total))),
            logins: LoginPlaces::new(total),
            shares: actor_shares(total, auth, bearers),
        }
    }

    pub fn logins(&self) -> &LoginPlaces { &self.logins }

    pub fn check_capacity(&self) -> Result<(), Status> {
        if admission_step::has_capacity(self.permits.available_permits()) { Ok(()) } else { Err(full()) }
    }

    pub fn place(&self) -> Result<OwnedSemaphorePermit, Status> {
        Arc::clone(&self.permits).try_acquire_owned().map_err(|_| full())
    }

    pub fn share(&self, principal: &Principal) -> Result<ActorShare, Status> {
        self.shares.take(principal.receipt_owner().into_bytes()).ok_or_else(|| {
            anomaly(Anomaly::overloaded(Overload::Connections, "The caller's share of the concurrent calls is in use"))
        })
    }

    fn nameless(&self) -> Result<OwnedSemaphorePermit, Status> {
        Arc::clone(&self.nameless).try_acquire_owned()
            .map_err(|_| anomaly(Anomaly::overloaded(Overload::Connections, "The concurrent calls without a caller are in use")))
    }

    fn nameless_place(&self, route: Route) -> Result<Option<OwnedSemaphorePermit>, Status> {
        admission_step::is_stranger(route).then(|| self.nameless()).transpose()
    }

    /// A protocol that must decode before authenticating holds this place until it can identify the caller.
    pub fn pending(&self, headers: &http::HeaderMap, memory: &Arc<MemoryBudget>) -> Result<PendingCall, Status> {
        self.check_capacity()?;
        let place = self.nameless()?;
        let header_bytes = header_space(headers);
        let reservation = memory.reserve(header_bytes).map_err(anomaly)?;
        Ok(PendingCall { header_bytes, held: Arc::new(std::sync::Mutex::new(Some((place, reservation)))) })
    }
}

fn full() -> Status { anomaly(Anomaly::overloaded(Overload::Connections, "The concurrent-call limit is reached")) }

type PendingResources = (OwnedSemaphorePermit, Arc<MemoryReservation>);

#[derive(Clone)]
pub struct PendingCall {
    pub header_bytes: usize,
    held: Arc<std::sync::Mutex<Option<PendingResources>>>,
}

impl PendingCall {
    pub fn identified(&self) {
        self.held.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take();
    }
}

struct Inner {
    authenticator: Arc<Authenticator>,
    bearers: Option<BearerAdmission>,
    memory: Arc<MemoryBudget>,
    watch_memory: Arc<MemoryBudget>,
    limits: CallLimits,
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

/// The bounded memory scope every watch session of one listener shares.
pub const WATCH_MEMORY_BYTES: usize = 256 * 1024 * 1024;

impl AdmissionLayer {
    /// `trust_roots` absent: the listener admits no capability chain. `cancellation` stops every admitted call.
    pub fn new(
        authenticator: Arc<Authenticator>,
        trust_roots: Option<Arc<dyn PolicyLookup>>,
        memory: &Arc<MemoryBudget>,
        clock: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        cancellation: CancellationToken,
        maximum_concurrent_calls: usize,
    ) -> Self {
        let limits = CallLimits::new(maximum_concurrent_calls, &authenticator, trust_roots.is_some());
        Self(Arc::new(Inner {
            bearers: trust_roots.map(|roots| BearerAdmission::new(Arc::clone(&authenticator), roots)),
            authenticator,
            memory: Arc::clone(memory),
            watch_memory: memory.scope_with_limit(WATCH_MEMORY_BYTES),
            limits,
            unadmitted: RequestMemory::unadmitted(memory, rtdb_wire::limits::MAX_MESSAGE_BYTES),
            clock,
            wall,
            cancellation,
        }))
    }

    /// The chain admission a call reuses for a further chain it presents (a watch subscription's).
    pub fn bearers(&self) -> Option<&BearerAdmission> {
        self.0.bearers.as_ref()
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
        let admitted = self.layer(service);
        AdmittedService(Arc::new(move |request| admitted.answer(request)), S::NAME)
    }

    fn initial_place(
        &self, seat: Seat, origin: &RequestOrigin, routed: bool,
    ) -> Result<(&Arc<MemoryBudget>, Option<OwnedSemaphorePermit>), Status> {
        let inner = &self.0;
        Ok(match seat {
            Seat::Watch if admission_step::watch_refused(origin.proof.is_keyed(), origin.relayed, routed) =>
                return Err(Status::permission_denied("A watch session requires a direct TLS client certificate")),
            Seat::Watch => (&inner.watch_memory, None),
            Seat::Now => (&inner.memory, Some(inner.limits.place()?)),
            // Nobody is logged in for a call that could not run.
            Seat::AfterLogin => { inner.limits.check_capacity()?; (&inner.memory, None) }
        })
    }

    async fn admission(&self, headers: &http::HeaderMap, origin: Option<&RequestOrigin>, route: Route) -> Result<Entered, Status> {
        let inner = &self.0;
        let origin = self.origin_for(origin, route)?;
        let delegation = parse_delegation(headers)?;
        let seat = admission_step::seat(route);
        let (memory, permit) = self.initial_place(seat, &origin, delegation.is_some())?;
        let reservation = memory.reserve(header_space(headers)).map_err(|error| memory_refused(route, error))?;
        let nameless = inner.limits.nameless_place(route)?;
        let scope = |permit| Arc::new(CallScope {
            cancellation: inner.cancellation.child_token(),
            _reservation: reservation,
            _permit: permit,
            _nameless: nameless,
        });
        if let Seat::Now = seat {
            return Ok(Entered::Public(PublicCall { memory: Arc::clone(memory), decoded: DecodeMemory::new(memory), scope: scope(permit) }));
        }
        let credentials = Credentials::parse(headers)?;
        let logging_in = self.log_in(&origin, credentials);
        let principal = inner.cancellation.run_until_cancelled(inner.limits.logins().run(origin.remote, logging_in)).await
            .ok_or_else(|| Status::unavailable("The listener is stopping"))??;
        let (share, permit) = self.caller_place(seat, &principal)?;
        let scope = scope(permit);
        let routed_delivery = admission_step::routes_answers(
            delegation.map(|mode| (mode == DelegationMode::Forward, mode == DelegationMode::IsolatedWatch)),
        );
        Ok(Entered::Caller(Admitted { principal, origin, routed_delivery, memory: Arc::clone(memory), decoded: DecodeMemory::new(memory), scope, end: None, _share: share }))
    }

    fn caller_place(&self, seat: Seat, principal: &Principal) -> Result<(Option<Arc<ActorShare>>, Option<OwnedSemaphorePermit>), Status> {
        if !admission_step::needs_share(seat) { return Ok((None, None)); }
        Ok((Some(Arc::new(self.0.limits.share(principal)?)), Some(self.0.limits.place()?)))
    }

    /// The connection of a call, once `route` may be called over it.
    fn origin_for(&self, origin: Option<&RequestOrigin>, route: Route) -> Result<RequestOrigin, Status> {
        let origin = admission_step::accepted_origin(self.0.cancellation.is_cancelled(), origin).map_err(|why| match why {
            ConnectionRefusal::Stopping => Status::unavailable("The listener is stopping"),
            ConnectionRefusal::Missing => Status::unavailable("The call arrived on no accepted connection"),
        })?;
        if admission_step::wrong_origin(route, origin.authorized_pool.is_some(), origin.relayed) {
            return Err(routed_origin_refused());
        }
        if admission_step::relay_refused(route, origin.relayed) {
            return Err(Status::permission_denied("The peer relay serves only data reads and writer calls"));
        }
        Ok(origin.clone())
    }

    async fn log_in(&self, origin: &RequestOrigin, credentials: Credentials<'_>) -> Result<Arc<Principal>, Status> {
        let inner = &self.0;
        let peer = origin.remote.map(|address| address.ip().to_string());
        match &credentials {
            Credentials::Bearer(token) => match login::bearer_route(origin.listener.require_secret_transport(), inner.bearers.as_ref()) {
                login::BearerRoute::Refused(error) => Err(login::auth_error(error)),
                login::BearerRoute::MissingIssuer => Err(login::unauthenticated("No database issuer configured")),
                login::BearerRoute::Check(issuer) => issuer.admit(token.as_bytes(), inner.wall.now()).await.map_err(login::auth_error),
            },
            _ => login::configured(&inner.authenticator, origin.listener, origin.proof, &credentials, peer.as_deref(), "gRPC").await,
        }
    }

    /// The admission of a call that ends at `end`, which also ends its login.
    async fn entered(
        &self, headers: &http::HeaderMap, origin: Option<&RequestOrigin>, route: Route, end: Option<deadline::CallEnd>,
    ) -> Result<Entered, Status> {
        let clock = self.0.clock.as_ref();
        let logging_in = self.admission(headers, origin, route);
        let Some(end) = end else { return logging_in.await };
        let unsent = || Err(anomaly(stopped(end.stop, WriteState::NotSent)));
        if end.has_come(clock) { return unsent(); }
        deadline::before(clock, end.at, logging_in).await.unwrap_or_else(unsent)
    }

    /// `request` as its handler gets it: with what admission found, and with its messages charged to the memory that admitted it.
    fn carrying(&self, mut request: http::Request<Body>, entered: Entered, route: Route, end: Option<deadline::CallEnd>) -> http::Request<Body> {
        let mut request = match entered {
            Entered::Caller(mut admitted) => {
                admitted.end = end;
                let memory = RequestMemory::admitted(admitted.memory());
                request.extensions_mut().insert(admitted);
                memory.meter(request, admission_step::is_watch(route), Arc::clone(&self.0.clock))
            }
            Entered::Public(call) => {
                request.extensions_mut().insert(call);
                self.0.unadmitted.meter(request, false, Arc::clone(&self.0.clock))
            }
        };
        let caller = request.extensions().get::<Admitted>().map(|call| &call.decoded);
        let public = request.extensions().get::<PublicCall>().map(|call| &call.decoded);
        if let Some(decoded) = admission_step::decoder_for(caller, public).cloned() {
            request.extensions_mut().insert(decoded);
        }
        request
    }
}

/// What the headers of a call are charged.
fn header_space(headers: &http::HeaderMap) -> usize {
    headers.iter().fold(4096, |bytes, (name, value)| admission_step::header_bytes(bytes, name.as_str().len(), value.len()))
}

fn memory_refused(route: Route, error: Anomaly) -> Status {
    anomaly(if admission_step::is_watch(route) {
        Anomaly::overloaded(Overload::WatchSessionBytes, "The watch-session memory limit is reached")
    } else {
        error
    })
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

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        self.answer(request)
    }
}

impl<S> Admission<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible> + AdmittedRoutes + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    fn answer(&self, request: http::Request<Body>) -> BoxFuture<Result<http::Response<Body>, Infallible>> {
        let layer = self.layer.clone();
        let mut inner = self.inner.clone();
        Box::pin(async move {
            let path = request.uri().path();
            let route = match admission_step::admission_path(S::route(path)) {
                admission_step::AdmissionPath::Admit(route) => route,
                admission_step::AdmissionPath::PassThrough => return inner.call(request).await,
            };
            if rtdb_buggify::buggify!("grpc::delay_rpc_admission") {
                rtdb_effects::yield_now().await;
            }
            let end = match deadline::of_request(&request, inner.statement_time(path), layer.0.clock.as_ref()) {
                Ok(end) => end,
                Err(status) => return Ok(S::refusal(path, status).into_http()),
            };
            let entered = match layer.entered(request.headers(), request.extensions().get::<RequestOrigin>(), route, end).await {
                Ok(entered) => entered,
                Err(status) => return Ok(S::refusal(path, status).into_http()),
            };
            let timed = end.map(|end| (end, S::write_state(path)));
            let served = inner.call(layer.carrying(request, entered, route, end));
            let Some((end, write)) = timed else { return served.await };
            deadline::within(Arc::clone(&layer.0.clock), end.at, move || S::stopped(end.stop, write), served).await
        })
    }
}

type Dispatch = dyn Fn(http::Request<Body>) -> BoxFuture<Result<http::Response<Body>, Infallible>> + Send + Sync;

/// A gRPC service as the listener serves it: behind its admission.
/// Only the handler that runs a call needs a private clone. Router copies share the dispatch function.
#[derive(Clone)]
pub struct AdmittedService(Arc<Dispatch>, &'static str);

impl AdmittedService {
    /// Flight admits inside its session protocol after the listener meters its first message.
    pub(crate) fn flight<F>(service: impl Fn(http::Request<Body>) -> F + Send + Sync + 'static, name: &'static str) -> Self
    where
        F: std::future::Future<Output = Result<http::Response<Body>, Infallible>> + Send + 'static,
    {
        Self(Arc::new(move |request| -> BoxFuture<_> { Box::pin(service(request)) }), name)
    }
}

impl rtdb_grpc_transport::router::RoutedService for AdmittedService {
    fn name(&self) -> &'static str {
        self.1
    }
}

impl Service<http::Request<Body>> for AdmittedService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        (self.0)(request)
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use rtdb_auth::AuthConfig;
    use rtdb_crypto::ConnectionProof;

    use super::*;

    #[test]
    fn missing_admissions_are_handler_wiring_errors() {
        let request = tonic::Request::new(());
        assert_eq!(Admitted::of(&request).err().unwrap().code(), tonic::Code::Internal);
        assert_eq!(PublicCall::of(&request).err().unwrap().code(), tonic::Code::Internal);
    }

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
            assert_eq!(request.extensions().get::<DecodeMemory>().is_some(), admitted || public);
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

    #[tokio::test]
    async fn pending_calls_leave_headroom_and_release_on_identification_or_drop() {
        let limits = layer().await;
        let pending = || limits.0.limits.pending(&http::HeaderMap::new(), &limits.0.memory);
        let first = pending().unwrap();
        assert!(pending().is_err());
        first.identified();
        drop(pending().unwrap());
        assert!(pending().is_ok());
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
    async fn dispatch_clones_only_the_handler_that_runs_the_call() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counted(Arc<AtomicUsize>);

        impl Clone for Counted {
            fn clone(&self) -> Self {
                self.0.fetch_add(1, Ordering::Relaxed);
                Self(Arc::clone(&self.0))
            }
        }

        impl NamedService for Counted {
            const NAME: &'static str = Probe::NAME;
        }

        impl AdmittedRoutes for Counted {
            fn route(path: &str) -> Option<Route> { Probe::route(path) }
            fn write_state(path: &str) -> WriteState { Probe::write_state(path) }
            fn statement_time(&self, path: &str) -> Option<Duration> { Probe.statement_time(path) }
        }

        impl Service<http::Request<Body>> for Counted {
            type Response = http::Response<Body>;
            type Error = Infallible;
            type Future = BoxFuture<Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> { Probe.poll_ready(cx) }
            fn call(&mut self, request: http::Request<Body>) -> Self::Future { Probe.call(request) }
        }

        let clones = Arc::new(AtomicUsize::new(0));
        let service = layer().await.admit(Counted(Arc::clone(&clones)));
        let mut a = service.clone();
        let mut b = service.clone();
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        let first = a.call(timed("/t.T/Read", "1S"));
        let second = b.call(request("/t.T/Public", false, ConnectionProof::Anonymous));
        assert_eq!(clones.load(Ordering::Relaxed), 2);
        assert!(public(&second.await.unwrap()));
        assert!(admitted(&first.await.unwrap()));
    }

    #[tokio::test]
    async fn a_trusted_login_is_admitted_and_reaches_the_service() {
        let mut service = layer().await.admit(Probe);
        let response = service.call(request("/t.T/Read", false, ConnectionProof::Anonymous)).await.unwrap();
        assert!(admitted(&response));
    }

    fn timed(path: &str, timeout: &str) -> http::Request<Body> {
        let mut request = request(path, false, ConnectionProof::Anonymous);
        request.headers_mut().insert(rtdb_wire::grpc::TIMEOUT_HEADER, timeout.parse().unwrap());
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
                hanging.headers_mut().insert(rtdb_wire::grpc::TIMEOUT_HEADER, timeout.parse().unwrap());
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
    async fn a_request_without_credentials_or_cert_uses_trust_rule_when_matched_and_is_refused_otherwise() {
        let mut local = layer().await.admit(Probe);
        let mut loopback_bare = request("/t.T/Read", false, ConnectionProof::Anonymous);
        loopback_bare.headers_mut().remove("authorization");
        assert!(admitted(&local.call(loopback_bare).await.unwrap()), "Method::Trust without credentials admits loopback");

        let mut remote_bare = request("/t.T/Read", false, ConnectionProof::Anonymous);
        remote_bare.headers_mut().remove("authorization");
        remote_bare.extensions_mut().get_mut::<RequestOrigin>().unwrap().remote = Some(SocketAddr::from(([192, 0, 2, 1], 9)));
        let refused = local.call(remote_bare).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
        assert_eq!(refused.headers().get("grpc-status").unwrap(), &(tonic::Code::Unauthenticated as i32).to_string());

        let memory = MemoryBudget::new(1 << 24);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
            Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let mut password_service = AdmissionLayer::new(
            auth, None, &memory, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), CancellationToken::new(), 4,
        ).admit(Probe);
        let mut password_bare = request("/t.T/Read", false, ConnectionProof::Anonymous);
        password_bare.headers_mut().remove("authorization");
        let refused = password_service.call(password_bare).await.unwrap();
        assert!(refused.headers().get("x-admitted").is_none());
        assert_eq!(refused.headers().get("grpc-status").unwrap(), &(tonic::Code::Unauthenticated as i32).to_string());
    }

    #[tokio::test]
    async fn mtls_certificate_takes_precedence_over_trust_and_unrecognized_cert_is_refused() {
        use std::collections::BTreeMap;
        use rtdb_auth::{AccountIncarnation, Grants, LocalAccount, Method, MethodRule, PasswordHash};

        let key = [0x5au8; 32];
        let mtls_user = format!("mtls-{}", "5a".repeat(32));
        let hash = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
        let memory = MemoryBudget::new(1 << 24);
        let auth = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::from([(mtls_user.clone(), LocalAccount::new(hash, AccountIncarnation::new([1; 16]).unwrap()))]),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: Grants::new(),
            },
            Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let layer = AdmissionLayer::new(
            auth, None, &memory, rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), CancellationToken::new(), 4,
        );
        let keyed_origin = RequestOrigin {
            proof: ConnectionProof::Keyed(key),
            listener: rtdb_auth::ListenerAuth::Tls,
            remote: Some(SocketAddr::from(([127, 0, 0, 1], 9))),
            relayed: false,
            authorized_pool: None,
        };
        let Entered::Caller(caller) = layer.admission(&http::HeaderMap::new(), Some(&keyed_origin), Route::Ordinary).await.ok().unwrap() else {
            panic!("expected caller");
        };
        assert_eq!(caller.principal().user_id(), Some(mtls_user.as_str()));

        let unknown_origin = RequestOrigin { proof: ConnectionProof::Keyed([0x99; 32]), ..keyed_origin };
        let refused = layer.admission(&http::HeaderMap::new(), Some(&unknown_origin), Route::Ordinary).await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::Unauthenticated);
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
    async fn a_bearer_without_an_issuer_is_refused() {
        let mut service = layer().await.admit(Probe);
        let mut chained = request("/t.T/Read", false, ConnectionProof::Anonymous);
        chained.headers_mut().insert("authorization", "Bearer invalid".parse().unwrap());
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
        chained.headers_mut().insert("authorization", "Bearer invalid".parse().unwrap());
        let answered = service.call(chained).await.unwrap();
        assert!(public(&answered) && !admitted(&answered), "a wrong password or an unadmittable chain is never read");
    }

    #[tokio::test]
    async fn a_public_call_is_direct_and_under_the_concurrent_call_limit() {
        let layer = layer().await;
        let mut service = layer.admit(Probe);
        let relayed = service.call(request("/t.T/Public", true, ConnectionProof::Anonymous)).await.unwrap();
        assert!(relayed.headers().get("x-public").is_none(), "the peer relay needs a data read or writer call");

        let held: Vec<_> = (0..4).map(|_| Arc::clone(&layer.0.limits.permits).try_acquire_owned().unwrap()).collect();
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
        let permits: Vec<_> = (0..4).map(|_| Arc::clone(&layer.0.limits.permits).try_acquire_owned().unwrap()).collect();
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
        assert_eq!(layer.0.limits.permits.available_permits(), 1, "the refused call returned its place");
        held.pop();
        assert!(layer.admission(call.headers(), Some(&origin), Route::Ordinary).await.is_ok());
        drop(held);
        assert_eq!(layer.0.limits.shares.holders(), 0);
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
            let mut login = Box::pin(layer.0.limits.logins.run(remote, std::future::pending::<Result<(), Status>>()));
            assert!(login.as_mut().now_or_never().is_none());
            login
        }).into_iter().collect();
        assert_eq!(layer.0.limits.permits.available_permits(), 4);
        let admitted = layer.admission(call.headers(), Some(&origin), Route::Ordinary).await;
        assert!(admitted.is_ok(), "a caller that waits for nothing is admitted beside them");
        assert_eq!(layer.0.limits.permits.available_permits(), 3);
    }

    #[tokio::test]
    async fn the_only_account_has_every_place() {
        let memory = MemoryBudget::new(1 << 24);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
            Arc::clone(&memory), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let total = |bearers| {
            let shares = actor_shares(4, &auth, bearers);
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
        for route in [Route::Public, Route::FamilyMember, Route::Ordinary, Route::Read, Route::Writer, Route::Watch] {
            let refusal = layer.admission(request.headers(), Some(&origin), route).await.err().unwrap();
            assert_eq!(refusal.code(), tonic::Code::PermissionDenied, "{route:?}");
        }
    }

    #[tokio::test]
    async fn only_a_pool_member_asks_about_a_family_member() {
        let layer = layer().await;
        let mut origin = RequestOrigin { proof: ConnectionProof::Keyed([7; 32]), ..RequestOrigin::default() };
        let request = request("/t.T/Read", false, origin.proof);
        let refused = layer.admission(request.headers(), Some(&origin), Route::FamilyMember).await.err().unwrap();
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);

        origin.relayed = true;
        assert!(matches!(layer.admission(&http::HeaderMap::new(), Some(&origin), Route::FamilyMember).await,
            Ok(Entered::Public(_))));
    }

    #[tokio::test]
    async fn admission_refuses_duplicate_non_ascii_and_unknown_delegation_headers() {
        let layer = layer().await;
        let call = request("/t.T/Read", false, ConnectionProof::Anonymous);
        let origin = call.extensions().get::<RequestOrigin>().cloned().unwrap();

        let mut unknown = call.headers().clone();
        unknown.insert(crate::origin::DELEGATION_HEADER, "bogus".parse().unwrap());
        assert_eq!(
            layer.admission(&unknown, Some(&origin), Route::Ordinary).await.err().unwrap().code(),
            tonic::Code::InvalidArgument,
        );

        let mut duplicate = call.headers().clone();
        duplicate.append(crate::origin::DELEGATION_HEADER, "forward".parse().unwrap());
        duplicate.append(crate::origin::DELEGATION_HEADER, "forward".parse().unwrap());
        assert_eq!(
            layer.admission(&duplicate, Some(&origin), Route::Ordinary).await.err().unwrap().code(),
            tonic::Code::InvalidArgument,
        );

        let mut non_ascii = call.headers().clone();
        non_ascii.insert(crate::origin::DELEGATION_HEADER, http::HeaderValue::from_bytes(&[0xfe]).unwrap());
        assert_eq!(
            layer.admission(&non_ascii, Some(&origin), Route::Ordinary).await.err().unwrap().code(),
            tonic::Code::InvalidArgument,
        );

        let mut valid = call.headers().clone();
        valid.insert(crate::origin::DELEGATION_HEADER, "forward".parse().unwrap());
        let Entered::Caller(caller) = layer.admission(&valid, Some(&origin), Route::Ordinary).await.ok().unwrap() else {
            panic!("expected caller");
        };
        assert!(caller.routed_delivery());
    }
}
