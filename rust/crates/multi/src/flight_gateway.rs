use std::{collections::{HashMap, VecDeque}, convert::Infallible, io, net::IpAddr, pin::Pin, sync::{Arc, Mutex, atomic::{AtomicU64, AtomicUsize, Ordering}}, task::{Context, Poll}, time::Duration};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, HeaderValue, Request, Response, Uri, header};
use http_body_util::{BodyExt, Either, Empty, Full, combinators::UnsyncBoxBody};
use hyper::{body::{Body, Frame, Incoming, SizeHint}, server::conn::http2, service::service_fn};
use hyper_util::{client::legacy::{Client, connect::HttpConnector}, rt::{TokioExecutor, TokioIo, TokioTimer}};
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, MemberId, MemberRecord, MemberRole};
use rtdb_flight_sql::{EXACT_FAILOVER_PRINCIPAL_HEADER, FlightEgress, FlightEgressIo, GATEWAY_ANSWER_DEADLINE_HEADER, FORWARDED_PEER_HEADER, ISOLATED_WATCH_FORWARD, LINKED_STORE_RELEASE, REQUEST_STORE_DRAIN_HEADER, RETAINED_STORE_WATCH_HEADER, STORE_DRAIN_PROOF_HEADER, STORE_RELEASE_HEADER};
use rtdb_storage::sealing::DeliveryDeadline;
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio::{io::{AsyncRead, AsyncWrite}, net::{TcpListener, TcpStream}, sync::{OwnedSemaphorePermit, Semaphore}};
use tokio_rustls::TlsAcceptor;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::Status;
use uuid::Uuid;

use crate::{admin, capability::CellSecret, cipher::Cipher, control, gateway::{DeploymentConnection, DeploymentConnections, GatewayOptions, database_selector}};

const DATABASE_HEADER: &str = "x-xtdb-database";
const REGIONAL_CLIENT_IP: &str = "x-rtdb-regional-client-ip";
const COOKIE: &str = "arrow_flight_session_id";
const ROUTE_CONTEXT: &str = "rtdb.multi/flight-session/v9";
const DRAIN_CONTEXT: &str = "rtdb.multi/flight-store-drain/v3";
const DRAIN_HEADER: &str = "x-rtdb-store-drain-ticket";
const CLOSE_SESSION_FRAME: &[u8] = b"\x00\x00\x00\x00\x0e\x0a\x0cCloseSession";
const FRESH_HEADER: &str = "x-rtdb-fresh-read";
const EXACT_READ_HEADER: &str = "x-rtdb-exact-read";
const EXACT_READ_FAILOVER_HEADER: &str = "x-rtdb-exact-read-failover";
const EXACT_READ_SOURCE_HEADER: &str = "x-rtdb-exact-read-source";
const HANDSHAKE: &str = "/arrow.flight.protocol.FlightService/Handshake";
const DO_ACTION: &str = "/arrow.flight.protocol.FlightService/DoAction";
const DO_GET: &str = "/arrow.flight.protocol.FlightService/DoGet";
const MAXIMUM_HEADER_BYTES: u32 = 8 * 1024;
const MAXIMUM_ROUTE_BYTES: usize = 4096;
const MAXIMUM_FAILOVER_BODY_BYTES: usize = 256 * 1024;
const MAXIMUM_FAILOVER_PEEK_BYTES: usize = 64 * 1024;
const MAXIMUM_FAILOVER_ALIASES: usize = 4096;
const EXACT_REPLICA_REBALANCE_INTERVAL: Duration = Duration::from_millis(500);
const VALIDATION_CACHE_TTL: Duration = Duration::from_millis(200);
const MAXIMUM_VALIDATION_CACHE_ENTRIES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TargetRoute {
    Holder,
    FreshHolder,
    ExactReplica { instance: Uuid },
    ExactHolder,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    name: String,
    deployment: String,
    holder: MemberId,
    epoch: u64,
    address: String,
    route: TargetRoute,
}

impl Target {
    fn acknowledge_route(&self, headers: &mut HeaderMap) {
        match self.route {
            TargetRoute::Holder => {}
            TargetRoute::FreshHolder => {
                headers.insert(FRESH_HEADER, HeaderValue::from_static("1"));
            }
            TargetRoute::ExactReplica { .. } => {
                headers.insert(EXACT_READ_HEADER, HeaderValue::from_static("1"));
                headers.insert(EXACT_READ_SOURCE_HEADER, HeaderValue::from_static("replica"));
            }
            TargetRoute::ExactHolder => {
                headers.insert(EXACT_READ_HEADER, HeaderValue::from_static("1"));
                headers.insert(EXACT_READ_SOURCE_HEADER, HeaderValue::from_static("holder"));
            }
        }
    }

    fn confirm_drain_endpoint(&self, reported: &str) -> std::result::Result<(), Status> {
        if self.address == reported { Ok(()) } else { Err(moved()) }
    }
}

#[derive(Serialize, Deserialize)]
struct SessionRoute {
    target: Target,
    session: Uuid,
    drain_enrolled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exact_failover_principal: Option<String>,
}

#[derive(Clone)]
struct FailoverBinding {
    target: Target,
    session: Uuid,
    recheck_replica_after: Option<tokio::time::Instant>,
}

/// Monitor Object tracking active post-failover `(Target, Uuid)` bindings and
/// debounced holder-to-replica rebalance timers for unmodified Flight clients.
#[derive(Default)]
struct FailoverAliases {
    entries: Mutex<HashMap<Uuid, FailoverBinding>>,
}

impl FailoverAliases {
    fn get(&self, origin: Uuid) -> Option<(Target, Uuid)> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
            .get(&origin)
            .map(|entry| (entry.target.clone(), entry.session))
    }

    fn insert(&self, origin: Uuid, target: Target, session: Uuid) {
        self.insert_at(origin, target, session, tokio::time::Instant::now());
    }

    fn insert_at(&self, origin: Uuid, target: Target, session: Uuid, now: tokio::time::Instant) {
        let recheck_replica_after = (target.route == TargetRoute::ExactHolder)
            .then_some(now + EXACT_REPLICA_REBALANCE_INTERVAL);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if entries.len() >= MAXIMUM_FAILOVER_ALIASES && !entries.contains_key(&origin)
            && let Some(evict) = entries.keys().next().copied()
        {
            entries.remove(&evict);
        }
        entries.insert(origin, FailoverBinding { target, session, recheck_replica_after });
    }

    /// Atomically claims one rebalance probe slot when a failover session is on
    /// `ExactHolder` and its debounce window has elapsed.
    fn take_due_rebalance(&self, origin: Uuid, active_target: &Target, active_session: Uuid, now: tokio::time::Instant) -> bool {
        if active_target.route != TargetRoute::ExactHolder {
            return false;
        }
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries.get_mut(&origin) {
            if entry.target.route != TargetRoute::ExactHolder {
                return false;
            }
            if entry.recheck_replica_after.is_none_or(|due| now >= due) {
                entry.recheck_replica_after = Some(now + EXACT_REPLICA_REBALANCE_INTERVAL);
                return true;
            }
            return false;
        }
        if entries.len() >= MAXIMUM_FAILOVER_ALIASES
            && let Some(evict) = entries.keys().next().copied()
        {
            entries.remove(&evict);
        }
        entries.insert(origin, FailoverBinding {
            target: active_target.clone(),
            session: active_session,
            recheck_replica_after: Some(now + EXACT_REPLICA_REBALANCE_INTERVAL),
        });
        false
    }

    fn remove(&self, origin: Uuid) {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).remove(&origin);
    }
}

#[derive(Serialize, Deserialize)]
struct DrainRoute {
    session: SessionRoute,
    proof: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ValidationKey {
    deployment: String,
    name: String,
    holder: MemberId,
    epoch: u64,
    route: TargetRoute,
}

impl From<&Target> for ValidationKey {
    fn from(target: &Target) -> Self {
        Self {
            deployment: target.deployment.clone(),
            name: target.name.clone(),
            holder: target.holder.clone(),
            epoch: target.epoch,
            route: target.route,
        }
    }
}

struct CachedValidation {
    expires_at: tokio::time::Instant,
    valid_until_ms: i64,
}

/// Monitor Object caching recently validated `(deployment, member)` routes
/// bounded by both wall-clock TTL and `placement_clock` lease expiry, and
/// invalidated immediately on directory change broadcasts or upstream errors.
#[derive(Default)]
struct ValidationCache {
    entries: Mutex<HashMap<ValidationKey, CachedValidation>>,
}

impl ValidationCache {
    fn is_valid(&self, target: &Target, now_instant: tokio::time::Instant, now_ms: i64) -> bool {
        let key = ValidationKey::from(target);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        match entries.get(&key) {
            Some(entry) if now_instant < entry.expires_at && now_ms < entry.valid_until_ms => true,
            Some(_) => {
                entries.remove(&key);
                false
            }
            None => false,
        }
    }

    fn record(&self, target: &Target, now_instant: tokio::time::Instant, now_ms: i64, lease_expires_at_ms: i64) {
        let valid_until_ms = now_ms
            .saturating_add(VALIDATION_CACHE_TTL.as_millis() as i64)
            .min(lease_expires_at_ms);
        if valid_until_ms <= now_ms {
            return;
        }
        let key = ValidationKey::from(target);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if entries.len() >= MAXIMUM_VALIDATION_CACHE_ENTRIES && !entries.contains_key(&key)
            && let Some(evict) = entries.keys().next().cloned()
        {
            entries.remove(&evict);
        }
        entries.insert(key, CachedValidation {
            expires_at: now_instant + VALIDATION_CACHE_TTL,
            valid_until_ms,
        });
    }

    fn invalidate_deployment(&self, deployment: &str) {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
            .retain(|key, _| key.deployment != deployment);
    }

    fn invalidate_target(&self, target: &Target) {
        let key = ValidationKey::from(target);
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
    }

    fn clear(&self) {
        self.entries.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

/// Passive snapshot of Flight SQL gateway routing, caching, and failover counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlightGatewayStats {
    pub validation_cache_hits: u64,
    pub validation_cache_misses: u64,
    pub validation_cache_invalidations: u64,
    pub exact_replica_routes: u64,
    pub exact_holder_routes: u64,
    pub exact_failovers: u64,
    pub exact_replica_rebalances: u64,
}

/// Monitor Object recording lock-free atomic counters for Flight SQL gateway
/// route validation, exact-read offload, failover, and replica rebalancing.
#[derive(Default)]
pub struct FlightGatewayMetrics {
    validation_cache_hits: AtomicU64,
    validation_cache_misses: AtomicU64,
    validation_cache_invalidations: AtomicU64,
    exact_replica_routes: AtomicU64,
    exact_holder_routes: AtomicU64,
    exact_failovers: AtomicU64,
    exact_replica_rebalances: AtomicU64,
}

impl FlightGatewayMetrics {
    pub fn snapshot(&self) -> FlightGatewayStats {
        FlightGatewayStats {
            validation_cache_hits: self.validation_cache_hits.load(Ordering::Relaxed),
            validation_cache_misses: self.validation_cache_misses.load(Ordering::Relaxed),
            validation_cache_invalidations: self.validation_cache_invalidations.load(Ordering::Relaxed),
            exact_replica_routes: self.exact_replica_routes.load(Ordering::Relaxed),
            exact_holder_routes: self.exact_holder_routes.load(Ordering::Relaxed),
            exact_failovers: self.exact_failovers.load(Ordering::Relaxed),
            exact_replica_rebalances: self.exact_replica_rebalances.load(Ordering::Relaxed),
        }
    }

    fn record_cache_hit(&self) { self.validation_cache_hits.fetch_add(1, Ordering::Relaxed); }
    fn record_cache_miss(&self) { self.validation_cache_misses.fetch_add(1, Ordering::Relaxed); }
    fn record_cache_invalidation(&self) { self.validation_cache_invalidations.fetch_add(1, Ordering::Relaxed); }
    fn record_exact_replica_route(&self) { self.exact_replica_routes.fetch_add(1, Ordering::Relaxed); }
    fn record_exact_holder_route(&self) { self.exact_holder_routes.fetch_add(1, Ordering::Relaxed); }
    fn record_exact_failover(&self) { self.exact_failovers.fetch_add(1, Ordering::Relaxed); }
    fn record_exact_replica_rebalance(&self) { self.exact_replica_rebalances.fetch_add(1, Ordering::Relaxed); }
}

struct Router {
    directory: Arc<dyn Directory>,
    control: control::ControlKey,
    secret: Arc<CellSecret>,
    routes: Cipher,
    transport: Client<HttpConnector, RequestBody>,
    connect_timeout: Duration,
    calls: Arc<Semaphore>,
    deployments: Arc<DeploymentConnections>,
    timeout: Duration,
    placement_clock: crate::lease::PlacementClock,
    failover_aliases: FailoverAliases,
    exact_replica_cursor: AtomicUsize,
    validation_cache: ValidationCache,
    metrics: Arc<FlightGatewayMetrics>,
}

/// Owns the dedicated upstream HTTP/2 socket for one isolated Store reply
/// until the downstream response finishes or disconnects.
struct IsolatedUpstream {
    _sender: hyper::client::conn::http2::SendRequest<RequestBody>,
    driver: tokio::task::JoinHandle<()>,
}

impl Drop for IsolatedUpstream {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

struct HeldUpstreamBytes {
    bytes: Bytes,
    _upstream: Arc<IsolatedUpstream>,
}

impl AsRef<[u8]> for HeldUpstreamBytes {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

struct RoutedBody {
    prefetched: VecDeque<Frame<Bytes>>,
    body: Incoming,
    _call: OwnedSemaphorePermit,
    _deployment: DeploymentConnection,
    upstream: Option<Arc<IsolatedUpstream>>,
    deadline: Option<DeliveryDeadline>,
    close_only: bool,
}

impl Body for RoutedBody {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<std::result::Result<Frame<Bytes>, io::Error>>> {
        if self.deadline.is_some_and(|deadline| !deadline.is_live()) {
            self.prefetched.clear();
            self.upstream.take();
            return Poll::Ready(Some(Err(io::Error::new(io::ErrorKind::TimedOut, "The routed Flight answer expired"))));
        }
        if let Some(frame) = self.prefetched.pop_front() {
            return Poll::Ready(Some(Ok(frame)));
        }
        let close_only = self.close_only;
        match Pin::new(&mut self.body).poll_frame(cx) {
            Poll::Ready(None) => {
                self.upstream.take();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(mut frame))) => {
                if close_only && let Some(trailers) = frame.trailers_mut() {
                    strip_session_credentials(trailers);
                }
                let frame = match (frame.into_data(), self.upstream.as_ref()) {
                    (Ok(bytes), Some(upstream)) if !bytes.is_empty() => Frame::data(Bytes::from_owner(HeldUpstreamBytes {
                        bytes,
                        _upstream: Arc::clone(upstream),
                    })),
                    (Ok(bytes), _) => Frame::data(bytes),
                    (Err(frame), _) => frame,
                };
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.upstream.take();
                Poll::Ready(Some(Err(io::Error::other(error))))
            }
            Poll::Pending => Poll::Pending,
        }
    }
    fn is_end_stream(&self) -> bool { self.prefetched.is_empty() && self.body.is_end_stream() }
    fn size_hint(&self) -> SizeHint {
        if self.prefetched.is_empty() { self.body.size_hint() } else { SizeHint::default() }
    }
}

type ProxyBody = Either<Empty<Bytes>, RoutedBody>;
type RequestBody = UnsyncBoxBody<Bytes, io::Error>;

pub async fn serve(listener: TcpListener, directory: Arc<dyn Directory>, options: GatewayOptions, cancellation: CancellationToken) -> Result<()> {
    let secret = &options.capabilities;
    let address = listener.local_addr().map_err(network)?;
    let tls = options.tls.as_ref().map(|config| {
        let mut config = (**config).clone();
        config.alpn_protocols = vec![b"h2".to_vec()];
        TlsAcceptor::from(Arc::new(config))
    });
    if !address.ip().is_loopback() && tls.is_none() {
        return Err(Anomaly::incorrect("rtdb.multi/flight-tls", "A non-loopback Flight SQL gateway requires TLS"));
    }
    if !(1..=Semaphore::MAX_PERMITS).contains(&options.maximum_connections) || options.maximum_connections_per_deployment == 0 {
        return Err(Anomaly::incorrect("rtdb.multi/flight-admission", "Flight SQL gateway admission limits must be positive and supported by the runtime"));
    }

    let mut connector = HttpConnector::new();
    connector.set_connect_timeout(Some(options.control_timeout));
    connector.set_nodelay(true);
    let limit = options.maximum_connections;
    let mut client = Client::builder(TokioExecutor::new());
    client.http2_only(true).retry_canceled_requests(false).pool_timer(TokioTimer::new())
        .pool_max_idle_per_host(1).pool_idle_timeout(Duration::from_secs(30));
    let transport = client.build(connector);
    let metrics = options.flight_metrics.clone().unwrap_or_default();
    let router = Arc::new(Router { directory, control: control::ControlKey(Arc::clone(secret)),
        secret: Arc::clone(secret), routes: secret.flight_session_cipher()?, transport,
        connect_timeout: options.control_timeout,
        calls: Arc::new(Semaphore::new(limit)),
        deployments: Arc::new(DeploymentConnections::new(options.maximum_connections_per_deployment)),
        timeout: options.startup_timeout, placement_clock: options.placement_clock.clone(),
        failover_aliases: FailoverAliases::default(),
        exact_replica_cursor: AtomicUsize::new(0),
        validation_cache: ValidationCache::default(),
        metrics });
    if let Some(load) = &options.load {
        load.observe_flight(limit, router.calls.clone())?;
    }
    let connections = Arc::new(Semaphore::new(limit));
    let tasks = TaskTracker::new();
    let sessions = CancellationToken::new();
    let _cancel_sessions = sessions.clone().drop_guard();
    if let Some(mut changes) = router.directory.deployment_changes() {
        let watch_router = Arc::clone(&router);
        let watch_cancel = cancellation.child_token();
        tasks.spawn(async move {
            loop {
                match watch_cancel.run_until_cancelled(changes.recv()).await {
                    Some(Ok(record)) => {
                        watch_router.validation_cache.invalidate_deployment(&record.id);
                        watch_router.metrics.record_cache_invalidation();
                    }
                    Some(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {
                        watch_router.validation_cache.clear();
                        watch_router.metrics.record_cache_invalidation();
                    }
                    Some(Err(tokio::sync::broadcast::error::RecvError::Closed)) | None => break,
                }
            }
        });
    }
    loop {
        let (stream, remote) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            result = listener.accept() => result.map_err(network)?,
        };
        let Ok(connection) = Arc::clone(&connections).try_acquire_owned() else { continue };
        let (tls, router) = (tls.clone(), Arc::clone(&router));
        let shutdown = cancellation.clone();
        let session = sessions.child_token();
        tasks.spawn(async move {
            let _connection = connection;
            let egress = Arc::new(FlightEgress::default());
            let stream = FlightEgressIo::new(stream, egress.clone());
            let io = async {
                match tls {
                    Some(tls) => {
                        if let Ok(Ok(stream)) = tokio::time::timeout(router.timeout, tls.accept(stream)).await {
                            let regional_proxy = stream.get_ref().1.peer_certificates().is_some_and(|certificates| !certificates.is_empty());
                            serving(stream, remote.ip(), regional_proxy, router, egress, shutdown).await;
                        }
                    }
                    None => serving(stream, remote.ip(), false, router, egress, shutdown).await,
                }
            };
            let _ = session.run_until_cancelled(io).await;
        });
    }
    drop(listener);
    tasks.close();
    if !options.shutdown_grace.is_zero() && tokio::time::timeout(options.shutdown_grace, tasks.wait()).await.is_ok() {
        return Ok(());
    }
    sessions.cancel();
    tasks.wait().await;
    Ok(())
}

async fn serving(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    remote: IpAddr, regional_proxy: bool, router: Arc<Router>, egress: Arc<FlightEgress>, shutdown: CancellationToken,
) {
    let service = service_fn(move |mut request: Request<Incoming>| {
        let router = Arc::clone(&router);
        let egress = Arc::clone(&egress);
        async move {
            let peer = verified_peer(request.headers_mut(), remote, regional_proxy);
            let result = match peer {
                Ok(peer) => router.proxy(request, peer, &egress).await,
                Err(status) => Err(status),
            };
            let response = match result {
                Ok(response) => response,
                Err(status) => status.into_http::<Empty<Bytes>>().map(Either::Left),
            };
            Ok::<_, Infallible>(response)
        }
    });
    let mut http = http2::Builder::new(TokioExecutor::new());
    http.max_header_list_size(MAXIMUM_HEADER_BYTES).max_concurrent_streams(256);
    let connection = http.serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => {}
        _ = shutdown.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

fn verified_peer(headers: &mut HeaderMap, remote: IpAddr, regional_proxy: bool) -> std::result::Result<IpAddr, Status> {
    let forwarded = headers.remove(REGIONAL_CLIENT_IP);
    if !regional_proxy { return Ok(remote); }
    forwarded.as_ref().and_then(|value| value.to_str().ok()).and_then(|value| value.parse().ok())
        .ok_or_else(|| Status::invalid_argument("The authenticated regional proxy must identify its client IP"))
}

impl Router {
    fn decode<T: serde::de::DeserializeOwned>(&self, context: &str, token: &str) -> std::result::Result<T, Status> {
        let invalid = || Status::unauthenticated("Invalid Flight SQL session route");
        if token.len() > MAXIMUM_ROUTE_BYTES { return Err(invalid()); }
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| invalid())?;
        let opened = self.routes.open(context, &bytes).map_err(|_| invalid())?;
        serde_json::from_slice(&opened).map_err(|_| invalid())
    }

    fn encode(&self, context: &str, route: &impl Serialize) -> std::result::Result<String, Status> {
        let bytes = serde_json::to_vec(route).map_err(|_| Status::internal("Invalid Flight SQL route"))?;
        let sealed = self.routes.seal(context, &bytes).map_err(|_| Status::internal("Could not seal the Flight SQL route"))?;
        let token = URL_SAFE_NO_PAD.encode(sealed);
        if token.len() > MAXIMUM_ROUTE_BYTES { return Err(Status::internal("The Flight SQL route exceeds its size limit")); }
        Ok(token)
    }

    async fn first_target(&self, selector: &str, fresh: bool, exact_read: bool) -> std::result::Result<Target, Status> {
        let (name, installation) = database_selector(selector).map_err(|_| Status::invalid_argument("Invalid Flight SQL deployment selector"))?;
        if fresh {
            return self.fresh_target(name, installation).await;
        }
        if exact_read {
            return self.exact_target(name, installation).await;
        }
        self.holder_target(name, installation, TargetRoute::Holder).await
    }

    async fn holder_target(&self, name: &str, installation: Option<Uuid>, route: TargetRoute) -> std::result::Result<Target, Status> {
        let record = self.directory.deployment_by_name(name).await.map_err(directory_error)?
            .filter(|record| installation.is_none_or(|expected| expected.to_string() == record.id))
            .ok_or_else(|| Status::not_found("No matching local Flight SQL deployment"))?;
        if record.writer_pool().is_none() { return Err(moved()); }
        let holder = admin::ensure_held_with_clock(self.directory.as_ref(), name, &self.control, &self.placement_clock).await
            .map_err(|_| Status::unavailable("The Flight SQL deployment has no available writer"))?;
        let (current, member) = tokio::try_join!(self.directory.deployment(&record.id), self.directory.member(&holder)).map_err(directory_error)?;
        let current = current.filter(|record| record.writer_pool().is_some() && record.holder.as_ref() == Some(&holder)).ok_or_else(moved)?;
        let member = member.filter(|member| holder_is_current(&current, member, self.placement_clock.now_ms())).ok_or_else(moved)?;
        let control = member.control_address.as_deref().ok_or_else(moved)?;
        let reply = control::call(control, &control::Request::FlightEndpoint, self.timeout, &self.control).await
            .map_err(|_| Status::unavailable("The holder did not report a Flight SQL endpoint"))?;
        let control::Response::FlightEndpoint { address } = reply else { return Err(Status::unavailable("The holder has no Flight SQL endpoint")); };
        let target = Target { name: current.name.clone(), deployment: current.id.clone(), holder, epoch: current.epoch,
            address, route };
        Ok(target)
    }

    /// Find a live, enrolled, non-draining warm replica for exact-basis reads, rotating
    /// probe order round-robin across all eligible warm replicas.
    async fn exact_replica_target(&self, name: &str, installation: Option<Uuid>) -> std::result::Result<Option<Target>, Status> {
        let record = self.directory.deployment_by_name(name).await.map_err(directory_error)?
            .filter(|record| installation.is_none_or(|expected| expected.to_string() == record.id))
            .ok_or_else(|| Status::not_found("No matching local Flight SQL deployment"))?;
        if record.lifecycle != Lifecycle::Live {
            return Err(moved());
        }
        let now = self.placement_clock.now_ms();
        let Some(residences) = &record.serving_residences else { return Ok(None); };
        if residences.is_empty() { return Ok(None); }
        let state = self.directory.capacity_state().await.ok();
        let mut candidates = Vec::new();
        if let Some(state) = &state {
            if let Some(pair) = state.routes.get(&record.id).filter(|pair| pair.incarnation == record.slot_generation) {
                candidates.push(pair.backup.clone());
                for replica in &pair.read_replicas {
                    if !candidates.contains(replica) {
                        candidates.push(replica.clone());
                    }
                }
            }
            if let Some(pending) = state.pending.as_ref().filter(|pending| {
                pending.deployment == record.id && pending.next.incarnation == record.slot_generation
            }) && !candidates.contains(&pending.next.primary) {
                candidates.push(pending.next.primary.clone());
            }
        }
        if let Ok(members) = self.directory.members().await {
            for member in members {
                if candidates.contains(&member.id) { continue; }
                if let Some(control) = member.control_address.as_deref()
                    && residences.iter().any(|entry| entry.control_address == control)
                {
                    candidates.push(member.id);
                }
            }
        }
        let eligible: Vec<MemberId> = candidates.into_iter().filter(|candidate| {
            record.holder.as_ref() != Some(candidate)
                && state.as_ref().is_none_or(|state| !state.draining.contains(candidate))
        }).collect();
        for index in rotated_probe_order(eligible.len(), &self.exact_replica_cursor) {
            let candidate = &eligible[index];
            let Ok(Some(member)) = self.directory.member(candidate).await else { continue; };
            if !record.may_place_on(&member, now) || member.storage_namespaces != record.storage_namespaces { continue; }
            let Some(control) = member.control_address.as_deref() else { continue; };
            if !residences.iter().any(|entry| entry.control_address == control) { continue; }
            let request = control::Request::WarmReplicaStatus { name: record.name.clone() };
            if let Ok(control::Response::WarmReplicaStatus { replica: Some(status) }) =
                control::call(control, &request, self.timeout, &self.control).await
                && let Some(address) = status.flight_endpoint
                && residences.iter().any(|entry| entry.control_address == control && entry.instance == status.instance)
            {
                let target = Target {
                    name: record.name.clone(), deployment: record.id.clone(), holder: member.id, epoch: record.epoch,
                    address, route: TargetRoute::ExactReplica { instance: status.instance },
                };
                if self.validate(&target).await.is_ok() {
                    return Ok(Some(target));
                }
            }
        }
        Ok(None)
    }

    /// Route exact-basis reads to an enrolled warm replica independently of the writer when available.
    async fn exact_target(&self, name: &str, installation: Option<Uuid>) -> std::result::Result<Target, Status> {
        if let Some(target) = self.exact_replica_target(name, installation).await? {
            self.metrics.record_exact_replica_route();
            return Ok(target);
        }
        let target = self.holder_target(name, installation, TargetRoute::ExactHolder).await?;
        self.metrics.record_exact_holder_route();
        Ok(target)
    }

    /// Bind fresh reads to the current writer and let it establish the read cut.
    async fn fresh_target(&self, name: &str, installation: Option<Uuid>) -> std::result::Result<Target, Status> {
        let record = self.directory.deployment_by_name(name).await.map_err(directory_error)?
            .filter(|record| installation.is_none_or(|expected| expected.to_string() == record.id))
            .ok_or_else(|| Status::not_found("No matching local Flight SQL deployment"))?;
        if record.lifecycle != Lifecycle::Live {
            return Err(moved());
        }
        let holder = record.holder.as_ref().ok_or_else(moved)?;
        let holder = self.directory.member(holder).await.map_err(directory_error)?
            .filter(|holder| holder_is_current(&record, holder, self.placement_clock.now_ms())).ok_or_else(moved)?;
        let control = holder.control_address.as_deref().ok_or_else(moved)?;
        let target = Target {
            name: record.name, deployment: record.id, holder: holder.id.clone(), epoch: record.epoch,
            address: self.reported_flight_endpoint(control).await?, route: TargetRoute::FreshHolder,
        };
        self.validate(&target).await?;
        Ok(target)
    }

    async fn reported_flight_endpoint(&self, endpoint: &str) -> std::result::Result<String, Status> {
        match control::call(endpoint, &control::Request::FlightEndpoint, self.timeout, &self.control).await {
            Ok(control::Response::FlightEndpoint { address }) => Ok(address),
            _ => Err(moved()),
        }
    }

    async fn validate(&self, target: &Target) -> std::result::Result<(), Status> {
        let (record, member) = tokio::try_join!(
            self.directory.deployment(&target.deployment), self.directory.member(&target.holder),
        ).map_err(directory_error)?;
        let now = self.placement_clock.now_ms();
        let (_, member) = record.zip(member).filter(|(record, member)| match target.route {
            TargetRoute::ExactReplica { instance } => {
                record.name == target.name && record.lifecycle == Lifecycle::Live
                    && record.may_place_on(member, now)
                    && member.storage_namespaces == record.storage_namespaces
                    && member.control_address.as_deref().is_some_and(|control| {
                        record.serving_residences.as_ref().is_some_and(|residences| {
                            residences.iter().any(|entry| entry.control_address == control && entry.instance == instance)
                        })
                    })
            }
            TargetRoute::Holder | TargetRoute::FreshHolder | TargetRoute::ExactHolder => {
                record.name == target.name && record.epoch == target.epoch && holder_is_current(record, member, now)
            }
        }).ok_or_else(|| {
            self.validation_cache.invalidate_target(target);
            moved()
        })?;
        self.validation_cache.record(target, tokio::time::Instant::now(), now, member.lease_expires_at_ms);
        Ok(())
    }

    async fn validate_cached(&self, target: &Target) -> std::result::Result<(), Status> {
        let now_instant = tokio::time::Instant::now();
        let now_ms = self.placement_clock.now_ms();
        if self.validation_cache.is_valid(target, now_instant, now_ms) {
            self.metrics.record_cache_hit();
            return Ok(());
        }
        self.metrics.record_cache_miss();
        self.validate(target).await
    }

    /// Route only a close to the original receiver named by the ticket.
    /// A worker can still drain its session after it loses placement eligibility.
    /// The endpoint check and the worker's session proof remain mandatory.
    async fn validate_drain_target(&self, target: &Target) -> std::result::Result<(), Status> {
        let control = self.directory.member(&target.holder).await.map_err(directory_error)?
            .filter(|member| member.id == target.holder && member.role == MemberRole::Node)
            .and_then(|member| member.control_address).ok_or_else(moved)?;
        target.confirm_drain_endpoint(&self.reported_flight_endpoint(&control).await?)
    }

    async fn proxy(&self, mut request: Request<Incoming>, remote: IpAddr, egress: &FlightEgress) -> std::result::Result<Response<ProxyBody>, Status> {
        if request.method() != http::Method::POST || !request.uri().path().starts_with("/arrow.flight.protocol.FlightService/") {
            return Err(Status::unimplemented("This listener serves Arrow Flight SQL"));
        }
        let authorization = single_header(request.headers(), header::AUTHORIZATION.as_str())?;
        let bearer = authorization.and_then(|value| value.trim().split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer")).map(|(_, token)| token);
        let cookie = flight_cookie(request.headers())?;
        if let (Some(cookie), Some(bearer)) = (cookie, bearer)
            && cookie != bearer { return Err(Status::unauthenticated("Flight SQL cookie and bearer route disagree")); }
        let selector = single_header(request.headers(), DATABASE_HEADER)?;
        let drain = single_header(request.headers(), DRAIN_HEADER)?;
        let draining = drain.is_some();
        let (route, drain_proof) = match drain {
            Some(token) if authorization.is_none() && cookie.is_none() && request.uri().path() == DO_ACTION => {
                let DrainRoute { session, proof } = self.decode(DRAIN_CONTEXT, token)?;
                (Some(session), Some(proof))
            }
            Some(_) => return Err(Status::permission_denied("A drain ticket only closes its original session")),
            None => (bearer.or(cookie).map(|token| self.decode(ROUTE_CONTEXT, token)).transpose()?, None),
        };
        let issue_drain = match single_header(request.headers(), REQUEST_STORE_DRAIN_HEADER)? {
            Some("1") if route.is_none() && request.uri().path() == HANDSHAKE => true,
            Some(_) => return Err(Status::invalid_argument("Request a drain ticket at the Flight handshake")),
            None => false,
        };
        let isolated_watch = match single_header(request.headers(), RETAINED_STORE_WATCH_HEADER)? {
            Some("1") if !draining && request.uri().path() == DO_ACTION
                && route.as_ref().is_some_and(|route| route.drain_enrolled) => true,
            Some(_) => return Err(Status::permission_denied("A retained Store watch requires its enrolled gateway session")),
            None => false,
        };
        let fresh = match single_header(request.headers(), FRESH_HEADER)? {
            Some("1") if route.is_none() && request.uri().path() == HANDSHAKE => true,
            Some(_) => return Err(Status::permission_denied("A fresh Flight route is fixed at its handshake")),
            None => false,
        };
        let exact_read = match single_header(request.headers(), EXACT_READ_HEADER)? {
            Some("1") if route.is_none() && request.uri().path() == HANDSHAKE => true,
            Some(_) => return Err(Status::permission_denied("An exact-read Flight route is fixed at its handshake")),
            None => false,
        };
        let exact_failover = match single_header(request.headers(), EXACT_READ_FAILOVER_HEADER)? {
            Some("1") if route.is_none() && exact_read && request.uri().path() == HANDSHAKE => true,
            Some(_) => return Err(Status::permission_denied("Exact-read failover is fixed at an exact-read Flight handshake")),
            None => false,
        };
        if fresh && exact_read {
            return Err(Status::invalid_argument("A Flight route cannot request both fresh and exact-read modes"));
        }
        if exact_read && issue_drain {
            return Err(Status::permission_denied("An exact-read Flight route does not serve store drains"));
        }
        if route.as_ref().is_some_and(|route| route.target.route == TargetRoute::FreshHolder)
            && request.uri().path() != DO_ACTION
        {
            return Err(Status::permission_denied("The fresh Flight route carries read actions"));
        }
        if route.as_ref().is_some_and(|route| matches!(route.target.route, TargetRoute::ExactReplica { .. } | TargetRoute::ExactHolder))
            && !matches!(request.uri().path(), DO_ACTION | DO_GET)
        {
            return Err(Status::permission_denied("The exact-read Flight route carries only exact queries and session actions"));
        }
        let call = Arc::clone(&self.calls).try_acquire_owned().map_err(|_| Status::resource_exhausted("Flight SQL gateway call limit reached"))?;
        let name = match (&route, selector) {
            (None, None) => return Err(Status::invalid_argument("Flight SQL startup requires x-xtdb-database")),
            (None, Some(selector)) => database_selector(selector).map_err(|_| Status::invalid_argument("Invalid Flight SQL deployment selector"))?.0,
            (Some(route), _) => route.target.name.as_str(),
        };
        let deployment = self.deployments.admit(name)
            .ok_or_else(|| Status::resource_exhausted("This deployment has reached its Flight SQL call limit"))?;

        let has_bearer = bearer.is_some() || draining;
        if !draining
            && let Some(route) = &route
            && let Some(failover_principal) = route.exact_failover_principal.clone()
        {
            if let Some(selector) = selector {
                let (name, installation) = database_selector(selector).map_err(|_| Status::invalid_argument("Invalid Flight SQL deployment selector"))?;
                if name != route.target.name || installation.is_some_and(|id| id.to_string() != route.target.deployment) {
                    return Err(Status::permission_denied("This Flight SQL session belongs to another deployment"));
                }
            }
            return self.proxy_exact_failover(request, route, failover_principal, remote, has_bearer, call, deployment, egress).await;
        }

        let routing = async move {
            match route {
                Some(route) => {
                    if let Some(selector) = selector {
                        let (name, installation) = database_selector(selector).map_err(|_| Status::invalid_argument("Invalid Flight SQL deployment selector"))?;
                        if name != route.target.name || installation.is_some_and(|id| id.to_string() != route.target.deployment) {
                            return Err(Status::permission_denied("This Flight SQL session belongs to another deployment"));
                        }
                    }
                    if draining {
                        self.validate_drain_target(&route.target).await?;
                    } else {
                        self.validate_cached(&route.target).await?;
                    }
                    Ok((route.target, Some(route.session)))
                }
                None => self.first_target(selector.expect("a new session has a selector"), fresh, exact_read).await
                    .map(|target| (target, None)),
            }
        };
        let (target, session) = tokio::time::timeout(self.timeout, routing).await
            .map_err(|_| Status::deadline_exceeded("Timed out resolving the Flight SQL route"))??;

        let headers = request.headers_mut();
        strip_client_gateway_headers(headers);
        if let Some(proof) = drain_proof {
            let mut proof = header_value(&proof)?;
            proof.set_sensitive(true);
            headers.insert(STORE_DRAIN_PROOF_HEADER, proof);
        }
        if issue_drain {
            headers.insert(REQUEST_STORE_DRAIN_HEADER, HeaderValue::from_static("1"));
        }
        let delivery_route = if isolated_watch { ISOLATED_WATCH_FORWARD } else { "forward" };
        headers.insert(GATEWAY_ANSWER_DEADLINE_HEADER, HeaderValue::from_static(delivery_route));
        headers.insert(DATABASE_HEADER, header_value(&target.name)?);
        if let Some(session) = session {
            headers.insert(header::COOKIE, header_value(&format!("{COOKIE}={session}"))?);
            if has_bearer { headers.insert(header::AUTHORIZATION, header_value(&format!("Bearer {session}"))?); }
        } else {
            let peer = match target.route {
                TargetRoute::Holder => self.secret.flight_peer(&target.deployment, target.epoch, false, remote),
                TargetRoute::FreshHolder => self.secret.flight_peer(&target.deployment, target.epoch, true, remote),
                TargetRoute::ExactReplica { instance } => self.secret.flight_exact_replica_peer(&target.deployment, instance, remote),
                TargetRoute::ExactHolder => self.secret.flight_exact_holder_peer(&target.deployment, target.epoch, remote),
            };
            headers.insert(FORWARDED_PEER_HEADER, header_value(&peer)?);
        }
        let path = request.uri().path_and_query().ok_or_else(|| Status::invalid_argument("Invalid Flight SQL request path"))?.clone();
        *request.uri_mut() = Uri::builder().scheme("http").authority(target.address.as_str()).path_and_query(path)
            .build().map_err(|_| Status::internal("Invalid private Flight SQL endpoint"))?;
        let (parts, body) = request.into_parts();
        let body = if draining {
            tokio::time::timeout(self.timeout, inspect_drain_action(body)).await
                .map_err(|_| Status::deadline_exceeded("Timed out reading the Flight session close"))??
        } else {
            body.map_err(io::Error::other).boxed_unsync()
        };
        let request = Request::from_parts(parts, body);
        let (mut response, upstream) = if isolated_watch {
            let (response, upstream) = match self.send_isolated(&target.address, request).await {
                Ok(ok) => ok,
                Err(status) => {
                    self.validation_cache.invalidate_target(&target);
                    return Err(status);
                }
            };
            (response, Some(Arc::new(upstream)))
        } else {
            let response = self.transport.request(request).await.map_err(|_| {
                self.validation_cache.invalidate_target(&target);
                Status::unavailable("The Flight SQL attachment disconnected")
            })?;
            (response, None)
        };
        if is_failover_status(response.headers()) {
            self.validation_cache.invalidate_target(&target);
        }
        let deadline = single_header(response.headers(), GATEWAY_ANSWER_DEADLINE_HEADER)?
            .map(|header| header.parse::<u64>().ok().and_then(DeliveryDeadline::from_wire_nanos)
                .ok_or_else(|| Status::unavailable("The Flight holder's answer deadline expired"))).transpose()?;
        response.headers_mut().remove(GATEWAY_ANSWER_DEADLINE_HEADER);
        if isolated_watch && deadline.is_none()
            && response.headers().get("grpc-status").is_none_or(|status| status == "0")
        {
            return Err(Status::unavailable("The retained Store watch has no writer delivery deadline"));
        }
        if let Some(deadline) = deadline {
            egress.restrict(deadline).map_err(|_| Status::unavailable("The Flight answer cannot reach this socket before expiry"))?;
        }
        if draining {
            // A close-only client never receives credentials from the node.
            strip_session_credentials(response.headers_mut());
            response.headers_mut().remove(EXACT_FAILOVER_PRINCIPAL_HEADER);
        } else {
            self.rewrite_response(response.headers_mut(), target, issue_drain, exact_failover, None, has_bearer)?;
        }
        Ok(response.map(|body| Either::Right(RoutedBody { prefetched: VecDeque::new(), body, _call: call, _deployment: deployment, upstream, deadline, close_only: draining })))
    }

    async fn proxy_exact_failover(
        &self,
        request: Request<Incoming>,
        route: &SessionRoute,
        failover_principal: String,
        remote: IpAddr,
        has_bearer: bool,
        call: OwnedSemaphorePermit,
        deployment: DeploymentConnection,
        egress: &FlightEgress,
    ) -> std::result::Result<Response<ProxyBody>, Status> {
        let (mut parts, body) = request.into_parts();
        strip_client_gateway_headers(&mut parts.headers);
        let path = parts.uri.path_and_query().ok_or_else(|| Status::invalid_argument("Invalid Flight SQL request path"))?.clone();
        let body_bytes = tokio::time::timeout(self.timeout, collect_bounded_body(body, MAXIMUM_FAILOVER_BODY_BYTES)).await
            .map_err(|_| Status::deadline_exceeded("Timed out reading the exact-read Flight request"))??;
        let (active_target, active_session) = self.failover_aliases.get(route.session)
            .unwrap_or_else(|| (route.target.clone(), route.session));
        let is_close = path.path() == DO_ACTION && body_bytes.as_ref() == CLOSE_SESSION_FRAME;
        if is_close {
            self.failover_aliases.remove(route.session);
            tokio::time::timeout(self.timeout, self.validate(&active_target)).await
                .map_err(|_| Status::deadline_exceeded("Timed out resolving the Flight SQL route"))??;
            let upstream_req = build_exact_request(&parts, &path, &body_bytes, &active_target, Some(active_session), None, has_bearer)?;
            let mut response = self.transport.request(upstream_req).await
                .map_err(|_| Status::unavailable("The Flight SQL attachment disconnected"))?;
            let deadline = self.apply_response_deadline(&mut response, egress)?;
            self.rewrite_response(response.headers_mut(), active_target, false, false, Some(failover_principal), has_bearer)?;
            return Ok(response.map(|body| Either::Right(RoutedBody { prefetched: VecDeque::new(), body, _call: call, _deployment: deployment, upstream: None, deadline, close_only: false })));
        }

        let installation = Uuid::parse_str(&route.target.deployment).ok();
        if self.failover_aliases.take_due_rebalance(route.session, &active_target, active_session, tokio::time::Instant::now())
            && let Ok(Ok(Some(replica_target))) = tokio::time::timeout(
                self.timeout.min(EXACT_REPLICA_REBALANCE_INTERVAL),
                self.exact_replica_target(&route.target.name, installation),
            ).await
            && let TargetRoute::ExactReplica { instance } = replica_target.route
        {
            let resume_proof = self.secret.flight_exact_replica_resume(
                &replica_target.deployment, instance, remote, &failover_principal,
            );
            let upstream_req = build_exact_request(&parts, &path, &body_bytes, &replica_target, None, Some(&resume_proof), has_bearer)?;
            if let Ok(response) = self.transport.request(upstream_req).await
                && let FailoverInspect::Ready(mut response, prefetched) = inspect_failover_response(response, MAXIMUM_FAILOVER_PEEK_BYTES).await
            {
                let answer_deadline = self.apply_response_deadline(&mut response, egress)?;
                let minted_session = self.rewrite_response(
                    response.headers_mut(), replica_target.clone(), false, false, Some(failover_principal), has_bearer,
                )?;
                if response.headers().get("grpc-status").is_none_or(|status| status == "0") {
                    replica_target.acknowledge_route(response.headers_mut());
                }
                if let Some(new_session) = minted_session {
                    self.failover_aliases.insert(route.session, replica_target, new_session);
                }
                self.metrics.record_exact_replica_rebalance();
                return Ok(response.map(|body| Either::Right(RoutedBody { prefetched, body, _call: call, _deployment: deployment, upstream: None, deadline: answer_deadline, close_only: false })));
            }
        }

        if tokio::time::timeout(self.timeout, self.validate_cached(&active_target)).await.ok().and_then(std::result::Result::ok).is_some() {
            let upstream_req = build_exact_request(&parts, &path, &body_bytes, &active_target, Some(active_session), None, has_bearer)?;
            match self.transport.request(upstream_req).await {
                Ok(response) => match inspect_failover_response(response, MAXIMUM_FAILOVER_PEEK_BYTES).await {
                    FailoverInspect::Ready(mut response, prefetched) => {
                        let deadline = self.apply_response_deadline(&mut response, egress)?;
                        self.rewrite_response(response.headers_mut(), active_target.clone(), false, false, Some(failover_principal), has_bearer)?;
                        if response.headers().get("grpc-status").is_none_or(|status| status == "0") {
                            active_target.acknowledge_route(response.headers_mut());
                        }
                        return Ok(response.map(|body| Either::Right(RoutedBody { prefetched, body, _call: call, _deployment: deployment, upstream: None, deadline, close_only: false })));
                    }
                    FailoverInspect::Retry { .. } => {
                        self.validation_cache.invalidate_target(&active_target);
                        self.metrics.record_cache_invalidation();
                    }
                },
                Err(_) => {
                    self.validation_cache.invalidate_target(&active_target);
                    self.metrics.record_cache_invalidation();
                }
            }
        }

        let deadline = tokio::time::Instant::now() + self.timeout.min(Duration::from_secs(3));
        let mut last_target = active_target;
        let (new_target, mut response, prefetched) = loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let new_target = tokio::time::timeout(
                remaining.max(Duration::from_millis(50)),
                self.resolve_failover_target(&route.target.name, installation, &last_target, deadline),
            ).await.map_err(|_| Status::deadline_exceeded("Timed out resolving exact-read failover target"))??;
            let resume_proof = match new_target.route {
                TargetRoute::ExactReplica { instance } => {
                    self.secret.flight_exact_replica_resume(&new_target.deployment, instance, remote, &failover_principal)
                }
                TargetRoute::ExactHolder => {
                    self.secret.flight_exact_holder_resume(&new_target.deployment, new_target.epoch, remote, &failover_principal)
                }
                _ => return Err(moved()),
            };
            let upstream_req = build_exact_request(&parts, &path, &body_bytes, &new_target, None, Some(&resume_proof), has_bearer)?;
            match self.transport.request(upstream_req).await {
                Ok(response) => match inspect_failover_response(response, MAXIMUM_FAILOVER_PEEK_BYTES).await {
                    FailoverInspect::Ready(response, prefetched) => break (new_target, response, prefetched),
                    FailoverInspect::Retry { transition: true, .. } if tokio::time::Instant::now() < deadline => {
                        self.validation_cache.invalidate_target(&new_target);
                        last_target = new_target;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    FailoverInspect::Retry { response: Some((response, prefetched)), .. } => break (new_target, response, prefetched),
                    FailoverInspect::Retry { response: None, .. } if tokio::time::Instant::now() < deadline => {
                        self.validation_cache.invalidate_target(&new_target);
                        last_target = new_target;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    FailoverInspect::Retry { response: None, .. } => {
                        return Err(Status::unavailable("The Flight SQL attachment disconnected"));
                    }
                },
                Err(_) if tokio::time::Instant::now() < deadline => {
                    last_target = new_target;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(_) => return Err(Status::unavailable("The Flight SQL attachment disconnected")),
            }
        };
        let answer_deadline = self.apply_response_deadline(&mut response, egress)?;
        let minted_session = self.rewrite_response(
            response.headers_mut(), new_target.clone(), false, false, Some(failover_principal), has_bearer,
        )?;
        if response.headers().get("grpc-status").is_none_or(|status| status == "0") {
            new_target.acknowledge_route(response.headers_mut());
        }
        if let Some(new_session) = minted_session {
            self.failover_aliases.insert(route.session, new_target, new_session);
        }
        self.metrics.record_exact_failover();
        Ok(response.map(|body| Either::Right(RoutedBody { prefetched, body, _call: call, _deployment: deployment, upstream: None, deadline: answer_deadline, close_only: false })))
    }

    async fn resolve_failover_target(
        &self, name: &str, installation: Option<Uuid>, previous: &Target, deadline: tokio::time::Instant,
    ) -> std::result::Result<Target, Status> {
        let mut same_target_waited = false;
        loop {
            match self.exact_target(name, installation).await {
                Ok(target) => {
                    if target.address == previous.address && target.route == previous.route
                        && !same_target_waited && tokio::time::Instant::now() < deadline
                    {
                        same_target_waited = true;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                    return Ok(target);
                }
                Err(status) if status.code() == tonic::Code::Unavailable && tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(status) => return Err(status),
            }
        }
    }

    fn apply_response_deadline(
        &self, response: &mut Response<Incoming>, egress: &FlightEgress,
    ) -> std::result::Result<Option<DeliveryDeadline>, Status> {
        let deadline = single_header(response.headers(), GATEWAY_ANSWER_DEADLINE_HEADER)?
            .map(|header| header.parse::<u64>().ok().and_then(DeliveryDeadline::from_wire_nanos)
                .ok_or_else(|| Status::unavailable("The Flight holder's answer deadline expired"))).transpose()?;
        response.headers_mut().remove(GATEWAY_ANSWER_DEADLINE_HEADER);
        if let Some(deadline) = deadline {
            egress.restrict(deadline).map_err(|_| Status::unavailable("The Flight answer cannot reach this socket before expiry"))?;
        }
        Ok(deadline)
    }

    async fn send_isolated(
        &self, address: &str, request: Request<RequestBody>,
    ) -> std::result::Result<(Response<Incoming>, IsolatedUpstream), Status> {
        let disconnected = || Status::unavailable("The Flight SQL attachment disconnected");
        let stream = tokio::time::timeout(self.connect_timeout, TcpStream::connect(address))
            .await.map_err(|_| disconnected())?.map_err(|_| disconnected())?;
        stream.set_nodelay(true).map_err(|_| disconnected())?;
        let mut builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
        builder.initial_stream_window_size(65_535).initial_connection_window_size(65_535);
        let (mut sender, connection) = builder.handshake(TokioIo::new(stream)).await.map_err(|_| disconnected())?;
        let driver = tokio::spawn(async move { let _ = connection.await; });
        let response = sender.send_request(request).await.map_err(|_| {
            driver.abort();
            disconnected()
        })?;
        Ok((response, IsolatedUpstream { _sender: sender, driver }))
    }

    fn rewrite_response(
        &self,
        headers: &mut HeaderMap,
        target: Target,
        issue_drain: bool,
        exact_failover: bool,
        carry_failover_principal: Option<String>,
        refresh_bearer: bool,
    ) -> std::result::Result<Option<Uuid>, Status> {
        headers.remove(DRAIN_HEADER);
        let drain_proof = headers.remove(STORE_DRAIN_PROOF_HEADER);
        let upstream_principal = headers.remove(EXACT_FAILOVER_PRINCIPAL_HEADER);
        let Some(cookie) = headers.remove(header::SET_COOKIE) else { return Ok(None); };
        let cookie = cookie.to_str().map_err(|_| Status::internal("Invalid private Flight SQL cookie"))?;
        if cookie.contains("Max-Age=0") {
            headers.insert(header::SET_COOKIE, HeaderValue::from_static("arrow_flight_session_id=; Max-Age=0"));
            headers.remove(header::AUTHORIZATION);
            return Ok(None);
        }
        let session = cookie.strip_prefix("arrow_flight_session_id=").and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(|| Status::internal("Invalid private Flight SQL session"))?;
        let exact_failover_principal = if exact_failover {
            let principal = upstream_principal
                .and_then(|value| value.to_str().ok().map(str::to_owned))
                .ok_or_else(|| Status::permission_denied("Exact-read failover requires an unscoped non-OIDC credential"))?;
            Some(principal)
        } else {
            carry_failover_principal
        };
        target.acknowledge_route(headers);
        if exact_failover_principal.is_some() {
            headers.insert(EXACT_READ_FAILOVER_HEADER, HeaderValue::from_static("1"));
        }
        let drain_enrolled = issue_drain && headers.contains_key(header::AUTHORIZATION)
            && single_header(headers, STORE_RELEASE_HEADER)? == Some(LINKED_STORE_RELEASE) && drain_proof.is_some();
        let route_state = SessionRoute { target, session, drain_enrolled, exact_failover_principal };
        let route = self.encode(ROUTE_CONTEXT, &route_state)?;
        if let Some(proof) = drain_proof.filter(|_| drain_enrolled) {
            let proof = proof.to_str().ok().filter(|proof| proof.len() == 43)
                .ok_or_else(|| Status::internal("Invalid private Flight Store drain proof"))?;
            let mut ticket = header_value(&self.encode(DRAIN_CONTEXT, &DrainRoute { session: route_state, proof: proof.into() })?)?;
            ticket.set_sensitive(true);
            headers.insert(DRAIN_HEADER, ticket);
        }
        headers.insert(header::SET_COOKIE, header_value(&format!("{COOKIE}={route}"))?);
        if headers.contains_key(header::AUTHORIZATION) || refresh_bearer {
            headers.insert(header::AUTHORIZATION, header_value(&format!("Bearer {route}"))?);
        }
        Ok(Some(session))
    }
}

fn strip_client_gateway_headers(headers: &mut HeaderMap) {
    headers.remove(header::HOST);
    headers.remove(header::COOKIE);
    headers.remove(FORWARDED_PEER_HEADER);
    headers.remove(EXACT_FAILOVER_PRINCIPAL_HEADER);
    headers.remove(FRESH_HEADER);
    headers.remove(EXACT_READ_HEADER);
    headers.remove(EXACT_READ_FAILOVER_HEADER);
    headers.remove(EXACT_READ_SOURCE_HEADER);
    headers.remove(REQUEST_STORE_DRAIN_HEADER);
    headers.remove(DRAIN_HEADER);
    headers.remove(STORE_DRAIN_PROOF_HEADER);
    headers.remove(RETAINED_STORE_WATCH_HEADER);
}

fn build_exact_request(
    parts: &http::request::Parts,
    path: &http::uri::PathAndQuery,
    body: &Bytes,
    target: &Target,
    session: Option<Uuid>,
    resume_proof: Option<&str>,
    has_bearer: bool,
) -> std::result::Result<Request<RequestBody>, Status> {
    let uri = Uri::builder().scheme("http").authority(target.address.as_str()).path_and_query(path.clone())
        .build().map_err(|_| Status::internal("Invalid private Flight SQL endpoint"))?;
    let mut headers = parts.headers.clone();
    headers.remove(header::AUTHORIZATION);
    headers.insert(GATEWAY_ANSWER_DEADLINE_HEADER, HeaderValue::from_static("forward"));
    headers.insert(DATABASE_HEADER, header_value(&target.name)?);
    if let Some(session) = session {
        headers.insert(header::COOKIE, header_value(&format!("{COOKIE}={session}"))?);
        if has_bearer { headers.insert(header::AUTHORIZATION, header_value(&format!("Bearer {session}"))?); }
    } else if let Some(proof) = resume_proof {
        headers.insert(FORWARDED_PEER_HEADER, header_value(proof)?);
    }
    let mut builder = Request::builder().method(parts.method.clone()).version(parts.version).uri(uri);
    *builder.headers_mut().expect("fresh request builder") = headers;
    let body = Full::new(body.clone()).map_err(|never| -> io::Error { match never {} }).boxed_unsync();
    builder.body(body).map_err(|_| Status::internal("Could not construct exact-read failover request"))
}

fn is_failover_status(headers: &HeaderMap) -> bool {
    headers.get("grpc-status").and_then(|value| value.to_str().ok()) == Some("14")
}

fn is_placement_transition(headers: &HeaderMap) -> bool {
    if !is_failover_status(headers) {
        return false;
    }
    if headers.contains_key("x-rtdb-placement-stale") {
        return true;
    }
    headers.get("grpc-message").and_then(|value| value.to_str().ok())
        .is_some_and(|message| message.contains("no%20longer%20holds") || message.contains("no longer holds"))
}

enum FailoverInspect<B> {
    Ready(Response<B>, VecDeque<Frame<Bytes>>),
    Retry { transition: bool, response: Option<(Response<B>, VecDeque<Frame<Bytes>>)> },
}

/// Peeks up to `max_peek_bytes` of a streaming gRPC reply before committing
/// headers downstream so mid-stream `Unavailable` trailers emitted by
/// `check_target_delivery` during promotion or drain still fail over cleanly.
async fn inspect_failover_response<B>(mut response: Response<B>, max_peek_bytes: usize) -> FailoverInspect<B>
where
    B: Body<Data = Bytes> + Unpin,
{
    if is_failover_status(response.headers()) {
        let transition = is_placement_transition(response.headers());
        return FailoverInspect::Retry { transition, response: Some((response, VecDeque::new())) };
    }
    if response.headers().contains_key("grpc-status") {
        return FailoverInspect::Ready(response, VecDeque::new());
    }
    let mut prefetched = VecDeque::new();
    let mut seen_bytes = 0usize;
    loop {
        match response.body_mut().frame().await {
            Some(Ok(frame)) => {
                if let Some(trailers) = frame.trailers_ref() {
                    if is_failover_status(trailers) {
                        let transition = is_placement_transition(trailers);
                        prefetched.push_back(frame);
                        return FailoverInspect::Retry { transition, response: Some((response, prefetched)) };
                    }
                    prefetched.push_back(frame);
                    return FailoverInspect::Ready(response, prefetched);
                }
                if let Some(data) = frame.data_ref() {
                    seen_bytes = seen_bytes.saturating_add(data.len());
                }
                prefetched.push_back(frame);
                if seen_bytes >= max_peek_bytes {
                    return FailoverInspect::Ready(response, prefetched);
                }
            }
            Some(Err(_)) => return FailoverInspect::Retry { transition: true, response: None },
            None => return FailoverInspect::Ready(response, prefetched),
        }
    }
}

async fn collect_bounded_body(mut body: Incoming, limit: usize) -> std::result::Result<Bytes, Status> {
    let mut out = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|_| Status::unavailable("The Flight SQL client body disconnected"))?;
        if let Ok(data) = frame.into_data() {
            if out.len().saturating_add(data.len()) > limit {
                return Err(Status::resource_exhausted("Exact-read failover request body exceeds its size limit"));
            }
            out.extend_from_slice(&data);
        }
    }
    Ok(out.freeze())
}

fn strip_session_credentials(headers: &mut HeaderMap) {
    headers.remove(header::SET_COOKIE);
    headers.remove(header::AUTHORIZATION);
    headers.remove(DRAIN_HEADER);
    headers.remove(STORE_DRAIN_PROOF_HEADER);
}

async fn inspect_drain_action(mut body: impl Body<Data = Bytes> + Unpin) -> std::result::Result<RequestBody, Status> {
    let invalid = || Status::permission_denied("A drain ticket requires one uncompressed Flight CloseSession action");
    let mut remaining = CLOSE_SESSION_FRAME;
    while let Some(frame) = body.frame().await {
        let data = frame.map_err(|_| invalid())?.into_data().map_err(|_| invalid())?;
        remaining = remaining.strip_prefix(data.as_ref()).ok_or_else(invalid)?;
    }
    if !remaining.is_empty() { return Err(invalid()); }
    Ok(Full::new(Bytes::from_static(CLOSE_SESSION_FRAME))
        .map_err(|never| -> io::Error { match never {} }).boxed_unsync())
}

fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> std::result::Result<Option<&'a str>, Status> {
    let mut values = headers.get_all(name).iter();
    let first = values.next().map(|value| value.to_str().map_err(|_| Status::invalid_argument("Invalid Flight SQL metadata"))).transpose()?;
    if values.next().is_some() { return Err(Status::invalid_argument("Duplicate Flight SQL metadata")); }
    Ok(first)
}

fn flight_cookie(headers: &HeaderMap) -> std::result::Result<Option<&str>, Status> {
    let mut named = headers.get_all(header::COOKIE).iter().filter_map(|header| header.to_str().ok())
        .flat_map(|header| header.split(';')).filter_map(|field| field.trim().split_once('='))
        .filter_map(|(name, value)| (name == COOKIE && !value.is_empty()).then_some(value));
    let first = named.next();
    if named.next().is_some() { return Err(Status::unauthenticated("Duplicate Flight SQL session cookies")); }
    Ok(first)
}

fn holder_is_current(record: &DeploymentRecord, member: &MemberRecord, now: i64) -> bool {
    record.holder.as_ref() == Some(&member.id) && record.may_hold_on(member, now)
}

fn header_value(value: &str) -> std::result::Result<HeaderValue, Status> {
    HeaderValue::from_str(value).map_err(|_| Status::internal("Invalid private Flight SQL metadata"))
}

fn moved() -> Status {
    let mut status = Status::unavailable("The Flight SQL placement changed. Establish a new session.");
    status.metadata_mut().insert("x-rtdb-placement-stale", "1".parse().expect("static metadata is valid"));
    status
}

#[test]
fn flight_accepts_client_ip_only_from_an_authenticated_regional_proxy() {
    let remote = "192.0.2.1".parse().unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(REGIONAL_CLIENT_IP, HeaderValue::from_static("198.51.100.10"));
    assert_eq!(verified_peer(&mut headers, remote, false).unwrap(), remote);
    assert!(!headers.contains_key(REGIONAL_CLIENT_IP));
    headers.insert(REGIONAL_CLIENT_IP, HeaderValue::from_static("198.51.100.10"));
    assert_eq!(verified_peer(&mut headers, remote, true).unwrap(), "198.51.100.10".parse::<IpAddr>().unwrap());
    assert!(verified_peer(&mut headers, remote, true).is_err());
}
#[cfg(test)]
#[test]
fn a_fresh_writer_fallback_acknowledges_the_requested_read_route() {
    for (route, fresh, exact, source) in [
        (TargetRoute::Holder, None, None, None),
        (TargetRoute::FreshHolder, Some("1"), None, None),
        (TargetRoute::ExactReplica { instance: Uuid::new_v4() }, None, Some("1"), Some("replica")),
        (TargetRoute::ExactHolder, None, Some("1"), Some("holder")),
    ] {
        let target = Target {
            name: "db".into(), deployment: "deployment".into(), holder: MemberId("writer".into()),
            epoch: 1, address: "127.0.0.1:5432".into(), route,
        };
        let mut headers = HeaderMap::new();
        target.acknowledge_route(&mut headers);
        assert_eq!(headers.get(FRESH_HEADER).and_then(|value| value.to_str().ok()), fresh);
        assert_eq!(headers.get(EXACT_READ_HEADER).and_then(|value| value.to_str().ok()), exact);
        assert_eq!(headers.get(EXACT_READ_SOURCE_HEADER).and_then(|value| value.to_str().ok()), source);
    }
}

#[cfg(test)]
#[tokio::test]
async fn drain_tickets_admit_only_one_canonical_close_action() {
    let close = Bytes::from_static(CLOSE_SESSION_FRAME);
    assert!(inspect_drain_action(Full::new(close.clone())).await.is_ok());
    assert!(inspect_drain_action(Full::new(close.slice(..close.len() - 1))).await.is_err());
    let mut doubled = close.to_vec();
    doubled.extend_from_slice(&close);
    assert!(inspect_drain_action(Full::new(Bytes::from(doubled))).await.is_err());
    let mut read = close.to_vec();
    read[7] = b'X';
    assert!(inspect_drain_action(Full::new(Bytes::from(read))).await.is_err());
}

#[cfg(test)]
#[test]
fn a_close_only_route_keeps_its_original_endpoint() {
    let ticket = Target {
        name: "db".into(), deployment: "deployment".into(), holder: MemberId("original".into()),
        epoch: 3, address: "127.0.0.1:3000".into(), route: TargetRoute::Holder,
    };
    assert!(ticket.confirm_drain_endpoint("127.0.0.1:3000").is_ok());
    assert!(ticket.confirm_drain_endpoint("127.0.0.1:3001").is_err());
}

#[cfg(test)]
#[test]
fn flight_routes_reject_retired_placement_fields() {
    let target = serde_json::json!({
        "name": "db",
        "deployment": "deployment",
        "holder": "node",
        "epoch": 3,
        "address": "127.0.0.1:3000",
        "route": "holder",
    });
    assert!(serde_json::from_value::<Target>(target.clone()).is_ok());

    for field in ["fresh", "replica", "enrollment", "ordered_reader"] {
        let mut retired = target.clone();
        retired[field] = serde_json::Value::Null;
        assert!(serde_json::from_value::<Target>(retired).is_err());
    }
}

#[cfg(test)]
#[test]
fn flight_drain_and_data_routes_use_disjoint_cipher_domains() {
    let cipher = CellSecret::generate().unwrap().flight_session_cipher().unwrap();
    let drain = cipher.seal(DRAIN_CONTEXT, b"same session binding").unwrap();
    let route = cipher.seal(ROUTE_CONTEXT, b"same session binding").unwrap();
    assert!(cipher.open(DRAIN_CONTEXT, &drain).is_ok());
    assert!(cipher.open(ROUTE_CONTEXT, &route).is_ok());
    assert!(cipher.open(ROUTE_CONTEXT, &drain).is_err());
    assert!(cipher.open(DRAIN_CONTEXT, &route).is_err());
}

fn rotated_probe_order(len: usize, cursor: &AtomicUsize) -> impl Iterator<Item = usize> {
    let start = if len == 0 { 0 } else { cursor.fetch_add(1, Ordering::Relaxed) % len };
    (0..len).map(move |offset| (start + offset) % len)
}

fn directory_error(_: Anomaly) -> Status { Status::unavailable("The Flight SQL directory is unavailable") }
fn network(error: std::io::Error) -> Anomaly { Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.multi/flight-gateway", error.to_string()) }

#[cfg(test)]
#[test]
fn failover_aliases_schedule_rebalance_only_for_holder_and_debounce_concurrent_probes() {
    let aliases = FailoverAliases::default();
    let origin = Uuid::new_v4();
    let replica_target = Target {
        name: "db".into(), deployment: "dep".into(), holder: MemberId("r1".into()),
        epoch: 1, address: "127.0.0.1:4001".into(), route: TargetRoute::ExactReplica { instance: Uuid::new_v4() },
    };
    let holder_target = Target {
        name: "db".into(), deployment: "dep".into(), holder: MemberId("w1".into()),
        epoch: 1, address: "127.0.0.1:4002".into(), route: TargetRoute::ExactHolder,
    };
    let t0 = tokio::time::Instant::now();

    assert!(!aliases.take_due_rebalance(origin, &replica_target, origin, t0));

    let s1 = Uuid::new_v4();
    aliases.insert_at(origin, holder_target.clone(), s1, t0);
    assert!(!aliases.take_due_rebalance(origin, &holder_target, s1, t0 + Duration::from_millis(200)));
    assert!(aliases.take_due_rebalance(origin, &holder_target, s1, t0 + EXACT_REPLICA_REBALANCE_INTERVAL));
    assert!(!aliases.take_due_rebalance(origin, &holder_target, s1, t0 + EXACT_REPLICA_REBALANCE_INTERVAL));
    assert!(aliases.take_due_rebalance(origin, &holder_target, s1, t0 + 2 * EXACT_REPLICA_REBALANCE_INTERVAL));

    let s2 = Uuid::new_v4();
    aliases.insert_at(origin, replica_target.clone(), s2, t0 + 2 * EXACT_REPLICA_REBALANCE_INTERVAL);
    assert!(!aliases.take_due_rebalance(origin, &replica_target, s2, t0 + 10 * EXACT_REPLICA_REBALANCE_INTERVAL));

    let origin2 = Uuid::new_v4();
    assert!(!aliases.take_due_rebalance(origin2, &holder_target, origin2, t0));
    assert!(aliases.take_due_rebalance(origin2, &holder_target, origin2, t0 + EXACT_REPLICA_REBALANCE_INTERVAL));
}

#[cfg(test)]
#[test]
fn exact_replica_probe_order_fans_out_round_robin() {
    let cursor = AtomicUsize::new(0);
    assert_eq!(rotated_probe_order(0, &cursor).collect::<Vec<_>>(), Vec::<usize>::new());
    assert_eq!(rotated_probe_order(3, &cursor).collect::<Vec<_>>(), vec![0, 1, 2]);
    assert_eq!(rotated_probe_order(3, &cursor).collect::<Vec<_>>(), vec![1, 2, 0]);
    assert_eq!(rotated_probe_order(3, &cursor).collect::<Vec<_>>(), vec![2, 0, 1]);
    assert_eq!(rotated_probe_order(3, &cursor).collect::<Vec<_>>(), vec![0, 1, 2]);
}

#[cfg(test)]
#[test]
fn validation_cache_respects_ttl_lease_bounds_and_deployment_invalidation() {
    let cache = ValidationCache::default();
    let t0 = tokio::time::Instant::now();
    let now_ms = 10_000i64;
    let target = Target {
        name: "db".into(), deployment: "dep-1".into(), holder: MemberId("w1".into()),
        epoch: 1, address: "127.0.0.1:4001".into(), route: TargetRoute::ExactReplica { instance: Uuid::new_v4() },
    };
    let other = Target {
        name: "db2".into(), deployment: "dep-2".into(), holder: MemberId("w2".into()),
        epoch: 1, address: "127.0.0.1:4002".into(), route: TargetRoute::Holder,
    };

    assert!(!cache.is_valid(&target, t0, now_ms));
    cache.record(&target, t0, now_ms, now_ms + 50);
    assert!(cache.is_valid(&target, t0 + Duration::from_millis(10), now_ms + 49));
    assert!(!cache.is_valid(&target, t0 + Duration::from_millis(10), now_ms + 50));

    cache.record(&target, t0, now_ms, now_ms + 60_000);
    cache.record(&other, t0, now_ms, now_ms + 60_000);
    assert!(cache.is_valid(&target, t0 + Duration::from_millis(100), now_ms + 100));
    assert!(!cache.is_valid(&target, t0 + VALIDATION_CACHE_TTL, now_ms + 100));

    cache.record(&target, t0, now_ms, now_ms + 60_000);
    cache.invalidate_deployment("dep-1");
    assert!(!cache.is_valid(&target, t0, now_ms));
    assert!(cache.is_valid(&other, t0, now_ms));

    cache.invalidate_target(&other);
    assert!(!cache.is_valid(&other, t0, now_ms));
}

#[cfg(test)]
#[test]
fn flight_gateway_metrics_record_routing_cache_and_failover_counters() {
    let metrics = FlightGatewayMetrics::default();
    assert_eq!(metrics.snapshot(), FlightGatewayStats::default());
    metrics.record_cache_miss();
    metrics.record_cache_hit();
    metrics.record_cache_hit();
    metrics.record_cache_invalidation();
    metrics.record_exact_replica_route();
    metrics.record_exact_holder_route();
    metrics.record_exact_failover();
    metrics.record_exact_replica_rebalance();
    assert_eq!(metrics.snapshot(), FlightGatewayStats {
        validation_cache_hits: 2,
        validation_cache_misses: 1,
        validation_cache_invalidations: 1,
        exact_replica_routes: 1,
        exact_holder_routes: 1,
        exact_failovers: 1,
        exact_replica_rebalances: 1,
    });
}

#[cfg(test)]
#[tokio::test]
async fn failover_response_inspector_retries_mid_stream_unavailable_trailers_and_preserves_data() {
    use futures::stream;
    use http_body_util::StreamBody;

    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("14"));
    trailers.insert("grpc-message", HeaderValue::from_static("This%20node%20no%20longer%20holds%20the%20deployment"));
    let mid_stream_fail = Response::new(StreamBody::new(stream::iter([
        Ok::<_, io::Error>(Frame::data(Bytes::from_static(b"schema"))),
        Ok(Frame::trailers(trailers)),
    ])));
    match inspect_failover_response(mid_stream_fail, MAXIMUM_FAILOVER_PEEK_BYTES).await {
        FailoverInspect::Retry { transition: true, .. } => {}
        _ => panic!("expected Retry(transition=true) for mid-stream Unavailable trailer"),
    }

    let mut ok_trailers = HeaderMap::new();
    ok_trailers.insert("grpc-status", HeaderValue::from_static("0"));
    let ok_stream = Response::new(StreamBody::new(stream::iter([
        Ok::<_, io::Error>(Frame::data(Bytes::from_static(b"hello"))),
        Ok(Frame::trailers(ok_trailers)),
    ])));
    match inspect_failover_response(ok_stream, MAXIMUM_FAILOVER_PEEK_BYTES).await {
        FailoverInspect::Ready(_, prefetched) => {
            assert_eq!(prefetched.len(), 2);
            assert_eq!(prefetched[0].data_ref().map(Bytes::as_ref), Some(&b"hello"[..]));
            assert!(prefetched[1].trailers_ref().is_some());
        }
        _ => panic!("expected Ready with preserved frames for grpc-status 0"),
    }

    let mut bad_arg = HeaderMap::new();
    bad_arg.insert("grpc-status", HeaderValue::from_static("3"));
    let fail_closed = Response::new(StreamBody::new(stream::iter([
        Ok::<_, io::Error>(Frame::trailers(bad_arg)),
    ])));
    match inspect_failover_response(fail_closed, MAXIMUM_FAILOVER_PEEK_BYTES).await {
        FailoverInspect::Ready(_, prefetched) => assert_eq!(prefetched.len(), 1),
        _ => panic!("expected fail-closed InvalidArgument trailer to pass through without retry"),
    }
}
