//! The gateway: terminates a client's pgwire startup, finds or activates the deployment's holder, and splices the connection through to it (`RouteRead`, `ActivateOnDemand`, `ReclaimOnDemand`).
//!
//! Routing never authorises: a node may refuse or redirect, and the gateway walks on.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::stream::FuturesUnordered;
use futures::StreamExt;
use rtdb_directory::{DeploymentRecord, Directory, Lifecycle, MemberId, MemberRecord};
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, Result};
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::Instant;
use tokio_rustls::{TlsAcceptor, rustls};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};

use crate::control::{self, Request, Response};
use crate::member_roster::{MemberRoster, Members};

mod load;
pub use load::GatewayLoad;
pub(crate) use load::Sample as GatewayLoadSample;

const SSL_REQUEST: i32 = 80877103;
const WRITER_DIAL_TIMEOUT: Duration = Duration::from_secs(1);
const WRITER_STAGGER: Duration = Duration::from_millis(100);
const WRITER_CONTROL_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_PENDING_CANDIDATES: usize = 4;
const GSSENC_REQUEST: i32 = 80877104;
const CANCEL_REQUEST: i32 = 80877102;
const PROTOCOL_3: i32 = 196608;
const MAXIMUM_STARTUP_BYTES: usize = 10_000;
const SNAPSHOT_PARAMETER: &str = "rtdb.read";
const ROUTE_CACHE_TTL: Duration = Duration::from_millis(200);
const MAXIMUM_ROUTE_CACHE_ENTRIES: usize = 4096;

pub(crate) fn database_selector(selector: &str) -> Result<(&str, Option<Uuid>)> {
    let Some((name, authority)) = selector.split_once('@') else {
        return Ok((selector, None));
    };
    let authority = Uuid::parse_str(authority).ok().filter(|id| {
        !id.is_nil() && !name.is_empty() && id.simple().to_string() == authority
    }).ok_or_else(|| Anomaly::incorrect("rtdb.multi/database-selector", "Expected a database name followed by its installation ID"))?;
    Ok((name, Some(authority)))
}

#[derive(Clone)]
pub struct GatewayOptions {
    pub control_timeout: Duration,
    /// When set, every frontend must negotiate TLS before startup.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    pub startup_timeout: Duration,
    /// How long established sessions may finish after the listener stops admitting connections.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    pub maximum_connections_per_deployment: usize,
    pub maximum_buffered_bytes: usize,
    pub load: Option<Arc<GatewayLoad>>,
    /// How often an open connection tells its holder it is in use.
    pub touch_interval: Duration,
    /// The cell's secret, with which the gateway mints a capability for each reconnection of an authenticated session.
    pub capabilities: Arc<crate::capability::CellSecret>,
    pub placement_clock: crate::lease::PlacementClock,
    pub flight_metrics: Option<Arc<crate::flight_gateway::FlightGatewayMetrics>>,
}

impl GatewayOptions {
    pub fn new(capabilities: Arc<crate::capability::CellSecret>) -> Self {
        Self {
            tls: None, startup_timeout: crate::session::STARTUP_WITHIN, shutdown_grace: Duration::ZERO,
            control_timeout: Duration::from_secs(35), touch_interval: Duration::from_secs(10),
            maximum_connections: 4096, maximum_connections_per_deployment: 256,
            maximum_buffered_bytes: crate::session::DEFAULT_GATEWAY_FRAME_BYTES, capabilities, load: None,
            placement_clock: Default::default(), flight_metrics: None,
        }
    }
}

pub(crate) struct DeploymentConnections {
    limit: usize,
    counts: Mutex<BTreeMap<String, usize>>,
}

pub(crate) struct DeploymentConnection {
    registry: Arc<DeploymentConnections>,
    name: String,
}

impl DeploymentConnections {
    pub(crate) fn new(limit: usize) -> Self { Self { limit, counts: Mutex::default() } }
    pub(crate) fn admit(self: &Arc<Self>, name: &str) -> Option<DeploymentConnection> {
        let mut active = self.counts.lock();
        let count = active.entry(name.to_owned()).or_default();
        if *count >= self.limit { return None; }
        *count += 1;
        Some(DeploymentConnection { registry: Arc::clone(self), name: name.to_owned() })
    }
}

impl Drop for DeploymentConnection {
    fn drop(&mut self) {
        let mut active = self.registry.counts.lock();
        let count = active.get_mut(&self.name).expect("an admission owns a connection slot");
        *count -= 1;
        if *count == 0 { active.remove(&self.name); }
    }
}

#[derive(Clone)]
struct CachedPgwireRoute {
    deployment: String,
    address: String,
    control: String,
    probe: Option<u64>,
    epoch: u64,
    expires_at: Instant,
    valid_until_ms: i64,
}

/// Monitor Object caching recently verified pgwire holder routes per deployment name,
/// bounded by both wall-clock TTL and `placement_clock` lease expiry, and invalidated
/// immediately on directory change broadcasts or connect failures.
#[derive(Default)]
struct PgwireRouteCache {
    entries: Mutex<HashMap<String, CachedPgwireRoute>>,
}

impl PgwireRouteCache {
    fn lookup(
        &self, name: &str, expected_deployment: Option<&str>, now_instant: Instant, now_ms: i64,
    ) -> Option<CachedPgwireRoute> {
        let mut entries = self.entries.lock();
        match entries.get(name) {
            Some(entry) if now_instant < entry.expires_at && now_ms < entry.valid_until_ms => {
                expected_deployment.is_none_or(|id| id == entry.deployment).then(|| entry.clone())
            }
            Some(_) => {
                entries.remove(name);
                None
            }
            None => None,
        }
    }

    fn record(
        &self, name: &str, deployment: String, address: String, control: String,
        probe: Option<u64>, epoch: u64, now_instant: Instant, now_ms: i64, lease_expires_at_ms: i64,
    ) {
        let valid_until_ms = now_ms
            .saturating_add(ROUTE_CACHE_TTL.as_millis() as i64)
            .min(lease_expires_at_ms);
        if valid_until_ms <= now_ms {
            return;
        }
        let mut entries = self.entries.lock();
        if entries.len() >= MAXIMUM_ROUTE_CACHE_ENTRIES && !entries.contains_key(name)
            && let Some(evict) = entries.keys().next().cloned()
        {
            entries.remove(&evict);
        }
        entries.insert(name.to_owned(), CachedPgwireRoute {
            deployment, address, control, probe, epoch,
            expires_at: now_instant + ROUTE_CACHE_TTL,
            valid_until_ms,
        });
    }

    fn invalidate_name(&self, name: &str) {
        self.entries.lock().remove(name);
    }

    fn invalidate_deployment(&self, deployment: &str) {
        self.entries.lock().retain(|_, entry| entry.deployment != deployment);
    }

    fn clear(&self) {
        self.entries.lock().clear();
    }
}

pub async fn serve(listener: TcpListener, directory: Arc<dyn Directory>, options: GatewayOptions, cancellation: CancellationToken) -> Result<()> {
    if !(1..=Semaphore::MAX_PERMITS).contains(&options.maximum_connections) || options.maximum_connections_per_deployment == 0 {
        return Err(Anomaly::incorrect("rtdb.multi/gateway-connections", "Gateway connection limits must be positive and supported by the runtime"));
    }
    if options.maximum_buffered_bytes == 0 {
        return Err(Anomaly::incorrect("rtdb.multi/gateway-buffer", "The gateway's frame memory budget must be positive"));
    }
    let frame_memory = MemoryBudget::new(options.maximum_buffered_bytes);
    let connections = Arc::new(Semaphore::new(options.maximum_connections));
    if let Some(load) = &options.load {
        load.observe_pgwire(options.maximum_connections, connections.clone())?;
    }
    let deployments = Arc::new(DeploymentConnections::new(options.maximum_connections_per_deployment));
    let heartbeats = Arc::new(Heartbeats::default());
    let roster = Arc::new(MemberRoster::default());
    let route_cache = Arc::new(PgwireRouteCache::default());
    let tasks = TaskTracker::new();
    let sessions = CancellationToken::new();
    let _cancel_sessions = sessions.clone().drop_guard();
    if let Some(mut changes) = directory.deployment_changes() {
        let watch_cache = Arc::clone(&route_cache);
        let watch_cancel = cancellation.child_token();
        tasks.spawn(async move {
            loop {
                match watch_cancel.run_until_cancelled(changes.recv()).await {
                    Some(Ok(record)) => watch_cache.invalidate_deployment(&record.id),
                    Some(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => watch_cache.clear(),
                    Some(Err(tokio::sync::broadcast::error::RecvError::Closed)) | None => break,
                }
            }
        });
    }
    loop {
        let (client, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => accepted.map_err(io)?,
        };
        let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else { continue; };
        let _ = client.set_nodelay(true);
        let deployments = Arc::clone(&deployments);
        let frame_memory = Arc::clone(&frame_memory);
        let directory = Arc::clone(&directory);
        let options = options.clone();
        let heartbeats = Arc::clone(&heartbeats);
        let roster = Arc::clone(&roster);
        let route_cache = Arc::clone(&route_cache);
        let cancellation = sessions.child_token();
        tasks.spawn(async move {
            let _permit = permit;
            tokio::select! {
                _ = cancellation.cancelled() => {}
                _ = connection(client, directory, options, cancellation.clone(), heartbeats, roster, route_cache, deployments, frame_memory) => {}
            }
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


struct Startup { bytes: Vec<u8>, parameters: BTreeMap<String, String> }

impl Startup {
    /// Whether startup requests a read-only snapshot.
    fn snapshot(&self) -> bool {
        self.parameters.get(SNAPSHOT_PARAMETER).is_some_and(|value| value == "snapshot")
            || self.parameters.get("options").is_some_and(|options| options.split_whitespace().any(|option| option.trim_start_matches("-c").split_once('=')
                .is_some_and(|(key, value)| matches!(key.trim(), SNAPSHOT_PARAMETER | "rtdb_read") && value == "snapshot")))
    }

    /// Whether startup requests a read-only session.
    fn read_only(&self) -> bool {
        let on = |value: &str| matches!(value.trim().to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes");
        self.parameters.get("default_transaction_read_only").is_some_and(|value| on(value))
            || self.parameters.get("target_session_attrs").is_some_and(|value| matches!(value.as_str(), "read-only" | "prefer-standby" | "standby"))
            || self.parameters.get("options").is_some_and(|options| options.split_whitespace().any(|option| option.trim_start_matches("-c").split_once('=')
                .is_some_and(|(key, value)| key.trim() == "default_transaction_read_only" && on(value))))
    }
}

trait Transport: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Transport for T {}
type Client = Box<dyn Transport>;

async fn connection(client: TcpStream, directory: Arc<dyn Directory>, options: GatewayOptions, cancellation: CancellationToken,
                    heartbeats: Arc<Heartbeats>, roster: Arc<MemberRoster>, route_cache: Arc<PgwireRouteCache>,
                    deployments: Arc<DeploymentConnections>, frame_memory: Arc<MemoryBudget>) -> Result<()> {
    let startup_deadline = tokio::time::Instant::now() + options.startup_timeout;
    let startup = tokio::time::timeout_at(startup_deadline, read_startup(Box::new(rtdb_storage::sealing::DeliveryIo::new(client)), options.tls.clone()));
    let Some(result) = cancellation.run_until_cancelled(startup).await else { return Ok(()); };
    let Some((mut client, mut startup)) = result.map_err(|_| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/startup-timeout", "PostgreSQL startup did not finish"))?? else { return Ok(()); };
    let selector = startup.parameters.get("database");
    let selection = match selector {
        Some(selector) => database_selector(selector),
        None => Ok((startup.parameters.get("user").map(String::as_str).unwrap_or_default(), None)),
    };
    let (name, expected) = match selection {
        Ok((name, expected)) if !name.is_empty() => (name.to_owned(), expected),
        Ok(_) => return refuse(&mut client, "3D000", "The startup message names no database").await,
        Err(error) => return refuse(&mut client, "3D000", error.message.as_deref().unwrap_or_default()).await,
    };
    let Some(_deployment_connection) = deployments.admit(&name) else {
        return refuse(&mut client, "53300", "This deployment has reached its gateway connection limit").await;
    };
    if let Some(installation) = expected {
        startup.parameters.insert("database".into(), name.clone());
        startup.parameters.insert(rtdb_pgwire::REQUIRED_INSTALLATION_PARAMETER.into(), installation.to_string());
    }
    startup.parameters.insert(rtdb_pgwire::GATEWAY_AWAIT_TOKEN_PARAMETER.into(), rtdb_pgwire::GATEWAY_REPLAY_VERSION.into());
    startup.parameters.insert(rtdb_pgwire::GATEWAY_SETTINGS_PARAMETER.into(), "on".into());
    if startup.snapshot() {
        return refuse(&mut client, "0A000", "Checkpoint snapshot routing is unavailable for signed applications").await;
    }
    let read_only = startup.read_only();
    startup.bytes = encode_startup(&startup.parameters);
    let mut router = GatewayRouter {
        directory: Arc::clone(&directory), name,
        deployment: expected.map(|id| id.hyphenated().to_string()),
        options: options.clone(), heartbeats, roster, route_cache: Some(route_cache),
    };
    let route_initial = tokio::time::timeout_at(startup_deadline, router.route_with_record(true)).await;
    let (server, control, epoch, deployment) = match route_initial {
        Ok(Ok(route)) => route,
        Err(_) => return refuse(&mut client, "57P03", "Timed out routing startup to the deployment's holder").await,
        Ok(Err(error)) => return refuse(&mut client, "08006", error.message.as_deref().unwrap_or(error.code.as_ref())).await,
    };
    router.deployment = Some(deployment.clone());
    let router = Arc::new(router);
    let grants = crate::session::Grants {
        secret: options.capabilities.clone(), parameters: startup.parameters.clone(), read_only,
    };
    let keyed = !read_only;
    let session = crate::session::Session::new(Bytes::from(startup.bytes), router, directory, deployment, Some(grants), keyed)
        .with_frame_memory(frame_memory).with_installation(expected);
    tokio::select! {
        _ = cancellation.cancelled() => Ok(()),
        outcome = session.run_before(client, server, control, epoch, startup_deadline) => outcome,
    }
}

struct GatewayRouter {
    directory: Arc<dyn Directory>,
    name: String,
    deployment: Option<String>,
    options: GatewayOptions,
    heartbeats: Arc<Heartbeats>,
    roster: Arc<MemberRoster>,
    route_cache: Option<Arc<PgwireRouteCache>>,
}

type HeartbeatTarget = (String, String);

#[derive(Default)]
struct Heartbeats(Mutex<BTreeMap<HeartbeatTarget, Weak<Heartbeat>>>);

struct Heartbeat {
    registry: Weak<Heartbeats>,
    target: HeartbeatTarget,
    _task: AbortOnDropHandle<()>,
}

impl Heartbeats {
    fn register(self: &Arc<Self>, deployment: &str, address: String, options: &GatewayOptions) -> Arc<Heartbeat> {
        let target = (deployment.to_owned(), address);
        let mut active = self.0.lock();
        if let Some(heartbeat) = active.get(&target).and_then(Weak::upgrade) { return heartbeat; }
        let (name, address) = target.clone();
        let interval = options.touch_interval;
        let timeout = options.control_timeout;
        let key = control::ControlKey(options.capabilities.clone());
        let request = Request::Touch { name: name.clone() };
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if let Err(error) = control::call(&address, &request, timeout, &key).await {
                    tracing::warn!(deployment = %name, address = %address, code = %error.code, "Gateway backend heartbeat failed");
                }
            }
        });
        let heartbeat = Arc::new(Heartbeat { registry: Arc::downgrade(self), target: target.clone(), _task: AbortOnDropHandle::new(task) });
        active.insert(target, Arc::downgrade(&heartbeat));
        heartbeat
    }
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            let mut active = registry.0.lock();
            if active.get(&self.target).is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self)) {
                active.remove(&self.target);
            }
        }
    }
}

impl GatewayRouter {
    async fn route_with_record(&self, use_cache: bool) -> Result<(TcpStream, Option<String>, u64, String)> {
        if use_cache
            && let Some(cache) = &self.route_cache
            && let Some(cached) = cache.lookup(&self.name, self.deployment.as_deref(), Instant::now(), self.options.placement_clock.now_ms())
        {
            match connect_serving(&cached.address, &cached.control, cached.probe, &self.options).await {
                Ok(stream) => return Ok((stream, Some(cached.control), cached.epoch, cached.deployment)),
                Err(_) => cache.invalidate_name(&self.name),
            }
        }
        control::retry_activation(self.options.control_timeout, || route(self)).await
    }
}

#[async_trait::async_trait]
impl crate::session::Router for GatewayRouter {
    async fn route(&self) -> Result<(TcpStream, Option<String>, u64)> {
        if let Some(cache) = &self.route_cache {
            cache.invalidate_name(&self.name);
        }
        let (stream, control, epoch, _) = self.route_with_record(false).await?;
        Ok((stream, control, epoch))
    }

    fn start_touching(&self, address: String) -> Option<Arc<dyn Send + Sync>> {
        Some(self.heartbeats.register(&self.name, address, &self.options))
    }
}

/// The open connection to the deployment's holder, and that holder's control address.
async fn route(router: &GatewayRouter) -> Result<(TcpStream, Option<String>, u64, String)> {
    let directory = &router.directory;
    let name = router.name.as_str();
    let options = &router.options;
    let record = directory.deployment_by_name(name).await?
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/unknown-deployment", format!("No deployment is named {name}")))?;
    if router.deployment.as_deref().is_some_and(|id| id != record.id.as_str()) {
        return Err(Anomaly::incorrect("rtdb.multi/install-identity", format!("Database {name} has another installation ID")));
    }
    match record.lifecycle {
        Lifecycle::Live | Lifecycle::Quarantined => {}
        Lifecycle::Restoring => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/restoring", format!("{name}'s checkpoint is being restored; retry shortly"))),
        Lifecycle::Vacant => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/vacant", format!("{name} has no placement in this cell"))),
        Lifecycle::Deleting | Lifecycle::Deleted => return Err(Anomaly::incorrect("rtdb.multi/deleted", format!("{name} has been deleted"))),
    }
    if let Some(holder) = &record.holder
        && let Some(member) = directory.member(holder).await?
        && record.may_hold_on(&member, options.placement_clock.now_ms())
    {
        return match attach_writer(directory.as_ref(), &record, &member, options, router.route_cache.as_deref()).await {
            Err(error) if error.code == control::NOT_CLAIMABLE => Err(writer_changed()),
            result => result,
        };
    }
    let reserved = if let Some(intent) = record.active_move(options.placement_clock.now_ms()) {
        directory.member(&intent.target).await?.filter(|member| record.may_place_on(member, options.placement_clock.now_ms()))
    } else {
        None
    };
    let members = router.roster.read(directory).await?;
    let mut candidates = writer_candidates(&record, &members, options.placement_clock.now_ms());
    if let Some(reserved) = &reserved {
        candidates.retain(|member| member.id != reserved.id);
        candidates.insert(0, reserved);
    }
    let record = &record;
    let route_cache = router.route_cache.as_deref();
    first_candidate(candidates, WRITER_STAGGER, |candidate| async move {
        let Some(member) = directory.member(&candidate.id).await?.filter(|member| record.may_place_on(member, options.placement_clock.now_ms())) else {
            return Err(no_route_node());
        };
        attach_writer(directory.as_ref(), record, &member, options, route_cache).await
    }).await
}

async fn first_candidate<C, T, F: Future<Output = Result<T>>>(
    candidates: Vec<C>, stagger: Duration, mut attempt: impl FnMut(C) -> F,
) -> Result<T> {
    let mut candidates = candidates.into_iter().peekable();
    let mut pending = FuturesUnordered::new();
    let mut next_start = Instant::now();
    let mut failure = None;
    loop {
        if pending.is_empty() {
            let Some(candidate) = candidates.next() else {
                return Err(failure.unwrap_or_else(no_route_node));
            };
            pending.push(attempt(candidate));
            next_start = Instant::now() + stagger;
        }
        tokio::select! {
            biased;
            Some(result) = pending.next() => match result {
                Ok(route) => return Ok(route),
                Err(error) => {
                    if failure.as_ref().is_none_or(|earlier| failure_priority(&error) > failure_priority(earlier)) {
                        failure = Some(error);
                    }
                }
            },
            _ = tokio::time::sleep_until(next_start), if pending.len() < MAX_PENDING_CANDIDATES && candidates.peek().is_some() => {
                pending.push(attempt(candidates.next().unwrap()));
                next_start = Instant::now() + stagger;
            }
        }
    }
}

fn failure_priority(error: &Anomaly) -> u8 {
    if control::retryable_activation(&error.code) { 2 }
    else if matches!(error.code.as_ref(), control::NOT_CLAIMABLE | "rtdb.multi/no-node") { 1 }
    else { 3 }
}

fn no_route_node() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "No node can serve this deployment")
}

fn control_unreachable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, control::WRITER_CONTROL_UNREACHABLE, "The node's control endpoint is unreachable")
}

fn writer_changed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, control::CLAIM_CONTENDED, "The deployment's writer placement changed during routing")
}

async fn activate_candidate(address: &str, request: Request, wait: Duration, key: &control::ControlKey) -> Result<(Response, Option<u64>)> {
    control::call_with_pgwire_probe(address, request, wait, key).await.map_err(|error| {
        if control::unreachable_control(&error.code) { control_unreachable() } else { error }
    })
}

async fn attach_writer(directory: &dyn Directory, record: &DeploymentRecord, candidate: &MemberRecord,
                       options: &GatewayOptions, route_cache: Option<&PgwireRouteCache>) -> Result<(TcpStream, Option<String>, u64, String)> {
    let key = control::ControlKey(options.capabilities.clone());
    let request = Request::Activate { name: record.name.clone() };
    let wait = options.control_timeout.min(WRITER_CONTROL_TIMEOUT);
    let mut member_id = candidate.id.clone();
    let mut control = candidate.control_address.clone().ok_or_else(control_unreachable)?;
    let (mut response, mut probe) = activate_candidate(&control, request.clone(), wait, &key).await?;
    if let Response::Redirect { holder, .. } = &response && holder != member_id.as_str() {
        let member = directory.member(&MemberId(holder.clone())).await?
            .filter(|member| record.may_hold_on(member, options.placement_clock.now_ms())).ok_or_else(control_unreachable)?;
        member_id = member.id;
        control = member.control_address.ok_or_else(control_unreachable)?;
        (response, probe) = activate_candidate(&control, request, wait, &key).await?;
    }
    match response {
        Response::Held { address, epoch } => {
            let stream = connect_serving(&address, &control, probe, options).await?;
            let (fresh, member) = tokio::try_join!(directory.deployment(&record.id), directory.member(&member_id))?;
            let now_ms = options.placement_clock.now_ms();
            let Some((_, member)) = fresh.zip(member).filter(|(fresh, member)| {
                fresh.epoch == epoch && fresh.holder.as_ref() == Some(&member.id)
                    && matches!(fresh.lifecycle, Lifecycle::Live | Lifecycle::Quarantined)
                    && fresh.may_hold_on(member, now_ms) && member.control_address.as_deref() == Some(control.as_str())
            }) else {
                if let Some(cache) = route_cache {
                    cache.invalidate_deployment(&record.id);
                }
                return Err(writer_changed());
            };
            if let Some(cache) = route_cache {
                cache.record(
                    &record.name, record.id.clone(), address, control.clone(), probe, epoch,
                    Instant::now(), now_ms, member.lease_expires_at_ms,
                );
            }
            Ok((stream, Some(control), epoch, record.id.clone()))
        }
        Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
        _ => Err(control_unreachable()),
    }
}

pub(crate) fn writer_candidates<'a>(record: &DeploymentRecord, members: &'a Members, now: i64) -> Vec<&'a MemberRecord> {
    let nodes: Vec<_> = members.values().filter(|member| {
        record.may_place_on(member, now) && member.control_address.is_some()
    }).collect();
    rtdb_affinity::rank(&record.storage_identity(), &nodes, |member| member.id.as_str()).into_iter().copied().collect()
}

async fn connect(address: &str) -> Result<TcpStream> {
    let stream = TcpStream::connect(address).await.map_err(io)?;
    stream.set_nodelay(true).map_err(io)?;
    Ok(stream)
}

fn writer_unreachable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, control::WRITER_PGWIRE_UNREACHABLE, "The writer's pgwire endpoint is unreachable")
}

async fn connect_serving(address: &str, control: &str, probe: Option<u64>, options: &GatewayOptions) -> Result<TcpStream> {
    let timeout = options.control_timeout.min(WRITER_DIAL_TIMEOUT);
    let key = control::ControlKey(options.capabilities.clone());
    let direct = async {
        let mut stream = connect(address).await?;
        if probe.is_some() { check_pgwire_serving(&mut stream, rtdb_pgwire::SERVING_STARTUP).await?; }
        Ok::<_, Anomaly>(stream)
    };
    if let Ok(Ok(stream)) = tokio::time::timeout(timeout, direct).await { return Ok(stream); }
    let relay = async {
        let mut stream = control::open_pgwire(control, timeout, &key).await?;
        check_pgwire_serving(&mut stream, rtdb_pgwire::SERVING_STARTUP).await?;
        Ok::<_, Anomaly>(stream)
    };
    if let Ok(Ok(stream)) = tokio::time::timeout(timeout, relay).await { return Ok(stream); }
    if let Some(before) = probe
        && matches!(control::ping(control, timeout, &key).await, Ok(Some(after)) if after != before)
        && let Ok(Ok(stream)) = tokio::time::timeout(timeout, connect(address)).await
    {
        return Ok(stream);
    }
    Err(writer_unreachable())
}

async fn check_pgwire_serving(stream: &mut TcpStream, preface: [u8; 8]) -> Result<()> {
    stream.write_all(&preface).await.map_err(io)?;
    let mut reply = [0; rtdb_pgwire::SERVING_REPLY.len()];
    stream.read_exact(&mut reply).await.map_err(io)?;
    if reply == rtdb_pgwire::SERVING_REPLY { Ok(()) } else { Err(writer_unreachable()) }
}

pub(crate) async fn probe_pgwire(address: &str, timeout: Duration, serving_probe: bool) -> bool {
    let probe = async {
        let mut stream = connect(address).await?;
        if serving_probe { check_pgwire_serving(&mut stream, rtdb_pgwire::SERVING_PROBE).await?; }
        Ok::<_, Anomaly>(())
    };
    matches!(tokio::time::timeout(timeout, probe).await, Ok(Ok(())))
}

/// Returns None for a cancel request, which this gateway does not forward.
async fn read_startup(mut client: Client, tls: Option<Arc<rustls::ServerConfig>>) -> Result<Option<(Client, Startup)>> {
    let mut encrypted = false;
    loop {
        let length = client.read_i32().await.map_err(io)?;
        let length = usize::try_from(length).ok().filter(|length| (8..=MAXIMUM_STARTUP_BYTES).contains(length))
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/startup", "Startup message length is out of range"))?;
        let mut body = vec![0; length - 4];
        client.read_exact(&mut body).await.map_err(io)?;
        let code = i32::from_be_bytes(body[..4].try_into().expect("four bytes"));
        match code {
            SSL_REQUEST if length == 8 => {
                if let Some(tls) = tls.as_ref().filter(|_| !encrypted) {
                    client.write_all(b"S").await.map_err(io)?;
                    client = Box::new(TlsAcceptor::from(Arc::clone(tls)).accept(client).await.map_err(io)?);
                    encrypted = true;
                } else {
                    client.write_all(b"N").await.map_err(io)?;
                    client.flush().await.map_err(io)?;
                }
            }
            GSSENC_REQUEST if length == 8 => {
                client.write_all(b"N").await.map_err(io)?;
                client.flush().await.map_err(io)?;
            }
            CANCEL_REQUEST if length == 16 => return Ok(None),
            PROTOCOL_3 => {
                if tls.is_some() && !encrypted {
                    refuse(&mut client, "08004", "This gateway requires TLS").await?;
                    return Ok(None);
                }
                let mut parameters = BTreeMap::new();
                let mut fields = body[4..].split(|byte| *byte == 0).map(|field| String::from_utf8_lossy(field).into_owned());
                while let (Some(key), Some(value)) = (fields.next(), fields.next()) {
                    if key.is_empty() { break; }
                    parameters.insert(key, value);
                }
                // Only a gateway grants capabilities: one a client sends is dropped.
                parameters.remove(rtdb_pgwire::CAPABILITY_PARAMETER);
                parameters.retain(|key, _| !key.eq_ignore_ascii_case(rtdb_pgwire::REQUIRED_INSTALLATION_PARAMETER)
                    && !key.eq_ignore_ascii_case(rtdb_pgwire::VERIFIED_INSTALLATION_PARAMETER));
                return Ok(Some((client, Startup { bytes: encode_startup(&parameters), parameters })));
            }
            _ => return Err(Anomaly::incorrect("rtdb.multi/startup", format!("Unsupported startup code {code}"))),
        }
    }
}

/// A protocol-3 startup message carrying `parameters`.
pub(crate) fn encode_startup(parameters: &BTreeMap<String, String>) -> Vec<u8> {
    let mut body = PROTOCOL_3.to_be_bytes().to_vec();
    for (key, value) in parameters { for field in [key, value] { body.extend_from_slice(field.as_bytes()); body.push(0); } }
    body.push(0);
    let mut bytes = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    bytes.extend_from_slice(&body);
    bytes
}

async fn refuse(client: &mut (impl AsyncWrite + Unpin), sqlstate: &str, message: &str) -> Result<()> {
    let mut fields = Vec::new();
    for (tag, value) in [(b'S', "FATAL"), (b'V', "FATAL"), (b'C', sqlstate), (b'M', message)] {
        fields.push(tag);
        fields.extend_from_slice(value.as_bytes());
        fields.push(0);
    }
    fields.push(0);
    let mut frame = vec![b'E'];
    frame.extend_from_slice(&((fields.len() + 4) as i32).to_be_bytes());
    frame.extend_from_slice(&fields);
    client.write_all(&frame).await.map_err(io)?;
    client.flush().await.map_err(io)
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/gateway-io", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_rustls::{TlsConnector, rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject}};

    // The repository's test certificate predates subject alternative names.
    // Pin it for this transport test and still verify the handshake signatures.
    #[derive(Debug)]
    struct PinnedCertificate(CertificateDer<'static>);

    impl rustls::client::danger::ServerCertVerifier for PinnedCertificate {
        fn verify_server_cert(&self, certificate: &CertificateDer<'_>, _: &[CertificateDer<'_>], _: &ServerName<'_>, _: &[u8], _: rustls::pki_types::UnixTime) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            if certificate.as_ref() != self.0.as_ref() {
                return Err(rustls::Error::General("Unexpected gateway test certificate".into()));
            }
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(&self, message: &[u8], certificate: &CertificateDer<'_>, signature: &rustls::DigitallySignedStruct) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls12_signature(message, certificate, signature, &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms)
        }

        fn verify_tls13_signature(&self, message: &[u8], certificate: &CertificateDer<'_>, signature: &rustls::DigitallySignedStruct) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            rustls::crypto::verify_tls13_signature(message, certificate, signature, &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms)
        }

        fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
            rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms.supported_schemes()
        }
    }

    #[tokio::test]
    async fn the_gateway_refuses_a_restoring_placement() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let mut record = DeploymentRecord::new("shop", "acme", 0);
        record.lifecycle = Lifecycle::Restoring;
        directory.create_deployment(record).await.unwrap();
        let router = GatewayRouter {
            directory,
            name: "shop".into(),
            deployment: None,
            options: GatewayOptions::new(crate::capability::CellSecret::generate().unwrap().into()),
            heartbeats: Arc::default(),
            roster: Arc::default(),
            route_cache: None,
        };
        assert_eq!(route(&router).await.unwrap_err().code, "rtdb.multi/restoring");
    }

    #[tokio::test]
    async fn reconnect_refuses_a_different_deployment_with_the_same_name() {
        let directory = rtdb_directory::MemoryDirectory::new();
        directory.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let router = GatewayRouter {
            directory, name: "shop".into(), deployment: Some("original".into()),
            options: GatewayOptions::new(crate::capability::CellSecret::generate().unwrap().into()), heartbeats: Arc::new(Heartbeats::default()),
            roster: Arc::default(), route_cache: None,
        };
        let result = crate::session::Router::route(&router).await;
        assert_eq!(result.unwrap_err().code, "rtdb.multi/install-identity");
    }

    #[tokio::test]
    async fn a_redirect_uses_the_new_holders_confirmed_endpoint_and_epoch() {
        use rtdb_directory::{MemberPool, MemberRole, MemberState};

        struct Answer {
            response: Response,
            placement: Option<(Arc<rtdb_directory::MemoryDirectory>, DeploymentRecord)>,
        }

        #[async_trait::async_trait]
        impl control::Handler for Answer {
            async fn handle(&self, request: Request) -> Response {
                assert!(matches!(request, Request::Activate { name } if name == "shop"));
                if let Some((directory, placement)) = &self.placement {
                    directory.replace_deployment(placement.clone(), placement.version).await.applied().unwrap();
                }
                self.response.clone()
            }
        }

        let directory = rtdb_directory::MemoryDirectory::new();
        let source_control = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_control = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hinted = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ready = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_address = target_control.local_addr().unwrap();
        let member = |id: &str, control: &TcpListener| MemberRecord {
            assigned_writer: None, id: MemberId(id.into()),
            role: MemberRole::Node,
            address: hinted.local_addr().unwrap().to_string(),
            control_address: Some(control.local_addr().unwrap().to_string()),
            availability_zone: "a".into(),
            engine_version: "0".into(),
            lease_expires_at_ms: rtdb_directory::now_ms() + 60_000,
            state: MemberState::Eligible,
            drain_target_engine: None,
            pool: MemberPool::General,
            storage_namespaces: None,
            version: 0,
        };
        let source = directory.register_member(member("source", &source_control)).await.unwrap();
        let target = directory.register_member(member("target", &target_control)).await.unwrap();
        let mut deployment = DeploymentRecord::new("shop", "acme", 0);
        deployment.holder = Some(source.id);
        deployment.epoch = 1;
        let deployment = directory.create_deployment(deployment).await.unwrap();
        let mut moved = deployment.clone();
        moved.holder = Some(target.id.clone());
        moved.epoch += 1;
        let moved_epoch = moved.epoch;

        let stop = CancellationToken::new();
        let secret: Arc<_> = crate::capability::CellSecret::generate().unwrap().into();
        let key = control::ControlKey(secret.clone());
        let source = tokio::spawn(control::serve(source_control, Arc::new(Answer {
            response: Response::Redirect { holder: target.id.to_string(), address: hinted.local_addr().unwrap().to_string() },
            placement: Some((Arc::clone(&directory), moved)),
        }), key.clone(), stop.clone()));
        let target = tokio::spawn(control::serve(target_control, Arc::new(Answer {
            response: Response::Held { address: ready.local_addr().unwrap().to_string(), epoch: moved_epoch },
            placement: None,
        }), key.clone(), stop.clone()));
        let router = GatewayRouter {
            directory, name: deployment.name.clone(), deployment: Some(deployment.id),
            options: GatewayOptions::new(secret),
            heartbeats: Arc::new(Heartbeats::default()), roster: Arc::default(), route_cache: None,
        };
        let (server, control, epoch, _) = route(&router).await.unwrap();
        assert_eq!(server.peer_addr().unwrap(), ready.local_addr().unwrap());
        assert_eq!(control.as_deref(), Some(target_address.to_string().as_str()));
        assert_eq!(epoch, moved_epoch);

        let mut current = router.directory.deployment_by_name("shop").await.unwrap().unwrap();
        current.epoch += 1;
        let version = current.version;
        router.directory.replace_deployment(current, version).await.applied().unwrap();
        assert_eq!(route(&router).await.unwrap_err().code, control::CLAIM_CONTENDED);

        stop.cancel();
        source.await.unwrap().unwrap();
        target.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn gateway_requires_tls_before_routing_startup() {
        let certificate = CertificateDer::from_pem_slice(include_bytes!("../../../../src/test/resources/xtdb/pgwire/xtdb.example.com.crt")).unwrap();
        let key = PrivateKeyDer::from_pem_slice(include_bytes!("../../../../src/test/resources/xtdb/pgwire/xtdb.example.com.key")).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions().unwrap().dangerous()
            .with_custom_certificate_verifier(Arc::new(PinnedCertificate(certificate)))
            .with_no_client_auth();
        let tls = Arc::new(server);
        let parameters = BTreeMap::from([("database".into(), "tenant".into())]);
        let message = encode_startup(&parameters);

        let (mut socket, server) = tokio::io::duplex(4096);
        socket.write_all(&message).await.unwrap();
        assert!(read_startup(Box::new(server), Some(Arc::clone(&tls))).await.unwrap().is_none());
        assert_eq!(socket.read_u8().await.unwrap(), b'E');

        let (mut socket, server) = tokio::io::duplex(4096);
        let read = tokio::spawn(async move { read_startup(Box::new(server), Some(tls)).await.unwrap().unwrap().1 });
        socket.write_i32(8).await.unwrap();
        socket.write_i32(SSL_REQUEST).await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), b'S');
        let mut socket = TlsConnector::from(Arc::new(client))
            .connect(ServerName::try_from("xtdb.example.com").unwrap(), socket).await.unwrap();
        socket.write_all(&message).await.unwrap();
        socket.flush().await.unwrap();
        assert_eq!(read.await.unwrap().parameters, parameters);
    }

    #[tokio::test]
    async fn simultaneous_sessions_share_backend_heartbeats_until_the_last_disconnect() {
        let heartbeats = Arc::new(Heartbeats::default());
        let options = GatewayOptions::new(crate::capability::CellSecret::generate().unwrap().into());
        let first = heartbeats.register("shop", "old".to_owned(), &options);
        let second = heartbeats.register("shop", "old".to_owned(), &options);
        let moved = heartbeats.register("shop", "new".to_owned(), &options);
        let other = heartbeats.register("other-shop", "old".to_owned(), &options);
        assert!(Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &moved));
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!(heartbeats.0.lock().len(), 3);

        drop(first);
        assert_eq!(heartbeats.0.lock().len(), 3);
        drop(second);
        let active = heartbeats.0.lock();
        assert!(!active.contains_key(&("shop".to_owned(), "old".to_owned())));
        assert_eq!(active.len(), 2);
        drop(active);
        drop((moved, other));
        assert!(heartbeats.0.lock().is_empty());
    }

    #[test]
    fn pgwire_route_cache_respects_ttl_lease_installation_and_invalidation() {
        let cache = PgwireRouteCache::default();
        let t0 = Instant::now();
        let now_ms = 20_000i64;

        assert!(cache.lookup("shop", None, t0, now_ms).is_none());
        cache.record("shop", "dep-1".into(), "127.0.0.1:5432".into(), "127.0.0.1:7001".into(), Some(1), 4, t0, now_ms, now_ms + 50);
        let hit = cache.lookup("shop", Some("dep-1"), t0 + Duration::from_millis(10), now_ms + 49).unwrap();
        assert_eq!(hit.epoch, 4);
        assert_eq!(hit.address, "127.0.0.1:5432");
        assert!(cache.lookup("shop", Some("dep-other"), t0 + Duration::from_millis(10), now_ms + 49).is_none());
        assert!(cache.lookup("shop", Some("dep-1"), t0 + Duration::from_millis(10), now_ms + 50).is_none());

        cache.record("shop", "dep-1".into(), "127.0.0.1:5432".into(), "127.0.0.1:7001".into(), None, 5, t0, now_ms, now_ms + 60_000);
        cache.record("other", "dep-2".into(), "127.0.0.1:5433".into(), "127.0.0.1:7002".into(), None, 2, t0, now_ms, now_ms + 60_000);
        assert!(cache.lookup("shop", None, t0 + Duration::from_millis(100), now_ms + 100).is_some());
        assert!(cache.lookup("shop", None, t0 + ROUTE_CACHE_TTL, now_ms + 100).is_none());

        cache.record("shop", "dep-1".into(), "127.0.0.1:5432".into(), "127.0.0.1:7001".into(), None, 5, t0, now_ms, now_ms + 60_000);
        cache.invalidate_deployment("dep-1");
        assert!(cache.lookup("shop", None, t0, now_ms).is_none());
        assert!(cache.lookup("other", None, t0, now_ms).is_some());

        cache.invalidate_name("other");
        assert!(cache.lookup("other", None, t0, now_ms).is_none());
    }

}
