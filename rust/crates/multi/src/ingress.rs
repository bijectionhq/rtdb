//! Ingress (OD-SP16, SPEC §5.1 A1 to A4): terminates the client's TLS, resolves the SNI name to an incarnation and a
//! pool, walks the candidates with the preamble, and splices the client onto the node that answers `Accept`.
//!
//! Ingress never observes logs and decides nothing: names, route hints and members are cached P4 reads, and every
//! node may refuse. One action per verdict: `Accept` splices; `Redirect` tries the named node or the next candidate;
//! `HolderActive` backs off and retries the named holder, never the next candidate; `Overloaded` tries the next
//! candidate; `Gone` re-resolves the name. After `k` activations the client is refused.
//!
//! pgwire sessions keep their splice and replay across moves (`crate::session`); Flight SQL is spliced as bytes.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_directory::names::Resolution;
use rtdb_directory::{NameItem, Pool, Read, RouteItem, RouteState, Table};
use rtdb_identity::Role;
use rtdb_types::{Anomaly, AnomalyCategory, MemoryBudget, OverloadCause, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio_rustls::{TlsAcceptor, rustls};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::candidates::{self, Member, now_ms};
use crate::peer::{Answer, Dialer, Inc, NodeRef, Protocol, Request, Splice, Transport, Verdict, VouchedWire, incarnation};
use crate::session::{BackendStream, Placement, Router, Session, Vouched, Vouching};

const SSL_REQUEST: i32 = 80877103;
const GSSENC_REQUEST: i32 = 80877104;
const CANCEL_REQUEST: i32 = 80877102;
const PROTOCOL_3: i32 = 196608;
const MAXIMUM_STARTUP_BYTES: usize = 10_000;
const MAXIMUM_CACHE_ENTRIES: usize = 65_536;
const MAXIMUM_REDIRECTS: usize = 3;

pub const NAME_BUSY: &str = "rtdb.multi/name-busy";
pub const UNKNOWN_DATABASE: &str = "rtdb.multi/unknown-database";
pub const NO_NODE: &str = "rtdb.multi/no-node";

#[derive(Clone)]
pub struct IngressOptions {
    /// Activations per connection attempt (O5: `k = 3`).
    pub k: usize,
    /// How many times a `HolderActive` holder is retried, with jittered exponential backoff from `backoff`.
    pub holder_retries: u32,
    pub backoff: Duration,
    pub startup_timeout: Duration,
    /// How long established sessions may finish after the listener stops.
    pub shutdown_grace: Duration,
    pub maximum_connections: usize,
    pub maximum_connections_per_database: usize,
    pub maximum_buffered_bytes: usize,
    pub name_ttl: Duration,
    pub route_ttl: Duration,
    pub members_ttl: Duration,
    /// The timeout for one peer dial and preamble.
    pub peer_timeout: Duration,
}

impl Default for IngressOptions {
    fn default() -> Self {
        Self {
            k: 3, holder_retries: 6, backoff: Duration::from_millis(50),
            startup_timeout: crate::session::STARTUP_WITHIN, shutdown_grace: Duration::ZERO,
            maximum_connections: 4096, maximum_connections_per_database: 256,
            maximum_buffered_bytes: crate::session::DEFAULT_GATEWAY_FRAME_BYTES,
            name_ttl: Duration::from_secs(5), route_ttl: Duration::from_secs(2), members_ttl: Duration::from_secs(2),
            peer_timeout: Duration::from_secs(2),
        }
    }
}

/// A bounded cache with a time to live. A stale entry costs one `Redirect` or one `Gone` (T2).
struct Cache<K, V> { ttl: Duration, entries: Mutex<HashMap<K, (Instant, V)>> }

impl<K: Eq + Hash + Clone, V: Clone> Cache<K, V> {
    fn new(ttl: Duration) -> Self { Self { ttl, entries: Mutex::default() } }

    fn get(&self, key: &K) -> Option<V> {
        let mut entries = self.entries.lock();
        match entries.get(key) {
            Some((at, value)) if at.elapsed() < self.ttl => Some(value.clone()),
            Some(_) => { entries.remove(key); None }
            None => None,
        }
    }

    fn put(&self, key: K, value: V) {
        let mut entries = self.entries.lock();
        if entries.len() >= MAXIMUM_CACHE_ENTRIES && !entries.contains_key(&key) {
            let ttl = self.ttl;
            entries.retain(|_, (at, _)| at.elapsed() < ttl);
            if entries.len() >= MAXIMUM_CACHE_ENTRIES && let Some(evict) = entries.keys().next().cloned() { entries.remove(&evict); }
        }
        entries.insert(key, (Instant::now(), value));
    }

    fn invalidate(&self, key: &K) { self.entries.lock().remove(key); }
}

/// What a name resolves to (A1): the incarnation and the pools to try, in order.
#[derive(Clone, Debug)]
pub struct Resolved { pub inc: Inc, pub pools: Vec<Pool> }

pub struct Ingress {
    table: Arc<dyn Table>,
    dialer: Dialer,
    options: IngressOptions,
    names: Cache<String, NameItem>,
    routes: Cache<(Pool, Inc), Option<RouteItem>>,
    members: Cache<Pool, Arc<Vec<Member>>>,
    connections: Arc<Semaphore>,
    per_database: Mutex<BTreeMap<String, usize>>,
}

impl Ingress {
    pub fn new(table: Arc<dyn Table>, dialer: Dialer, options: IngressOptions) -> Result<Arc<Self>> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&options.maximum_connections) || options.maximum_connections_per_database == 0 || options.k == 0 {
            return Err(Anomaly::incorrect("rtdb.multi/ingress-limits", "Ingress connection limits and k must be positive"));
        }
        Ok(Arc::new(Self {
            names: Cache::new(options.name_ttl), routes: Cache::new(options.route_ttl), members: Cache::new(options.members_ttl),
            connections: Arc::new(Semaphore::new(options.maximum_connections)), per_database: Mutex::default(),
            table, dialer, options,
        }))
    }

    /// A1: SNI name to incarnation and pools. `Creating`, `Dropping` and `Restoring` are refused retryably; `Moving`
    /// tries the target pool first. A cached name is an eventual read; a re-resolve after `Gone` is consistent.
    pub async fn resolve(&self, name: &str, fresh: bool) -> Result<Resolved> {
        let cached = if fresh { None } else { self.names.get(&name.to_owned()) };
        let item = match cached {
            Some(item) => item,
            None => {
                let read = if fresh { Read::Consistent } else { Read::Eventual };
                let item = self.table.name(name, read).await?.ok_or_else(|| unknown(name))?.value;
                self.names.put(name.to_owned(), item.clone());
                item
            }
        };
        match item.resolve() {
            Resolution::Serve { inc, pools } => Ok(Resolved { inc: Inc(inc.0), pools }),
            Resolution::Retry => Err(Anomaly::new(AnomalyCategory::Unavailable, NAME_BUSY, format!("{name} is changing; retry shortly"))),
            Resolution::Gone => Err(unknown(name)),
        }
    }

    async fn route(&self, pool: &Pool, inc: Inc) -> Option<RouteItem> {
        let key = (pool.clone(), inc);
        if let Some(route) = self.routes.get(&key) { return route; }
        let route = self.table.route(pool, incarnation(inc), Read::Eventual).await.ok()?.map(|route| route.value);
        self.routes.put(key, route.clone());
        route
    }

    async fn members(&self, pool: &Pool) -> Result<Arc<Vec<Member>>> {
        if let Some(members) = self.members.get(pool) { return Ok(members); }
        let members = Arc::new(candidates::members(self.table.as_ref(), pool, Read::Eventual).await?);
        self.members.put(pool.clone(), Arc::clone(&members));
        Ok(members)
    }

    /// A1 to A4 for `name`: the spliced stream, its tenure epoch, and the incarnation it serves.
    pub async fn connect(&self, name: &str, splice: &Splice) -> Result<(Box<dyn Transport>, u64, Inc)> {
        self.connect_with(name, Some(splice)).await
    }

    /// `activate` without a client, for a due obligation (SPEC §5.13): the walk of one pool, answered `Accept` by the node
    /// that holds `inc` afterwards. Duplicate-safe: a node that already holds `inc` answers `Accept` at once.
    pub async fn wake(&self, pool: &Pool, inc: Inc) -> Result<u64> {
        match self.walk(inc, pool, None, None).await? {
            Walked::Spliced(_, epoch) => Ok(epoch),
            Walked::Gone(_) => Err(Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_DATABASE, format!("{inc} has ended"))),
            Walked::Exhausted => Err(Anomaly::new(AnomalyCategory::Unavailable, NO_NODE, format!("No node of {} could activate {inc}", pool.as_str()))),
        }
    }

    async fn connect_with(&self, name: &str, splice: Option<&Splice>) -> Result<(Box<dyn Transport>, u64, Inc)> {
        let mut resolved = self.resolve(name, false).await?;
        let mut regone = false;
        loop {
            let mut gone = None;
            for pool in resolved.pools.clone() {
                match self.walk(resolved.inc, &pool, splice, Some(name)).await? {
                    Walked::Spliced(stream, epoch) => return Ok((stream, epoch, resolved.inc)),
                    Walked::Gone(rescope) => { gone = Some(rescope); break; }
                    Walked::Exhausted => {}
                }
            }
            match gone {
                None => return Err(Anomaly::new(AnomalyCategory::Unavailable, NO_NODE, format!("No node can serve {name} now"))),
                Some(_) if regone => return Err(unknown(name)),
                Some(rescope) => {
                    regone = true;
                    self.names.invalidate(&name.to_owned());
                    resolved = self.resolve(name, true).await?;
                    if let Some(pool) = rescope.map(Pool::new) {
                        resolved.pools.retain(|candidate| *candidate != pool);
                        resolved.pools.insert(0, pool);
                    }
                }
            }
        }
    }

    /// A2 to A4 in one pool.
    /// `name` is the name `inc` was resolved from, passed on in `Activate` for the install's history window (O7).
    async fn walk(&self, inc: Inc, pool: &Pool, splice: Option<&Splice>, name: Option<&str>) -> Result<Walked> {
        let route = self.route(pool, inc).await;
        let members = self.members(pool).await?;
        let reference = |member: &Member| NodeRef { node: member.node.as_str().to_owned(), addr: Some(member.item.addr.clone()) };
        let mut steps: VecDeque<Step> = VecDeque::new();
        if splice.is_some()
            && let Some(route) = route.as_ref().filter(|route| route.state == RouteState::Awake)
            && let Some(hinted) = members.iter().find(|member| member.node == route.node)
        {
            steps.push_back(Step { node: reference(hinted), activate: false });
        }
        for candidate in candidates::candidates(inc, route.as_ref(), &members, now_ms()) {
            steps.push_back(Step { node: reference(candidate), activate: true });
        }
        let (mut activations, mut redirects, mut holder_retries) = (0usize, 0usize, 0u32);
        while let Some(step) = steps.pop_front() {
            if step.activate {
                if activations >= self.options.k { break; }
                activations += 1;
            }
            let addr = step.node.addr.clone()
                .or_else(|| members.iter().find(|member| member.node.as_str() == step.node.node).map(|member| member.item.addr.clone()));
            let Some(addr) = addr else { continue };
            let request = match splice {
                Some(splice) if !step.activate => Request::Connect { inc, splice: splice.clone() },
                _ => Request::Activate { inc, splice: splice.cloned(), name: name.map(str::to_owned) },
            };
            let Ok((answer, stream, peer)) = self.dialer.request(&addr, &request).await else { continue };
            // The certificate, not the address, says who answered.
            if peer.node.to_string() != step.node.node || peer.role != Role::Node || peer.scope.pool() != Some(pool.as_str()) { continue; }
            let Answer::Verdict(verdict) = answer else { continue };
            match verdict {
                Verdict::Accept { epoch } => return Ok(Walked::Spliced(Box::new(stream), epoch)),
                Verdict::Redirect { to: Some(to) } if redirects < MAXIMUM_REDIRECTS => {
                    redirects += 1;
                    steps.push_front(Step { node: to, activate: true });
                    // A redirect is not one of the k activations.
                    activations = activations.saturating_sub(usize::from(step.activate));
                }
                Verdict::Redirect { .. } | Verdict::Overloaded { .. } => {}
                Verdict::HolderActive { holder } => {
                    if holder_retries >= self.options.holder_retries { break; }
                    tokio::time::sleep(jittered(self.options.backoff, holder_retries)).await;
                    holder_retries += 1;
                    activations = activations.saturating_sub(usize::from(step.activate));
                    match holder {
                        Some(holder) => steps.push_front(Step { node: holder, activate: true }),
                        // Without a named holder, retry the same node after the backoff.
                        None => steps.push_front(step),
                    }
                }
                Verdict::Gone { rescope } => {
                    self.routes.invalidate(&(pool.clone(), inc));
                    return Ok(Walked::Gone(rescope));
                }
            }
        }
        self.routes.invalidate(&(pool.clone(), inc));
        Ok(Walked::Exhausted)
    }

    fn admit_database(self: &Arc<Self>, name: &str) -> Option<DatabaseConnection> {
        let mut counts = self.per_database.lock();
        let count = counts.entry(name.to_owned()).or_default();
        if *count >= self.options.maximum_connections_per_database { return None; }
        *count += 1;
        Some(DatabaseConnection { ingress: Arc::clone(self), name: name.to_owned() })
    }
}

#[derive(Clone, Debug)]
struct Step { node: NodeRef, activate: bool }

enum Walked { Spliced(Box<dyn Transport>, u64), Gone(Option<String>), Exhausted }

struct DatabaseConnection { ingress: Arc<Ingress>, name: String }

impl Drop for DatabaseConnection {
    fn drop(&mut self) {
        let mut counts = self.ingress.per_database.lock();
        if let Some(count) = counts.get_mut(&self.name) {
            *count -= 1;
            if *count == 0 { counts.remove(&self.name); }
        }
    }
}

fn jittered(base: Duration, attempt: u32) -> Duration {
    let ceiling = base.saturating_mul(1 << attempt.min(8));
    let jitter = uuid::Uuid::new_v4().as_u128() as u64 % (ceiling.as_millis() as u64 + 1);
    ceiling / 2 + Duration::from_millis(jitter / 2)
}

/// The session's way back to a holder after a move, a failover or a park: the same walk, vouching for its principal.
struct IngressRouter {
    ingress: Arc<Ingress>,
    name: String,
    protocol: Protocol,
    placement: watch::Sender<Placement>,
}

#[async_trait::async_trait]
impl Router for IngressRouter {
    async fn route(&self, vouched: Option<&Vouched>) -> Result<(BackendStream, u64)> {
        let splice = Splice { protocol: self.protocol, vouched: vouched.map(VouchedWire::from) };
        match self.ingress.connect(&self.name, &splice).await {
            Ok((stream, epoch, _)) => {
                self.placement.send_if_modified(|placement| {
                    let newer = epoch > placement.epoch;
                    if newer { placement.epoch = epoch; }
                    newer
                });
                Ok((stream, epoch))
            }
            Err(error) => {
                if error.code == UNKNOWN_DATABASE { self.placement.send_modify(|placement| placement.gone = true); }
                Err(error)
            }
        }
    }

    fn placement(&self) -> watch::Receiver<Placement> { self.placement.subscribe() }
}

/// Serves pgwire clients until cancelled. `tls` is the client-facing configuration: every client negotiates TLS, and
/// its SNI names the database.
pub async fn serve_pgwire(listener: TcpListener, ingress: Arc<Ingress>, tls: Arc<rustls::ServerConfig>, cancellation: CancellationToken) -> Result<()> {
    let frame_memory = MemoryBudget::new(ingress.options.maximum_buffered_bytes);
    serve(listener, Arc::clone(&ingress), cancellation, move |client, ingress, cancellation| {
        let frame_memory = Arc::clone(&frame_memory);
        let tls = Arc::clone(&tls);
        async move { pgwire_connection(client, ingress, tls, cancellation, frame_memory).await }
    }).await
}

/// Serves Flight SQL clients until cancelled: TLS with ALPN `h2`, then a byte splice to the holder.
pub async fn serve_flight(listener: TcpListener, ingress: Arc<Ingress>, tls: Arc<rustls::ServerConfig>, cancellation: CancellationToken) -> Result<()> {
    let mut tls = (*tls).clone();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    serve(listener, Arc::clone(&ingress), cancellation, move |client, ingress, _| {
        let acceptor = acceptor.clone();
        async move {
            let deadline = ingress.options.startup_timeout;
            let mut client = tokio::time::timeout(deadline, acceptor.accept(client)).await.map_err(|_| io_timeout())?.map_err(io)?;
            let name = client.get_ref().1.server_name().and_then(sni_name)
                .ok_or_else(|| Anomaly::incorrect("rtdb.multi/sni", "Flight SQL clients must name the database by SNI"))?;
            let _connection = ingress.admit_database(&name)
                .ok_or_else(|| Anomaly::overloaded_with(OverloadCause::Connections, "This database has reached its connection limit"))?;
            let splice = Splice { protocol: Protocol::FlightSql, vouched: None };
            let (mut backend, _, _) = ingress.connect(&name, &splice).await?;
            tokio::io::copy_bidirectional(&mut client, &mut backend).await.map_err(io)?;
            Ok(())
        }
    }).await
}

async fn serve<F, Fut>(listener: TcpListener, ingress: Arc<Ingress>, cancellation: CancellationToken, connection: F) -> Result<()>
where
    F: Fn(TcpStream, Arc<Ingress>, CancellationToken) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let tasks = TaskTracker::new();
    let sessions = CancellationToken::new();
    let _cancel_sessions = sessions.clone().drop_guard();
    loop {
        let (client, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => accepted.map_err(io)?,
        };
        let Ok(permit) = Arc::clone(&ingress.connections).try_acquire_owned() else { continue };
        let _ = client.set_nodelay(true);
        let cancellation = sessions.child_token();
        let session = connection(client, Arc::clone(&ingress), cancellation.clone());
        tasks.spawn(async move {
            let _permit = permit;
            if let Some(Err(error)) = cancellation.run_until_cancelled(session).await {
                tracing::debug!(target: "rtdb_multi::ingress", code = %error.code, "Ingress connection ended");
            }
        });
    }
    drop(listener);
    tasks.close();
    if !ingress.options.shutdown_grace.is_zero() && tokio::time::timeout(ingress.options.shutdown_grace, tasks.wait()).await.is_ok() {
        return Ok(());
    }
    sessions.cancel();
    tasks.wait().await;
    Ok(())
}

async fn pgwire_connection(
    client: TcpStream, ingress: Arc<Ingress>, tls: Arc<rustls::ServerConfig>, cancellation: CancellationToken, frame_memory: Arc<MemoryBudget>,
) -> Result<()> {
    let startup_deadline = tokio::time::Instant::now() + ingress.options.startup_timeout;
    let startup = tokio::time::timeout_at(startup_deadline, read_startup(client, tls));
    let Some(result) = cancellation.run_until_cancelled(startup).await else { return Ok(()) };
    let Some((mut client, mut startup)) = result.map_err(|_| io_timeout())?? else { return Ok(()) };
    let name = match startup.sni.clone().or_else(|| startup.parameters.get("database").cloned()) {
        Some(name) if !name.is_empty() => name,
        _ => return refuse(&mut client, "3D000", "The connection names no database: use SNI or the database parameter").await,
    };
    let Some(_connection) = ingress.admit_database(&name) else {
        return refuse(&mut client, "53300", "This database has reached its ingress connection limit").await;
    };
    startup.parameters.insert("database".into(), name.clone());
    startup.parameters.insert(rtdb_pgwire::GATEWAY_AWAIT_TOKEN_PARAMETER.into(), rtdb_pgwire::GATEWAY_REPLAY_VERSION.into());
    startup.parameters.insert(rtdb_pgwire::GATEWAY_SETTINGS_PARAMETER.into(), "on".into());
    let read_only = startup.read_only();
    let bytes = encode_startup(&startup.parameters);
    let router = Arc::new(IngressRouter {
        ingress: Arc::clone(&ingress), name: name.clone(), protocol: Protocol::Pgwire, placement: watch::channel(Placement::default()).0,
    });
    let first = tokio::time::timeout_at(startup_deadline, router.route(None)).await;
    let (backend, epoch) = match first {
        Ok(Ok(route)) => route,
        Err(_) => return refuse(&mut client, "57P03", "Timed out routing startup to the database's holder").await,
        Ok(Err(error)) => return refuse(&mut client, sqlstate(&error), error.message.as_deref().unwrap_or(&error.code)).await,
    };
    let vouching = Vouching { parameters: startup.parameters.clone(), read_only };
    let session = Session::new(Bytes::from(bytes), router, Some(vouching), !read_only).with_frame_memory(frame_memory);
    tokio::select! {
        _ = cancellation.cancelled() => Ok(()),
        outcome = session.run_before(client, backend, epoch, startup_deadline) => outcome,
    }
}

fn sqlstate(error: &Anomaly) -> &'static str {
    match error.code.as_str() {
        UNKNOWN_DATABASE => "3D000",
        NAME_BUSY | NO_NODE => "57P03",
        _ => "08006",
    }
}

/// The database name an SNI host names: its first DNS label.
fn sni_name(host: &str) -> Option<String> {
    host.split('.').next().filter(|label| !label.is_empty()).map(str::to_ascii_lowercase)
}

struct Startup { parameters: BTreeMap<String, String>, sni: Option<String> }

impl Startup {
    /// Whether startup requests a read-only session.
    fn read_only(&self) -> bool {
        let on = |value: &str| matches!(value.trim().to_ascii_lowercase().as_str(), "on" | "true" | "1" | "yes");
        self.parameters.get("default_transaction_read_only").is_some_and(|value| on(value))
            || self.parameters.get("target_session_attrs").is_some_and(|value| matches!(value.as_str(), "read-only" | "prefer-standby" | "standby"))
            || self.parameters.get("options").is_some_and(|options| options.split_whitespace().any(|option| option.trim_start_matches("-c").split_once('=')
                .is_some_and(|(key, value)| key.trim() == "default_transaction_read_only" && on(value))))
    }
}

type Client = Box<dyn Transport>;

/// One startup-phase message: its code, its length and its body after the code.
async fn read_message(reader: &mut (impl AsyncRead + Unpin)) -> Result<(i32, usize, Vec<u8>)> {
    let length = reader.read_i32().await.map_err(io)?;
    let length = usize::try_from(length).ok().filter(|length| (8..=MAXIMUM_STARTUP_BYTES).contains(length))
        .ok_or_else(|| Anomaly::incorrect("rtdb.multi/startup", "Startup message length is out of range"))?;
    let mut body = vec![0; length - 4];
    reader.read_exact(&mut body).await.map_err(io)?;
    let code = i32::from_be_bytes(body[..4].try_into().expect("four bytes"));
    Ok((code, length, body.split_off(4)))
}

/// Reads the client's startup, requiring TLS. Returns `None` for a cancel request, which ingress does not forward.
async fn read_startup(mut plain: TcpStream, tls: Arc<rustls::ServerConfig>) -> Result<Option<(Client, Startup)>> {
    loop {
        let (code, length, _) = read_message(&mut plain).await?;
        match code {
            SSL_REQUEST if length == 8 => break,
            GSSENC_REQUEST if length == 8 => {
                plain.write_all(b"N").await.map_err(io)?;
                plain.flush().await.map_err(io)?;
            }
            CANCEL_REQUEST if length == 16 => return Ok(None),
            PROTOCOL_3 => {
                refuse(&mut plain, "08004", "Ingress requires TLS").await?;
                return Ok(None);
            }
            _ => return Err(Anomaly::incorrect("rtdb.multi/startup", format!("Unsupported startup code {code}"))),
        }
    }
    plain.write_all(b"S").await.map_err(io)?;
    plain.flush().await.map_err(io)?;
    let mut client = TlsAcceptor::from(tls).accept(plain).await.map_err(io)?;
    let sni = client.get_ref().1.server_name().and_then(sni_name);
    let (code, _, body) = read_message(&mut client).await?;
    match code {
        CANCEL_REQUEST => Ok(None),
        PROTOCOL_3 => {
            let mut parameters = BTreeMap::new();
            let mut fields = body.split(|byte| *byte == 0).map(|field| String::from_utf8_lossy(field).into_owned());
            while let (Some(key), Some(value)) = (fields.next(), fields.next()) {
                if key.is_empty() { break; }
                parameters.insert(key, value);
            }
            // Only a node grants a vouched session: a capability a client sends is dropped.
            parameters.remove(rtdb_pgwire::CAPABILITY_PARAMETER);
            parameters.retain(|key, _| !key.eq_ignore_ascii_case(rtdb_pgwire::REQUIRED_INSTALLATION_PARAMETER)
                && !key.eq_ignore_ascii_case(rtdb_pgwire::VERIFIED_INSTALLATION_PARAMETER));
            Ok(Some((Box::new(client), Startup { parameters, sni })))
        }
        _ => Err(Anomaly::incorrect("rtdb.multi/startup", format!("Unsupported startup code {code}"))),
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
    client.write_all(&crate::session::error_frame(sqlstate, message).encode()).await.map_err(io)?;
    client.flush().await.map_err(io)
}

fn unknown(name: &str) -> Anomaly { Anomaly::new(AnomalyCategory::NotFound, UNKNOWN_DATABASE, format!("No database is named {name}")) }
fn io_timeout() -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/startup-timeout", "The client did not finish startup in time") }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/ingress-io", error.to_string()) }
