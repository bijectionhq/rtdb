//! Starts the four `rtdb` service modes: node, worker, ingress and reconcile (SPEC §6.1).
//!
//! Each process holds one key for its life and presents its node certificate on every channel (P6). No mode keeps
//! durable state (R2); no mode needs a control service to serve (R4).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::MemoryBudget;
use rtdb_directory::Table;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_journal_logkeeper::Keepers;
use rtdb_server::{PlacedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::agent::{Agent, AgentOptions, OwedSink, Residences};
use crate::ingress::{Ingress, IngressOptions};
use crate::peer::Dialer;
use crate::reconcile::{LifecycleHandler, ReconcileSettings, Reconciler, RequestActs};
use crate::relay::{Listeners, NodeHandler, Vouches};

/// How long a node's drain may take: inside ECS's `stopTimeout = 90` (SPEC §5.5).
pub const DRAIN_WITHIN: Duration = Duration::from_secs(80);
const PEER_TIMEOUT: Duration = Duration::from_secs(2);

pub struct NodeSettings {
    pub identity: NodeIdentity,
    pub table: Arc<dyn Table>,
    pub keepers: Keepers,
    /// The storage domain this node's pool belongs to: the lifecycle arms its due items there.
    pub domain: rtdb_directory::Domain,
    /// The certificate's renewal standing, from `rtdb_identity::Renewal::standing`.
    pub standing: watch::Receiver<Standing>,
    /// Also opens the pool's storage domain (`application::residences`), once the serving node exists: its holders
    /// tell the node's erasure observer, and wake parked descendants through the cell.
    pub configuration: NodeConfiguration,
    pub allocation_limit_bytes: usize,
    /// The node's execution memory, shared by the serving engine and the storage domain's databases.
    pub memory: Arc<MemoryBudget>,
    /// Where the node accepts verified peers: ingress preambles, admin and reconciler requests.
    pub peer: SocketAddr,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// Where the node serves its disk cache to its zone's nodes and workers (`--peer-cache-port`, default
    /// `zone_peers::PEER_CACHE_PORT`, on the peer listener's IP); `None` keeps it out of the peer cache.
    /// `peerCache.enabled: false` does too.
    pub peer_cache: Option<SocketAddr>,
    pub cache_dir: PathBuf,
    /// Whether this node's holders compact their own databases; off when the pool has workers.
    pub local_compaction: bool,
    pub agent: AgentOptions,
    /// The lifecycle handler's timings and `D_fork`.
    pub lifecycle: crate::application::LifecycleOptions,
}

/// A running node. Dropping it does not stop it; call `shutdown` (drain, then stop) or `kill`.
pub struct RunningNode {
    pub server: ServerHandle,
    pub agent: Arc<Agent>,
    pub peer_address: SocketAddr,
    cancellation: CancellationToken,
    tasks: JoinSet<Result<()>>,
}

pub async fn start_node(mut settings: NodeSettings) -> Result<RunningNode> {
    // The storage domain is opened from the configuration as given, before the node's own adjustments below.
    let storage_configuration = settings.configuration.clone();
    // The node's own listeners are reached only through the verified relay.
    if let Some(server) = settings.configuration.server.as_mut() { server.host = "127.0.0.1".into(); server.ssl = None; }
    if let Some(flight) = settings.configuration.flight_sql.as_mut() { flight.host = "127.0.0.1".into(); }
    if settings.configuration.disk_cache.is_none() {
        settings.configuration.disk_cache = Some(rtdb_server::config::DiskCacheSettings { path: settings.cache_dir.clone(), maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    if !settings.local_compaction { settings.configuration.compactor.threads = 0; }
    // Validates the adjusted configuration; the budget itself was sized before the residences were built.
    settings.configuration.node_options(settings.allocation_limit_bytes)?;
    let cache_root = settings.configuration.disk_cache.as_ref().map(|cache| cache.path.clone());
    let peer_cache_settings = settings.configuration.peer_cache.clone();
    let memory = Arc::clone(&settings.memory);
    let fence = Arc::new(FenceSlot::default());
    let vouches = Arc::new(Vouches::default());
    let placed = PlacedOptions {
        decision_clock: None,
        read_fence: Some(fence.clone() as Arc<dyn rtdb_node::ReadFence>),
        capabilities: Some(vouches.clone() as Arc<dyn rtdb_pgwire::CapabilityVerifier>),
        flight_peer: None,
        exact_replicas: None,
    };
    let (server, driver) = Box::pin(ServerDriver::open_placed_application(
        settings.configuration, settings.allocation_limit_bytes, memory, placed,
    )).await?;
    // The holders' residences are built once the node is open, so that a forced erasure reaches the node's
    // `ErasureObserver` (the metric `Node::metrics_provider` publishes). Their commit-time arms go through the agent,
    // which needs the residences: the sink is bound to it once it exists, and fails each arm before then.
    let owed_sink = OwedSink::new();
    let residences = match crate::application::residences(
        &storage_configuration, &settings.identity, &settings.keepers, &settings.memory, Arc::clone(&settings.table),
        server.node().erasure_observer(), server.disk_cache(), Arc::clone(&owed_sink) as Arc<dyn rtdb_db::ObligationSink>,
    ).await {
        Ok(residences) => residences,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    let pgwire = server.primary_pgwire().ok_or_else(|| Anomaly::incorrect("rtdb.multi/no-pgwire", "A node needs a pgwire listener"))?.address();
    let listeners = Listeners { pgwire, flight_sql: server.addresses().flight_sql };
    let peer = TcpListener::bind(settings.peer).await.map_err(io)?;
    let peer_address = peer.local_addr().map_err(io)?;
    let addr = advertised(peer_address, settings.advertise_host.as_deref())?;
    let cancellation = CancellationToken::new();
    let mut tasks = JoinSet::new();
    // The disk cache's lifetime orders this node in `rank`, and the zone's peers read its cache over mTLS.
    let mut agent_options = settings.agent;
    if let (Some(cache), Some(root)) = (server.disk_cache().cloned(), cache_root) {
        let lifetime = crate::zone_peers::cache_lifetime(&root)?;
        agent_options.cache = Some(lifetime.hyphenated().to_string());
        if let Some(bind) = settings.peer_cache {
            let peer = crate::zone_peers::PeerCache {
                identity: &settings.identity, table: Arc::clone(&settings.table), domain: settings.domain.clone(),
                zone: agent_options.zone.clone(), settings: &peer_cache_settings, cache, lifetime, memory: &settings.memory,
                bind, advertise_host: settings.advertise_host.as_deref(),
            };
            agent_options.peer_cache = crate::zone_peers::join(peer, cancellation.clone(), &mut tasks).await?;
        }
    }
    let agent = Agent::new(
        settings.identity.clone(), Arc::clone(&settings.table), settings.keepers.clone(), residences,
        server.node().clone(), addr, settings.standing, agent_options,
    )?;
    let lifecycle = crate::application::lifecycle(settings.table, settings.keepers, Arc::clone(&agent), settings.domain, settings.lifecycle);
    let _ = fence.agent.set(Arc::downgrade(&agent));
    owed_sink.bind(&agent);
    tasks.spawn(driver.run());
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); tasks.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    let handler = Arc::new(NodeHandler { agent: Arc::clone(&agent), lifecycle, listeners, vouches });
    tasks.spawn(crate::peer::serve(peer, settings.identity, handler, cancellation.clone()));
    Ok(RunningNode { server, agent, peer_address, cancellation, tasks })
}

impl RunningNode {
    /// `SIGTERM` (OD-SP12): drain within the stop timeout, then stop. Holdings not released by then fail over after `q_W`.
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = tokio::time::timeout(DRAIN_WITHIN, self.agent.drain()).await;
        self.stop().await
    }

    /// Stops serving without releasing: to the cell, this node has died.
    pub async fn kill(mut self) -> Result<()> { self.stop().await }

    /// Cancelled when the agent needs the process to exit: drained, certificate expiry, or every watchdog fired.
    pub fn exit(&self) -> CancellationToken { self.agent.exit() }

    async fn stop(&mut self) -> Result<()> {
        self.cancellation.cancel();
        self.server.shutdown();
        let mut failure = None;
        while let Some(result) = self.tasks.join_next().await {
            if let Ok(Err(error)) = result && error.category != AnomalyCategory::Interrupted {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

/// The read fence, filled once the agent that answers it exists.
#[derive(Default)]
struct FenceSlot { agent: std::sync::OnceLock<std::sync::Weak<Agent>> }

impl std::fmt::Debug for FenceSlot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("FenceSlot") }
}

#[async_trait::async_trait]
impl rtdb_node::ReadFence for FenceSlot {
    async fn confirm(&self, database: &str) -> Result<()> {
        let agent = self.agent.get().and_then(std::sync::Weak::upgrade).ok_or_else(crate::agent::not_held)?;
        rtdb_node::ReadFence::confirm(agent.as_ref(), database).await
    }

    fn hold_active_call(&self, database: &rtdb_node::Database) -> Option<Box<dyn Send + Sync>> {
        rtdb_node::ReadFence::hold_active_call(self.agent.get()?.upgrade()?.as_ref(), database)
    }
}

pub struct IngressSettings {
    pub identity: NodeIdentity,
    pub table: Arc<dyn Table>,
    /// The client-facing TLS configuration.
    pub tls: Arc<tokio_rustls::rustls::ServerConfig>,
    pub pgwire: TcpListener,
    pub flight: Option<TcpListener>,
    pub options: IngressOptions,
}

/// Runs ingress until cancelled.
pub async fn run_ingress(settings: IngressSettings, cancellation: CancellationToken) -> Result<()> {
    let ingress = Ingress::new(settings.table, Dialer::new(settings.identity, settings.options.peer_timeout)?, settings.options)?;
    let pgwire = crate::ingress::serve_pgwire(settings.pgwire, Arc::clone(&ingress), Arc::clone(&settings.tls), cancellation.clone());
    match settings.flight {
        Some(flight) => {
            let (pgwire, flight) = tokio::join!(pgwire, crate::ingress::serve_flight(flight, ingress, settings.tls, cancellation));
            pgwire.and(flight)
        }
        None => pgwire.await,
    }
}

pub struct ReconcileProcess {
    pub identity: NodeIdentity,
    pub table: Arc<dyn Table>,
    /// Resumes lifecycle operations whose due item fired.
    pub lifecycle: Arc<dyn LifecycleHandler>,
    /// Scratch installs for the restore drill; `None` turns the drill off.
    pub drill: Option<Arc<dyn Residences>>,
    pub settings: ReconcileSettings,
}

/// Runs the RT reconciler until cancelled. Its acts reach nodes through the same walk ingress uses.
pub async fn run_reconciler(process: ReconcileProcess, cancellation: CancellationToken) -> Result<()> {
    let dialer = Dialer::new(process.identity.clone(), PEER_TIMEOUT)?;
    let ingress = Ingress::new(Arc::clone(&process.table), dialer.clone(), IngressOptions::default())?;
    let acts = Arc::new(RequestActs { ingress, table: Arc::clone(&process.table), dialer });
    let reconciler = Arc::new(Reconciler {
        table: process.table, acts, lifecycle: process.lifecycle, drill: process.drill, settings: process.settings,
    });
    reconciler.run(cancellation).await
}

pub fn advertised(bound: SocketAddr, host: Option<&str>) -> Result<String> {
    let invalid = || Anomaly::incorrect("rtdb.multi/advertise", "A wildcard listener needs a routable advertised IP or DNS name");
    match host {
        None if !bound.ip().is_unspecified() => Ok(bound.to_string()),
        Some(host) => {
            if let Ok(address) = host.parse::<std::net::IpAddr>() {
                if address.is_unspecified() { return Err(invalid()); }
                return Ok(SocketAddr::new(address, bound.port()).to_string());
            }
            if !host.is_empty() && host.len() <= 253 && host.split('.').all(|part| {
                !part.is_empty() && part.len() <= 63 && !part.starts_with('-') && !part.ends_with('-')
                    && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            }) {
                return Ok(format!("{}:{}", host.to_ascii_lowercase(), bound.port()));
            }
            Err(invalid())
        }
        None => Err(invalid()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_listeners_advertise_a_reachable_address_and_bound_port() {
        let bound = "0.0.0.0:5432".parse().unwrap();
        assert!(advertised(bound, None).is_err());
        assert!(advertised(bound, Some("0.0.0.0")).is_err());
        assert_eq!(advertised(bound, Some("keeper.cell.internal")).unwrap(), "keeper.cell.internal:5432");
        assert_eq!(advertised(bound, Some("fd00::7")).unwrap(), "[fd00::7]:5432");
    }
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/listener", error.to_string()) }
