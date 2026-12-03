//! Starts the `rtdb-multi` service modes: node, worker, ingress (the edge) and control (SPEC §6.1, SPEC r4 §3.3).
//!
//! Each process but the edge holds one key for its life and presents its node certificate on every channel (P6); the
//! edge only splices bytes and holds none. No mode keeps
//! durable state (R2); no mode needs a control service to serve (R4).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::MemoryBudget;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_server::{PlacedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::agent::{Agent, AgentOptions, AgentParts, Residences};
use crate::front::{Front, Listeners};
use crate::ingress::{Ingress, IngressOptions};
use crate::relay::NodeHandler;

/// How long a node's drain may take: inside ECS's `stopTimeout = 90` (SPEC §5.5).
pub const DRAIN_WITHIN: Duration = Duration::from_secs(80);

pub struct NodeSettings {
    pub identity: NodeIdentity,
    /// The registers (`route/`, `name/`, `member/`, `due/`): `--registers`.
    pub registers: rtdb_directory::Registers,
    /// The head registers of the cell's pools (SPEC r4 §5.2), through Logkeeper.
    pub logs: Arc<dyn crate::cell::Logs>,
    /// The certificate's renewal standing, from `rtdb_identity::Renewal::standing`.
    pub standing: watch::Receiver<Standing>,
    /// Also opens the pool's storage domain (`residence::residences`), once the serving node exists: its writers
    /// tell the node's erasure observer, and wake parked descendants through the cell.
    pub configuration: NodeConfiguration,
    pub allocation_limit_bytes: usize,
    /// The node's execution memory, shared by the serving engine and the storage domain's databases.
    pub memory: Arc<MemoryBudget>,
    /// Where the node accepts verified peers: operator requests, the control process's acts and its pool's nodes.
    pub peer: SocketAddr,
    /// Where the node accepts client TLS from the edge (`front`): the peer listener's host at the cell's client port.
    pub client: SocketAddr,
    /// The certificate the node presents to clients for its cell's database names.
    pub client_tls: Arc<tokio_rustls::rustls::ServerConfig>,
    /// The address peers use when the listener binds on all interfaces.
    pub advertise_host: Option<String>,
    /// Where the node serves its disk cache to its zone's nodes and workers (`--peer-cache-port`, default
    /// `zone_peers::PEER_CACHE_PORT`, on the peer listener's IP); `None` keeps it out of the peer cache.
    /// `peerCache.enabled: false` does too.
    pub peer_cache: Option<SocketAddr>,
    pub cache_dir: PathBuf,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    pub local_compaction: bool,
    pub agent: AgentOptions,
}

/// A running node. Dropping it does not stop it; call `shutdown` (drain, then stop) or `kill`.
pub struct RunningNode {
    pub server: ServerHandle,
    pub agent: Arc<Agent>,
    pub peer_address: SocketAddr,
    cancellation: CancellationToken,
    tasks: JoinSet<Result<()>>,
    /// The control plane's counters on the server's registry, published while the node runs.
    _metrics: rtdb_metrics::MetricRegistration,
}

pub async fn start_node(mut settings: NodeSettings) -> Result<RunningNode> {
    // The storage domain is opened from the configuration as given, before the node's own adjustments below.
    let storage_configuration = settings.configuration.clone();
    // The node's own listeners are reached only through its client front, which terminates client TLS.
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
    let placed = PlacedOptions {
        decision_clock: None,
        capabilities: None,
        flight_peer: None,
        exact_replicas: None,
    };
    let (server, driver) = Box::pin(ServerDriver::open_placed_application(
        settings.configuration, settings.allocation_limit_bytes, memory, placed,
    )).await?;
    // The writers' residences are built once the node is open. Their commit-time obligations become `due/` timers
    // before the commit is acknowledged (`cell::timers::TimerSink`).
    let pool = crate::peer::own_pool(&settings.identity.scope())?;
    let timer_sink = Agent::timer_sink(settings.registers.clone(), pool.clone(), &settings.identity.node().to_string());
    let residences = match crate::residence::residences(
        &storage_configuration, &settings.identity, &settings.memory, &settings.registers, &pool,
        server.disk_cache(), timer_sink as Arc<dyn rtdb_db::ObligationSink>, settings.logs.parent_roots(),
    ).await {
        Ok(residences) => residences,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    // The control plane's counters go on the registry the server runtime built, which its `/metrics` renders.
    let metrics = match crate::metrics::register(server.metrics()) {
        Ok(metrics) => metrics,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    let pgwire = server.primary_pgwire().ok_or_else(|| Anomaly::incorrect("rtdb.multi/no-pgwire", "A node needs a pgwire listener"))?.address();
    let listeners = Listeners { pgwire, flight_sql: server.addresses().flight_sql };
    let peer = TcpListener::bind(settings.peer).await.map_err(io)?;
    let client = TcpListener::bind(settings.client).await.map_err(io)?;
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
                identity: &settings.identity, registers: settings.registers.clone(),
                zone: agent_options.zone.clone(), settings: &peer_cache_settings, cache, lifetime, memory: &settings.memory,
                bind, advertise_host: settings.advertise_host.as_deref(),
            };
            agent_options.peer_cache = crate::zone_peers::join(peer, cancellation.clone(), &mut tasks).await?;
        }
    }
    let agent = Agent::new(AgentParts {
        identity: settings.identity.clone(), registers: settings.registers.clone(),
        logs: settings.logs, residences, node: server.node().clone(), addr, standing: settings.standing, options: agent_options,
    })?;
    tasks.spawn(driver.run());
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); tasks.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    let front = Arc::new(Front { agent: Arc::clone(&agent), registers: settings.registers.clone(), tls: settings.client_tls, listeners });
    tasks.spawn(crate::front::serve(client, front, cancellation.clone()));
    let handler = Arc::new(NodeHandler { agent: Arc::clone(&agent), registers: settings.registers });
    tasks.spawn(crate::peer::serve(peer, settings.identity, handler, cancellation.clone()));
    Ok(RunningNode { server, agent, peer_address, cancellation, tasks, _metrics: metrics })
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

pub struct IngressSettings {
    pub cell: rtdb_directory::Cell,
    /// The registers the edge resolves names over: `route/`, `name/`, `member/`, by IAM read grants.
    pub registers: rtdb_directory::Registers,
    /// The client listeners: pgwire, and Flight SQL when the cell serves it. The edge treats them alike.
    pub listeners: Vec<TcpListener>,
    pub options: IngressOptions,
}

/// Runs the edge until cancelled. It holds no certificate: it never terminates TLS or dials a peer.
pub async fn run_ingress(settings: IngressSettings, cancellation: CancellationToken) -> Result<()> {
    let ingress = Ingress::new(settings.registers, settings.cell, settings.options)?;
    let mut served = JoinSet::new();
    for listener in settings.listeners {
        served.spawn(crate::ingress::serve(listener, Arc::clone(&ingress), cancellation.clone()));
    }
    let mut failure = None;
    while let Some(result) = served.join_next().await {
        if let Ok(Err(error)) = result { failure.get_or_insert(error); }
    }
    failure.map_or(Ok(()), Err)
}

/// Runs the control process until cancelled (`control::run_control`).
pub async fn run_control(
    identity: NodeIdentity, registers: rtdb_directory::Registers, listen: SocketAddr, lifecycle: crate::lifecycle_api::LifecycleOptions,
    cancellation: CancellationToken,
) -> Result<()> {
    let listener = TcpListener::bind(listen).await.map_err(io)?;
    crate::control::run_control(identity, registers, listener, lifecycle, cancellation).await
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
