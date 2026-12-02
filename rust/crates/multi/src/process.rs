//! Starts the cell's application nodes and maintenance reaper.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_columnar::MemoryBudget;
use rtdb_directory::{Directory, MemberRole, WriterAssignment};
use rtdb_server::{PlacedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::agent::{AgentOptions, NodeAgent};
use crate::lease::{LeaseOptions, MemberLease, PlacementClock, Registration};

const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");
const NODE_DRAIN_TIMEOUT: Duration = Duration::from_secs(45);
const NODE_RETIRE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct NodeSettings {
    pub writer_assignment: Option<WriterAssignment>,
    pub configuration: NodeConfiguration,
    pub allocation_limit_bytes: usize,
    pub control: SocketAddr,
    /// The address peers use when the listeners bind on all interfaces.
    pub advertise_host: Option<String>,
    pub availability_zone: String,
    pub engine_version: Option<String>,
    pub agent: AgentOptions,
    pub lease: LeaseOptions,
    pub pool: rtdb_directory::MemberPool,
    /// Where this node keeps its cache of the cell's objects.
    pub cache_dir: PathBuf,
    /// Whether this node's holders compact their own deployments; off when the cell has compaction workers.
    pub local_compaction: bool,
    /// The cell's secret, so the node accepts the capabilities its gateways mint in place of a password.
    pub capabilities: Arc<crate::capability::CellSecret>,
}

/// A running node. Dropping it does not stop it; call `shutdown` or `kill`.
pub struct RunningNode {
    pub server: ServerHandle,
    pub agent: Arc<NodeAgent>,
    pub lease: Arc<MemberLease>,
    pub control_address: SocketAddr,
    pub pgwire_address: SocketAddr,
    cancellation: CancellationToken,
    lease_cancellation: CancellationToken,
    tasks: JoinSet<Result<()>>,
    // Dropping the JoinSet aborts the async tasks but cannot abort the receiver clock's blocking thread, which would then hold the caller's runtime shutdown forever.
    _stop_clock_on_drop: DropGuard,
}

pub async fn start_node(directory: Arc<dyn Directory>, settings: NodeSettings) -> Result<RunningNode> {
    start_node_with_placement_clock(directory, settings, PlacementClock::default()).await
}

pub async fn start_node_with_placement_clock(
    directory: Arc<dyn Directory>, settings: NodeSettings, clock: PlacementClock,
) -> Result<RunningNode> {
    start_placed_node(directory, settings, clock, #[cfg(feature = "dst")] None).await
}

#[cfg(feature = "dst")]
pub type ObjectStoreHook = Arc<dyn Fn(Arc<dyn rtdb_storage::ObjectStore>) -> Arc<dyn rtdb_storage::ObjectStore> + Send + Sync>;

#[cfg(feature = "dst")]
pub struct HostedSimulation {
    pub wrap_objects: ObjectStoreHook,
    pub journal_clock: Arc<dyn Fn() -> rtdb_types::Timestamp + Send + Sync>,
    pub heartbeat: crate::lease::HeartbeatHook,
}

#[cfg(feature = "dst")]
pub async fn start_simulated_node(
    directory: Arc<dyn Directory>, settings: NodeSettings, clock: PlacementClock, simulation: HostedSimulation,
) -> Result<RunningNode> {
    start_placed_node(directory, settings, clock, Some(simulation)).await
}

async fn start_placed_node(
    directory: Arc<dyn Directory>, mut settings: NodeSettings, clock: PlacementClock,
    #[cfg(feature = "dst")] simulation: Option<HostedSimulation>,
) -> Result<RunningNode> {
    let engine_version = settings.engine_version.take().unwrap_or_else(|| ENGINE_VERSION.into());
    crate::admin::validate_engine_version(&engine_version)?;
    let binding = settings.configuration.journal.as_ref().ok_or_else(|| {
        Anomaly::incorrect("rtdb.multi/application-journal", "The cell node requires a bound application journal")
    })?;
    let application = crate::application::CellApplication::connect(
        binding, &settings.configuration, settings.agent.storage.clone(),
    ).await?.with_application_grants(settings.agent.application_grants);
    #[cfg(feature = "dst")]
    let heartbeat = simulation.as_ref().map(|simulation| simulation.heartbeat.clone());
    #[cfg(feature = "dst")]
    let application = application.with_simulation(simulation);
    if let Some(assignment) = &settings.writer_assignment {
        assignment.validate()?;
        application.require_install_authority(assignment.authority, assignment.control_connection_sha256, Some(assignment.cell))?;
    }
    let storage_namespaces = application.storage_namespaces().await?;
    if settings.configuration.disk_cache.is_none() {
        settings.configuration.disk_cache = Some(rtdb_server::config::DiskCacheSettings { path: settings.cache_dir.clone(), maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    if !settings.local_compaction { settings.configuration.compactor.threads = 0; }
    let options = settings.configuration.node_options(settings.allocation_limit_bytes)?;
    let memory = MemoryBudget::new(options.execution_memory_bytes);
    let fence = Arc::new(FenceSlot { agent: Default::default() });
    let receiver_clock = crate::receiver_clock::ReceiverClock::new(Arc::clone(&directory), storage_namespaces.objects);
    let decision_clock: Arc<dyn rtdb_node::DecisionClock> = receiver_clock.clone();
    let publish_clock = settings.pool == rtdb_directory::MemberPool::General;
    let placed = PlacedOptions {
        decision_clock: Some(decision_clock),
        capabilities: Some(settings.capabilities.clone()),
        flight_peer: Some(settings.capabilities.clone()),
        exact_replicas: Some(fence.clone() as Arc<dyn rtdb_flight_sql::ExactReplicaResolver>),
        read_fence: Some(fence.clone() as Arc<dyn rtdb_node::ReadFence>),
    };
    let relay_limit = settings.configuration.server.as_ref()
        .filter(|_| !settings.configuration.auth.uses_remote_address())
        .map(|server| server.connections);
    if let Some(flight) = settings.configuration.flight_sql.as_mut()
        && flight.kernel_timed_store_principal.is_some() && flight.host == "0.0.0.0"
        && let Some(host) = settings.advertise_host.as_deref()
        && let Ok(address) = host.parse::<std::net::Ipv4Addr>()
    {
        flight.host = address.to_string();
    }
    let private_store = settings.configuration.flight_sql.as_ref().is_some_and(|flight| flight.kernel_timed_store_principal.is_some());
    let (server, driver) = Box::pin(ServerDriver::open_placed_application(
        settings.configuration, settings.allocation_limit_bytes, memory, placed,
    )).await?;
    let application = match server.disk_cache() {
        Some(cache) => application.with_disk_cache(Arc::clone(cache), storage_namespaces.objects)?,
        None => application,
    };
    let pgwire = server.primary_pgwire().ok_or_else(|| Anomaly::incorrect("rtdb.multi/no-pgwire", "A cell node needs a pgwire listener"))?;
    let pgwire_address = pgwire.address();
    let control = TcpListener::bind(settings.control).await.map_err(io)?;
    let control_address = control.local_addr().map_err(io)?;
    let pgwire_endpoint = advertised(pgwire_address, settings.advertise_host.as_deref())?;
    let control_endpoint = advertised(control_address, settings.advertise_host.as_deref())?;
    let capacity = settings.agent.placement_capacity_plan.take().map(|plan| plan.for_worker(
        control_endpoint.clone(), &settings.availability_zone, settings.pool, &engine_version, options.execution_memory_bytes,
    )).transpose()?;
    let flight_endpoint = server.addresses().flight_sql.filter(|_| !private_store)
        .map(|address| advertised(address, settings.advertise_host.as_deref())).transpose()?;
    if let Some(budget) = settings.agent.placement_capacity
        && (settings.writer_assignment.is_some() || !budget.is_positive() || budget.memory_bytes > options.execution_memory_bytes as u64
            || capacity.is_some() || settings.agent.resident_idle_after.is_some())
    {
        return Err(Anomaly::incorrect("rtdb.multi/placement-capacity", "Dynamic capacity needs a shared worker, one positive capacity vector within execution memory, and no resident-idle policy"));
    }
    if let Some(warm_bytes) = settings.agent.warm_replica_bytes
        && settings.agent.placement_capacity.is_none_or(|capacity| {
            capacity.memory_bytes.checked_add(warm_bytes.get() as u64)
                .is_none_or(|total| total > options.execution_memory_bytes as u64)
        })
    {
        return Err(Anomaly::incorrect("rtdb.multi/warm-replica-bytes", "Warm replicas need dynamic placement and a separate allocation within worker execution memory"));
    }
    if settings.agent.application_grants && settings.agent.warm_replica_bytes.is_none() {
        return Err(Anomaly::incorrect("rtdb.multi/application-grants", "Application grants require dynamically funded warm replicas"));
    }
    let lease = MemberLease::register_with_clock(Arc::clone(&directory), Registration {
        writer_assignment: settings.writer_assignment,
        role: MemberRole::Node, address: pgwire_endpoint.clone(), control_address: Some(control_endpoint), availability_zone: settings.availability_zone, pool: settings.pool, engine_version, storage_namespaces: Some(storage_namespaces),
    }, settings.lease, clock).await?;
    if let Some(capacity) = settings.agent.placement_capacity {
        directory.change_capacity(rtdb_directory::CapacityChange::Enroll { member: lease.id(), capacity }).await?;
    }
    let application_grants = settings.agent.application_grants;
    let agent = NodeAgent::new(
        directory, server.node().clone(), Arc::clone(&lease), pgwire_endpoint, flight_endpoint,
        settings.agent, capacity, storage_namespaces, settings.capabilities.clone(), Arc::new(application),
    );
    let _ = fence.agent.set(Arc::downgrade(&agent));
    let cancellation = CancellationToken::new();
    let lease_cancellation = CancellationToken::new();
    let mut tasks = JoinSet::new();
    tasks.spawn(driver.run());
    if publish_clock {
        let cancellation = lease_cancellation.clone();
        tasks.spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().map_err(io)?;
            runtime.block_on(receiver_clock.publish(cancellation));
            Ok(())
        });
    }
    {
        let lease = Arc::clone(&lease);
        let cancellation = lease_cancellation.clone();
        tasks.spawn(async move {
            #[cfg(feature = "dst")]
            if let Some(heartbeat) = heartbeat {
                lease.run_controlled(cancellation, heartbeat).await;
                return Ok(());
            }
            lease.run(cancellation).await;
            Ok(())
        });
    }
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); tasks.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    if agent.has_warm_replicas() {
        let agent = agent.clone();
        let cancellation = cancellation.clone();
        tasks.spawn(async move { agent.run_warm_replicas(cancellation).await; Ok(()) });
    }
    if application_grants {
        let agent = agent.clone();
        let cancellation = cancellation.clone();
        tasks.spawn(async move { agent.run_funded_standbys(cancellation).await; Ok(()) });
    }
    tasks.spawn(crate::control::serve_with_pgwire(
        control, agent.clone(), crate::control::ControlKey(settings.capabilities.clone()),
        cancellation.clone(), pgwire_address, relay_limit, pgwire.watch_status(),
    ));
    let _stop_clock_on_drop = lease_cancellation.clone().drop_guard();
    Ok(RunningNode { server, agent, lease, control_address, pgwire_address, cancellation, lease_cancellation, tasks, _stop_clock_on_drop })
}

pub use crate::application::{PoolSettlementReceipt, PoolSettlementRequest};

pub async fn settle_pool_predecessor(
    request: PoolSettlementRequest, profile: &std::path::Path, binding: &rtdb_server::config::JournalFile,
    vault: &std::path::Path, storage: crate::deployment::CellStorage,
) -> Result<PoolSettlementReceipt> {
    Box::pin(crate::application::CellApplication::settle_pool_predecessor(request, profile, binding, vault, storage)).await
}

/// Polls parked native application deployments and commissions checkpoint maintenance through their node agents.
pub async fn run_application_reaper(
    directory: Arc<dyn Directory>, configuration: NodeConfiguration, storage: crate::deployment::CellStorage,
    control: crate::control::ControlKey, recovery_config: Option<&std::path::Path>, cancellation: CancellationToken,
) -> Result<()> {
    let binding = configuration.journal.as_ref().ok_or_else(|| {
        Anomaly::incorrect("rtdb.multi/application-journal", "The application reaper requires a bound journal")
    })?;
    #[cfg(not(unix))]
    if recovery_config.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/application-recovery-broker", "The activation broker requires Unix"));
    }
    #[cfg(unix)]
    let recovery = if let Some(path) = recovery_config {
        let crate::deployment::CellStorage::S3 { config } = &storage else {
            return Err(Anomaly::incorrect("rtdb.multi/application-recovery-storage", "Hosted recovery requires versioned S3 storage"));
        };
        let keys = configuration.key_vaults.v1_checkpoint.as_deref().ok_or_else(|| {
            Anomaly::incorrect("rtdb.multi/application-key-vault", "The application reaper requires the original generation key vault")
        })?;
        Some(rtdb_server::multi::HostedRecovery::read(path, binding, keys, config).await?)
    } else {
        None
    };
    let application = crate::application::CellApplication::connect_reaper(binding, &configuration, storage).await?;
    Box::pin(application.reap(directory, control, #[cfg(unix)] recovery, cancellation)).await
}

impl RunningNode {
    /// Withdraws from placement, parks its holdings within a drain budget, leaves the cell and stops.
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = tokio::time::timeout(NODE_DRAIN_TIMEOUT, async {
            self.lease.begin_drain().await?;
            self.agent.park_for_shutdown().await;
            Ok::<(), Anomaly>(())
        }).await;
        self.lease_cancellation.cancel();
        let _ = tokio::time::timeout(NODE_RETIRE_TIMEOUT, self.lease.retire()).await;
        self.stop().await
    }

    /// Stops renewing the lease and stops serving, without parking or leaving: to the cell, this node has died.
    pub async fn kill(mut self) -> Result<()> {
        self.stop().await
    }

    /// Stops renewing the lease while the node keeps running: a partitioned member whose placements others will take over.
    pub fn stop_renewing(&self) { self.lease_cancellation.cancel(); }

    async fn stop(&mut self) -> Result<()> {
        self.lease_cancellation.cancel();
        self.cancellation.cancel();
        self.server.shutdown();
        let mut failure = None;
        while let Some(result) = self.tasks.join_next().await {
            if let Ok(Err(error)) = result && error.category != AnomalyCategory::Interrupted {
                failure.get_or_insert(error);
            }
        }
        self.agent.close_application_residences().await;
        failure.map_or(Ok(()), Err)
    }
}

/// The read fence and warm-replica resolver, filled once the agent that answers them exists.
struct FenceSlot {
    agent: std::sync::OnceLock<std::sync::Weak<NodeAgent>>,
}

impl std::fmt::Debug for FenceSlot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("FenceSlot") }
}

impl rtdb_flight_sql::ExactReplicaResolver for FenceSlot {
    fn resolve(&self, database: &str, installation: uuid::Uuid, instance: uuid::Uuid) -> Option<rtdb_flight_sql::ExactReplicaAttachment> {
        self.agent.get()?.upgrade()?.exact_replica(database, installation, instance)
    }
}

#[async_trait::async_trait]
impl rtdb_node::ReadFence for FenceSlot {
    fn hold_active_call(&self, database: &rtdb_node::Database) -> Option<Box<dyn Send + Sync>> {
        self.agent.get()?.upgrade()?.hold_active_call(database)
    }

    async fn confirm(&self, database: &str) -> Result<()> {
        let agent = self.agent.get().and_then(std::sync::Weak::upgrade).ok_or_else(stopped_agent)?;
        agent.confirm_read(database).await
    }

    async fn confirm_attachment(&self, database: &rtdb_node::Database) -> Result<()> {
        let agent = self.agent.get().and_then(std::sync::Weak::upgrade).ok_or_else(stopped_agent)?;
        agent.confirm_read_attachment(database).await
    }

    async fn confirm_hosted(&self, database: &rtdb_node::Database) -> Result<String> {
        let agent = self.agent.get().and_then(std::sync::Weak::upgrade).ok_or_else(stopped_agent)?;
        agent.confirm_hosted_read(database).await
    }
}

fn stopped_agent() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_node::NOT_HELD, "The placement agent is unavailable")
}

fn advertised(bound: SocketAddr, host: Option<&str>) -> Result<String> {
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

    #[tokio::test]
    async fn a_cell_node_requires_an_application_journal_before_registering() {
        let directory = rtdb_directory::MemoryDirectory::new();
        let data = tempfile::tempdir().unwrap();
        let storage = crate::deployment::CellStorage::parse(data.path().to_str().unwrap()).unwrap();
        let settings = NodeSettings {
            writer_assignment: None,
            configuration: NodeConfiguration::from_yaml("server:\n  port: 0\n").unwrap(),
            allocation_limit_bytes: 1 << 30,
            control: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            availability_zone: "local".into(),
            engine_version: None,
            agent: AgentOptions::new(storage),
            lease: LeaseOptions::default(),
            pool: rtdb_directory::MemberPool::General,
            cache_dir: data.path().join("cache"),
            local_compaction: true,
            capabilities: crate::capability::CellSecret::generate().unwrap().into(),
        };
        let result = start_node(directory.clone(), settings).await;
        assert_eq!(result.err().unwrap().code, "rtdb.multi/application-journal");
        assert!(directory.members().await.unwrap().is_empty());
    }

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
