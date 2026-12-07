use std::{net::SocketAddr, sync::Arc, time::Duration};

use rtdb_auth::Authenticator;
use rtdb_budget::memory::MemoryBudget;
use rtdb_metrics::Registry;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeServices};
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{config::NodeConfiguration, health::{HealthConfig, HealthDriver, HealthHandle}};

/// What a node placed by an outside authority needs beyond its configuration.
#[derive(Default)]
pub struct PlacedOptions {
    pub decision_clock: Option<Arc<dyn rtdb_tx::decision_clock::DecisionObserver>>,
    /// Accepts capabilities minted by the cell's gateways in place of a password.
    pub capabilities: Option<Arc<dyn rtdb_pgwire::CapabilityVerifier<rtdb_session::node_runtime::Database>>>,
    pub flight_peer: Option<Arc<dyn rtdb_flight_sql::FlightPeerVerifier>>,
    pub exact_replicas: Option<Arc<dyn rtdb_flight_sql::ExactReplicaResolver>>,
    #[cfg(feature = "multi")]
    pub adapter_ingress: Option<Arc<dyn rtdb_adapter_server::AdapterIngress>>,
}

#[derive(Clone, Debug, Default)]
pub struct ListenerAddresses { pub pgwire: Option<SocketAddr>, pub read_only_pgwire: Option<SocketAddr>, pub flight_sql: Option<SocketAddr>, pub health: Option<SocketAddr> }

#[derive(Clone)]
pub struct ServerHandle {
    node: Node,
    auth: Arc<Authenticator>,
    metrics: Arc<Registry>,
    addresses: ListenerAddresses,
    primary_pgwire: Option<rtdb_pgwire::ServerHandle>,
    flight: Option<rtdb_flight_sql::ServerHandle>,
    cancellation: CancellationToken,
    disk_cache: Option<Arc<rtdb_unit_store::disk_cache::DiskCache>>,
}
impl ServerHandle {
    pub fn node(&self) -> &Node { &self.node }
    pub fn disk_cache(&self) -> Option<&Arc<rtdb_unit_store::disk_cache::DiskCache>> { self.disk_cache.as_ref() }
    pub async fn mount_original_custody_provider(
        &self, database: &str, installation: rtdb_session::custody::release::CustodyProviderInstallation,
    ) -> Result<rtdb_session::custody::release::CustodyProviderMount<rtdb_session::node_runtime::Database>> {
        rtdb_session::custody::release::CustodyProviderMount::install(
            self.node.catalog(), database, installation, self.node.clock().as_ref(), &self.cancellation,
        ).await
    }

    pub fn authenticator(&self) -> &Arc<Authenticator> { &self.auth }
    pub fn metrics(&self) -> &Arc<Registry> { &self.metrics }
    pub fn addresses(&self) -> &ListenerAddresses { &self.addresses }
    pub fn flight(&self) -> Option<&rtdb_flight_sql::ServerHandle> { self.flight.as_ref() }
    pub fn primary_pgwire(&self) -> Option<&rtdb_pgwire::ServerHandle> { self.primary_pgwire.as_ref() }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

type Tls = Arc<tokio_rustls::rustls::ServerConfig>;

/// The private timed Store writer `config` commissions, which needs the private TLS `tls` its Flight listener serves.
fn kernel_timed_store_writer(
    config: &NodeConfiguration, tls: Option<&Tls>,
) -> Result<Option<rtdb_flight_sql::TimedStoreWriter>> {
    let Some((flight, principal)) = config.flight_sql.as_ref().and_then(|flight| {
        flight.kernel_timed_store_principal.as_ref().map(|principal| (flight, principal))
    }) else {
        return Ok(None);
    };
    let unavailable = || rtdb_tx::transaction_api::funding_kernel_unavailable()
        .with_context("configuration", "flightSql.kernelTimedStorePrincipal requires a writable commissioned Multi writer with private TLS".into());
    if !cfg!(feature = "multi") || config.playground || config.read_only_databases || flight.port < 0 || tls.is_none() {
        return Err(unavailable());
    }
    Ok(Some(rtdb_flight_sql::TimedStoreWriter { principal: principal.clone(), clocks: Arc::new(rtdb_flight_sql::WitnessedClocks) }))
}

pub struct ServerDriver {
    handle: ServerHandle,
    node: NodeDriver,
    pgwire: Vec<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver<Node>)>,
    flight: Vec<(rtdb_flight_sql::ServerHandle, rtdb_flight_sql::ServerDriver)>,
    health: Option<(HealthHandle, HealthDriver)>,
    registrations: Vec<rtdb_metrics::MetricRegistration>,
    tracing: Option<(crate::tracing::TraceExportHandle, crate::tracing::TraceExporter)>,
    metric_export: Option<(crate::metric_export::MetricExportHandle, crate::metric_export::MetricsExporter)>,
}
impl ServerDriver {
    /// Opens the placed application engine, with its direct, private timed Store writer listener where `config` commissions
    /// one, and binds every listener before starting any driver.
    /// Run exactly once; request shutdown through the handle and join this run before releasing dependencies.
    /// The supplied execution budget must match the cache/execution split of the process allocation ceiling.
    pub async fn open_placed_application(
        config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: PlacedOptions,
        clock: &'static dyn rtdb_budget::runtime::HostClock,
    ) -> Result<(ServerHandle, Self)> {
        let tls = match config.flight_sql.as_ref().filter(|flight| flight.kernel_timed_store_principal.is_some()) {
            Some(settings) => {
                let directory = settings.kernel_timed_store_tls_directory.as_deref()
                    .ok_or_else(rtdb_tx::transaction_api::funding_kernel_unavailable)?;
                Some(Arc::new(crate::tls::private_flight_tls(directory)?))
            }
            None => None,
        };
        Self::open_mode(config, allocation_limit_bytes, memory, placed, tls, clock).await
    }

    async fn open_mode(config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: PlacedOptions, placed_tls: Option<Tls>, clock: &'static dyn rtdb_budget::runtime::HostClock) -> Result<(ServerHandle, Self)> {
        rtdb_metrics::storage_trace::install();
        let timed_store_writer = kernel_timed_store_writer(&config, placed_tls.as_ref())?;
        let options = config.node_options(allocation_limit_bytes)?;
        if memory.limit_bytes() != options.execution_memory_bytes { return Err(Anomaly::incorrect("rtdb.server/invalid-memory-budget", "Supplied execution budget differs from the configured allocation split")); }
        let metrics = Registry::new(&config.node_id, Arc::clone(&memory))?;
        let metric_export = crate::metric_export::MetricsExporter::open(&config.modules, metrics.clone(), Arc::clone(&memory), clock).await?;
        let tracing = if config.tracing.enabled {
            match crate::tracing::TraceExporter::open(&config.tracing, Arc::clone(&memory), clock) { Ok(tracing) => Some(tracing), Err(error) => { ::tracing::warn!("Failed to create tracer; tracing is disabled: {error}"); None } }
        } else { None };
        let tracer = tracing.as_ref().map(|(handle, _)| handle.recorder().clone() as Arc<dyn rtdb_observe::Tracer>);
        let auth = Authenticator::open_native(
            config.auth.clone(), Arc::clone(&memory), Arc::new(clock), Duration::from_secs(30), 4 * 1024 * 1024,
        ).await?;
        let authority: Arc<dyn TransactionAuthorization> = auth.clone();
        let (disk_cache, mut registrations) = crate::resources::open_disk_cache(&config, &memory, &metrics, clock)?;
        let PlacedOptions {
            decision_clock, capabilities, flight_peer, exact_replicas,
            #[cfg(feature = "multi")]
            adapter_ingress,
        } = placed;
        let mut services = NodeServices { execution_observer: Some(metrics.clone()), tracer, decision_clock,
            ..crate::node_assembly::local_services_with_search_format(authority, auth.clone(), metrics.clone(), config.search.write_format, clock) };
        if !config.search.enabled {
            services.indexes.clear();
            services.write_event_origins = false;
        }
        let (node, driver) = match crate::node_assembly::open_with_memory(options, services, memory).await {
            Ok(opened) => opened,
            Err(error) => {
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return Err(error);
            }
        };
        let cancellation = CancellationToken::new();
        let listeners = async {
        registrations.push(metrics.register_provider(node.metrics_provider()?)?);
        registrations.push(crate::sealing_metrics::register_refused_retries(&metrics)?);
        registrations.push(crate::timer_metrics::register(&metrics)?);
        registrations.push(metrics.register_observed_counters(
            vec![rtdb_metrics::ObservedSeries { name: keyhome::SECONDARY_REPAIR_STUCK_TOTAL, tags: std::collections::BTreeMap::new() }],
            Arc::new(|| vec![keyhome::secondary_repair_stuck()]),
        )?);
        let mut addresses = ListenerAddresses::default();
        let mut pgwire = Vec::new();
        if let Some(settings) = &config.server {
            let timezone = config.pgwire_timezone().to_owned();
            let tls = settings.ssl.as_ref().map(|settings| crate::tls::load(settings, node.memory())).transpose()?;
            for (port, read_only) in [(settings.port, false), (settings.read_only_port, true)] {
                if port < 0 { continue; }
                let mut configuration = rtdb_pgwire::ServerConfig { address: address(&settings.host, port).await?, maximum_connections: settings.connections,
                    pending_connections: settings.connections, read_only, tls: tls.clone(),
                    capabilities: capabilities.clone(), gateway_session_state: true, ..Default::default() };
                configuration.parameters.insert("timezone".into(), timezone.clone());
                let (handle, driver) = rtdb_pgwire::ServerDriver::bind(configuration, node.clone(), auth.clone()).await?;
                registrations.push(metrics.register_provider(handle.metrics_provider()?)?);
                if read_only { addresses.read_only_pgwire = Some(handle.address()); } else { addresses.pgwire = Some(handle.address()); }
                pgwire.push((handle, driver));
            }
        }
        let mut flight = Vec::new();
        if let Some(settings) = &config.flight_sql
            && settings.port >= 0
        {
            let mut custody_providers = std::collections::BTreeMap::new();
            for provider in &settings.custody_providers {
                let route = rtdb_flight_sql::CustodyProviderRoute::new(provider.installation(Arc::clone(node.memory()))?);
                let route = match &provider.owner {
                    Some(owner) => route.with_owner(owner.clone()),
                    None => route,
                };
                if custody_providers.insert(provider.database.clone(), Arc::new(route)).is_some() {
                    return Err(Anomaly::incorrect("rtdb/custody-provider-configuration", "A database accepts one configured original custody provider"));
                }
            }
            let ordinary = rtdb_flight_sql::FlightConfig { address: address(&settings.host, settings.port).await?,
                transaction_idle_timeout: settings.transaction_idle_timeout, prepared_statement_idle_timeout: settings.prepared_statement_idle_timeout,
                session_idle_timeout: settings.session_idle_timeout, session_unclaimed_timeout: settings.session_unclaimed_timeout, page_token_ttl: settings.page_token_ttl, playground: config.playground,
                forwarded_peer: flight_peer, exact_replicas, store_only: settings.store_only, custody_providers,
                #[cfg(feature = "multi")]
                timed_store_writer,
                #[cfg(feature = "multi")]
                deployment_admin: config.deployment_admin.clone(),
                #[cfg(feature = "multi")]
                adapter: Some(Arc::new(rtdb_adapter_server::AdapterServer {
                    read: Some(Arc::new(rtdb_adapter_server::NodeRead)),
                    submit: Some(Arc::new(rtdb_adapter_server::NodeSubmit)),
                    handoff: Some(Arc::new(match config.adapter_handoff.clone() {
                        Some(hook) => rtdb_adapter_server::NodeHandoff::default().with_adapter_handoff(hook),
                        None => rtdb_adapter_server::NodeHandoff::default(),
                    })),
                    changes: Some(Arc::new(rtdb_adapter_server::NodeChanges)),
                    erase: Some(Arc::new(rtdb_adapter_server::NodeErase)),
                    hold: Some(Arc::new(rtdb_adapter_server::NodeHold)),
                    lifecycle: config.adapter_lifecycle.clone(),
                    heads: config.adapter_heads.clone(),
                    workload_scope: config.workload_scope.clone(),
                    ingress: adapter_ingress,
                })),
                #[cfg(feature = "multi")]
                workload_scope: config.workload_scope.clone(),
                #[cfg(feature = "multi")]
                deployment_lifecycle: config.adapter_lifecycle.clone()
                    .map(|route| -> Arc<dyn rtdb_native_api::deployment::DeploymentLifecycle> { route }),
                ..Default::default() };
            let (handle, driver) = match &placed_tls {
                #[cfg(feature = "multi")]
                Some(tls) if settings.kernel_timed_store_principal.is_some() => rtdb_flight_sql::ServerDriver::bind_timed_store_tls(ordinary, node.clone(), auth.clone(), tls.as_ref().clone()).await?,
                Some(tls) => rtdb_flight_sql::ServerDriver::bind_loopback_tls(ordinary, node.clone(), auth.clone(), tls.as_ref().clone()).await?,
                None => rtdb_flight_sql::ServerDriver::bind(ordinary, node.clone(), auth.clone()).await?,
            };
            addresses.flight_sql = Some(handle.address());
            flight.push((handle, driver));
        }
        let health = match &config.health {
            Some(settings) if settings.port >= 0 => {
                let configuration = HealthConfig { address: address(&settings.host, settings.port).await?, ..Default::default() };
                let (handle, driver) = HealthDriver::bind(configuration, node.clone(), metrics.clone(), &cancellation).await?;
                addresses.health = Some(handle.address());
                Some((handle, driver))
            }
            _ => None,
        };
        Ok::<_, Anomaly>((addresses, pgwire, flight, health))
        }.await;
        let (addresses, pgwire, flight, health) = match listeners {
            Ok(listeners) => listeners,
            Err(error) => {
                let closed = driver.close_without_run().await;
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return match closed { Ok(()) => Err(error), Err(close) => Err(error.with_context("resource-close-error", close.to_string().into())) };
            }
        };
        let primary_pgwire = pgwire.iter().find(|(listener, _)| Some(listener.address()) == addresses.pgwire)
            .map(|(listener, _)| listener.clone());
        let handle = ServerHandle { flight: flight.first().map(|(handle, _)| handle.clone()),
            node, auth, metrics, addresses, primary_pgwire, cancellation, disk_cache,
        };
        Ok((handle.clone(), Self { handle, node: driver, pgwire, flight, health, registrations, tracing, metric_export }))
    }

    /// Releases bound listeners and drains an unstarted node's resources without starting its workers.
    pub async fn close_without_run(self) -> Result<()> {
        self.handle.shutdown();
        drop(self.pgwire); drop(self.flight); drop(self.health);
        if let Some((handle, _)) = &self.tracing { handle.close(); }
        if let Some((handle, _)) = &self.metric_export { handle.close(); }
        let closed = self.node.close_without_run().await;
        if let Some(cache) = &self.handle.disk_cache { cache.close_and_wait().await; }
        closed
    }

    pub async fn run(self) -> Result<()> {
        let guard = ShutdownGuard { node: self.handle.node.clone(), cancellation: self.handle.cancellation.clone() };
        let _registrations = self.registrations;
        let mut exporters = JoinSet::new();
        let tracing = self.tracing.map(|(handle, exporter)| { exporters.spawn(exporter.run()); handle });
        let metric_export = self.metric_export.map(|(handle, exporter)| { exporters.spawn(exporter.run()); handle });
        let mut node = tokio::spawn(self.node.run());
        let mut listeners = JoinSet::new();
        let mut pgwire = Vec::new();
        for (handle, driver) in self.pgwire { pgwire.push(handle); listeners.spawn(driver.run()); }
        let mut flight = Vec::new();
        for (handle, driver) in self.flight { flight.push(handle); listeners.spawn(driver.run()); }
        let health = self.health.map(|(handle, driver)| { listeners.spawn(driver.run()); handle });
        enum Exit { Requested, Node(std::result::Result<Result<()>, JoinError>), Listener(Option<std::result::Result<Result<()>, JoinError>>) }
        let exit = tokio::select! {
            biased;
            _ = self.handle.cancellation.cancelled() => Exit::Requested,
            result = &mut node => Exit::Node(result),
            result = listeners.join_next(), if !listeners.is_empty() => Exit::Listener(result),
        };
        let node_finished = matches!(&exit, Exit::Node(_));
        let mut failure = match exit {
            Exit::Requested => None,
            Exit::Node(result) => joined(result).err().or_else(|| Some(unexpected("node"))),
            Exit::Listener(result) => result.and_then(|result| joined(result).err()).or_else(|| Some(unexpected("listener"))),
        };
        for listener in pgwire { listener.shutdown(); }
        for listener in flight { listener.shutdown(); }
        if let Some(listener) = health { listener.shutdown(); }
        while let Some(result) = listeners.join_next().await { remember(&mut failure, joined(result)); }
        self.handle.node.shutdown();
        if !node_finished { remember(&mut failure, joined(node.await)); }
        if let Some(tracing) = tracing { tracing.close(); }
        if let Some(metric_export) = metric_export { metric_export.close(); }
        while let Some(result) = exporters.join_next().await { if let Err(error) = result { remember(&mut failure, Err(Anomaly::fault("rtdb.tracing/task", error.to_string()))); } }
        if let Some(cache) = &self.handle.disk_cache { cache.close_and_wait().await; }
        drop(guard);
        failure.map_or(Ok(()), Err)
    }
}

struct ShutdownGuard { node: Node, cancellation: CancellationToken }
impl Drop for ShutdownGuard { fn drop(&mut self) { self.cancellation.cancel(); self.node.shutdown(); } }

async fn address(host: &str, port: i32) -> Result<SocketAddr> {
    let port = u16::try_from(port).map_err(|_| Anomaly::incorrect("rtdb.server/port", "Listener port is outside the unsigned 16-bit range"))?;
    tokio::net::lookup_host((host, port)).await.map_err(|error| Anomaly::incorrect("rtdb.server/host", error.to_string()))?.next()
        .ok_or_else(|| Anomaly::incorrect("rtdb.server/host", "Listener hostname resolved to no addresses"))
}
fn joined(result: std::result::Result<Result<()>, JoinError>) -> Result<()> { result.map_err(|error| Anomaly::fault("rtdb.server/task", error.to_string()))? }
fn unexpected(component: &str) -> Anomaly { Anomaly::fault("rtdb.server/component-stopped", format!("Server {component} stopped before shutdown was requested")) }
fn remember(first: &mut Option<Anomaly>, result: Result<()>) { if let Err(error) = result { if first.is_none() && error.category != AnomalyCategory::Interrupted { *first = Some(error); } } }

#[cfg(test)]
mod timed_store_configuration_tests {
    use super::*;

    #[tokio::test]
    async fn timed_append_requires_a_certified_private_multi_writer() {
        assert!(NodeConfiguration::from_yaml_with_environment(
            "flightSql: { port: 0, kernelTimedStore: true }", &|_| None, false, std::time::UNIX_EPOCH,
        ).is_err());
        let config = NodeConfiguration::from_yaml_with_environment(
            "flightSql: { port: 0, kernelTimedStorePrincipal: xtdb }",
            &|_| None,
            false, std::time::UNIX_EPOCH,
        ).unwrap();
        assert_eq!(config.flight_sql.as_ref().unwrap().kernel_timed_store_principal.as_deref(), Some("xtdb"));
        let memory = MemoryBudget::new(config.node_options(128 * 1024 * 1024).unwrap().execution_memory_bytes);
        let error = ServerDriver::open_placed_application(config, 128 * 1024 * 1024, memory, PlacedOptions::default(), crate::process_runtime::process_clock()).await.err().unwrap();
        assert_eq!(error.category, rtdb_value::error::AnomalyCategory::Unavailable);
        assert_eq!(error.code, "rtdb/funding-kernel-unavailable");
    }
}
