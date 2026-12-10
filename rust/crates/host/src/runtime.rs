use std::{net::SocketAddr, sync::Arc, time::Duration};

use rtdb_auth::Authenticator;
use rtdb_budget::memory::MemoryBudget;
use rtdb_metrics::Registry;
use rtdb_net::{Acceptance, NetAddress, Network, TcpNetwork, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
use rtdb_session::node_runtime::{Node, NodeDriver, NodeServices};
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    config::NodeConfiguration,
    health::{HealthConfig, HealthDriver, HealthHandle},
};

/// What a node placed by an outside authority needs beyond its configuration.
#[derive(Default)]
pub struct PlacedOptions {
    pub flight_peer: Option<Arc<dyn rtdb_flight_sql::FlightPeerVerifier>>,
    #[cfg(feature = "multi")]
    pub exact_replicas: Option<Arc<dyn rtdb_native_api::grpc::ExactReplicaResolver>>,
    /// A pool member's data routes; absent, the data service serves this node's catalog only.
    #[cfg(feature = "multi")]
    pub pool_data: Option<rtdb_adapter_server::data::service::PoolData>,
    #[cfg(feature = "multi")]
    pub control_lifecycle: Option<Arc<rtdb_cell::control::ControlLifecycleClient>>,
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
    disk_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
    /// The repair mailbox the node's side-index decline policy posts damaged artefacts to (K-18).
    derived_repairs: Arc<rtdb_fold_persisted::derived::DerivedRepairs>,
}
impl ServerHandle {
    pub fn node(&self) -> &Node { &self.node }
    pub fn disk_cache(&self) -> Option<&Arc<rtdb_read_tiers::DiskCache>> { self.disk_cache.as_ref() }
    /// The mailbox the node's storage domain drains to rebuild the artefacts its reads found damaged (K-18, K-20).
    pub(crate) fn derived_repairs(&self) -> &Arc<rtdb_fold_persisted::derived::DerivedRepairs> { &self.derived_repairs }

    pub fn authenticator(&self) -> &Arc<Authenticator> { &self.auth }
    pub fn metrics(&self) -> &Arc<Registry> { &self.metrics }
    pub fn addresses(&self) -> &ListenerAddresses { &self.addresses }
    pub fn flight(&self) -> Option<&rtdb_flight_sql::ServerHandle> { self.flight.as_ref() }
    pub fn primary_pgwire(&self) -> Option<&rtdb_pgwire::ServerHandle> { self.primary_pgwire.as_ref() }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

type Tls = Arc<tokio_rustls::rustls::ServerConfig>;

enum ListenerAccept {
    Pgwire {
        accept: Listening,
        handle: rtdb_pgwire::ServerHandle,
        memory: Arc<MemoryBudget>,
    },
    Flight {
        accept: Listening,
        handle: rtdb_flight_sql::ServerHandle,
    },
}

impl ListenerAccept {
    async fn run(self) -> Result<()> {
        match self {
            Self::Pgwire { accept, handle, memory } => {
                accept.run(
                    move |conn| {
                        let handle = handle.clone();
                        async move {
                            if let (Some(peer), Ok(proof)) = (conn.peer_addr().as_tcp(), conn.connection_proof()) {
                                let encrypted = conn.is_tls();
                                let _ = handle.serve_connection(conn, peer, encrypted, proof);
                            }
                        }
                    },
                    move |mut stream| {
                        let memory = Arc::clone(&memory);
                        async move {
                            let _ = rtdb_pgwire::refuse_over_capacity(&mut stream, &memory).await;
                        }
                    },
                ).await
            }
            Self::Flight { accept, handle } => {
                accept.run(
                    move |conn| {
                        let handle = handle.clone();
                        async move {
                            if let Ok(proof) = conn.connection_proof() {
                                let peer = conn.peer_addr().as_tcp();
                                let _ = handle.serve_connection(Box::new(conn), peer, proof);
                            }
                        }
                    },
                    |_stream| async {},
                ).await
            }
        }
    }
}

pub struct ServerDriver {
    handle: ServerHandle,
    node: NodeDriver,
    accept_loops: Vec<ListenerAccept>,
    pgwire: Vec<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver)>,
    flight: Vec<(rtdb_flight_sql::ServerHandle, rtdb_flight_sql::ServerDriver)>,
    health: Option<(HealthHandle, HealthDriver)>,
    registrations: Vec<rtdb_metrics::MetricRegistration>,
    tracing: Option<(crate::tracing::TraceExportHandle, crate::tracing::TraceExporter)>,
    metric_export: Option<(crate::metric_export::MetricExportHandle, crate::metric_export::MetricsExporter)>,
}
impl ServerDriver {
    /// Opens the placed application engine and binds every listener before starting any driver.
    /// Run exactly once; request shutdown through the handle and join this run before releasing dependencies.
    /// The supplied execution budget must match the cache/execution split of the process allocation ceiling.
    /// Every frontend seals its portable session state under `session_state`, the keyring of the node's pool.
    pub async fn open_placed_application(
        config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: PlacedOptions,
        session_state: rtdb_session::portable::SessionStateKeyring, effects: rtdb_effects::Effects,
    ) -> Result<(ServerHandle, Self)> {
        Self::open_mode(config, allocation_limit_bytes, memory, placed, session_state, None, effects).await
    }

    async fn open_mode(config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: PlacedOptions, session_state: rtdb_session::portable::SessionStateKeyring, placed_tls: Option<Tls>, effects: rtdb_effects::Effects) -> Result<(ServerHandle, Self)> {
        let network = TcpNetwork::new(Arc::clone(effects.monotonic()));
        let options = config.node_options(allocation_limit_bytes)?;
        if memory.limit_bytes() != options.execution_memory_bytes { return Err(Anomaly::from_code(crate::errors::INVALID_MEMORY_BUDGET, "Supplied execution budget differs from the configured allocation split")); }
        let metrics = Registry::new(&config.node_id, Arc::clone(&memory), Arc::clone(effects.monotonic()))?;
        let metric_export = crate::metric_export::MetricsExporter::open(
            &config.modules,
            metrics.clone(),
            Arc::clone(&memory),
            Arc::clone(effects.monotonic()),
            Arc::clone(effects.wall()),
            Arc::clone(effects.entropy()),
        ).await?;
        let tracing = if config.tracing.enabled {
            match crate::tracing::TraceExporter::open(
                &config.tracing,
                Arc::clone(&memory),
                Arc::clone(effects.monotonic()),
                Arc::clone(effects.wall()),
                Arc::clone(effects.entropy()),
            ) { Ok(tracing) => Some(tracing), Err(error) => { ::tracing::warn!("Failed to create tracer; tracing is disabled: {error}"); None } }
        } else { None };
        let tracer = tracing.as_ref().map(|(handle, _)| handle.recorder().clone() as Arc<dyn rtdb_observe::Tracer>);
        let auth = Authenticator::open_native(
            config.auth.clone(), Arc::clone(&memory), Arc::clone(effects.wall()), Duration::from_secs(30), 4 * 1024 * 1024,
        ).await?;
        let authority: Arc<dyn TransactionAuthorization> =
            Arc::new(rtdb_session::AuthenticatorRoleAuthorization(auth.clone()));
        let (disk_cache, mut registrations) = crate::resources::open_disk_cache(&config, &memory, &metrics, Arc::clone(effects.monotonic()))?;
        let PlacedOptions {
            flight_peer,
            #[cfg(feature = "multi")]
            exact_replicas,
            #[cfg(feature = "multi")]
            pool_data,
            #[cfg(feature = "multi")]
            control_lifecycle,
        } = placed;
        let mut services = NodeServices { execution_observer: Some(metrics.clone()), tracer,
            ..crate::node_assembly::local_services(authority, auth.clone(), metrics.clone()) };
        if !config.search.enabled {
            // Search off reads every scan exactly except through the ordered index, as it did before side indexes.
            services.side_indexes = Arc::new(services.side_indexes.retaining(|kind| *kind == rtdb_ordered_index::ORDERED_KIND));
        }
        let derived_repairs = Arc::clone(services.side_indexes.decline_policy().repairs());
        let (node, driver) = match crate::node_assembly::open_with_memory(options, services, memory).await {
            Ok(opened) => opened,
            Err(error) => {
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return Err(error);
            }
        };
        let cancellation = CancellationToken::new();
        let listeners = async {
        registrations.push(metrics.register_provider(node.metrics_provider()?, rtdb_metrics::MetricScope::Process)?);
        registrations.push(metrics.register_observed_counters(
            vec![rtdb_metrics::ObservedSeries { name: keyhome::SECONDARY_REPAIR_STUCK_TOTAL, tags: std::collections::BTreeMap::new() }],
            Arc::new(|| vec![keyhome::secondary_repair_stuck()]),
            rtdb_metrics::MetricScope::Process,
        )?);
        let mut addresses = ListenerAddresses::default();
        let mut accept_loops = Vec::new();
        let mut pgwire = Vec::new();
        let sessions = rtdb_session::host::SessionHost::new(node.clone(), Arc::new(session_state));
        if let Some(settings) = &config.server {
            let timezone = config.pgwire_timezone().to_owned();
            let tls = settings.ssl.as_ref().map(|settings| crate::tls::load(settings, node.memory())).transpose()?;
            for (port, read_only) in [(settings.port, false), (settings.read_only_port, true)] {
                if port < 0 { continue; }
                let transport = match tls.clone() {
                    Some(tls) => rtdb_pgwire::ListenerTransport::Tls(tls),
                    None => rtdb_pgwire::ListenerTransport::Plain,
                };
                let listener = network.bind(address(&network, &settings.host, port).await?).await?;
                let bound = socket_address(listener.local_addr())?;
                let mut configuration = rtdb_pgwire::ServerConfig { address: bound, maximum_connections: settings.connections,
                    pending_connections: settings.connections, read_only, transport,
                    gateway_listener: true, ..Default::default() };
                configuration.parameters.insert("timezone".into(), timezone.clone());
                // A chain in a startup's `rtdb.capability_chain` is admitted under the same trust roots as Flight SQL's.
                #[cfg(feature = "multi")]
                let roots = config.trust_roots.clone();
                #[cfg(not(feature = "multi"))]
                let roots = None;
                let (handle, driver) = rtdb_pgwire::ServerDriver::without_listener(configuration, sessions.clone(), auth.clone(), roots)?;
                registrations.push(metrics.register_provider(handle.metrics_provider()?, rtdb_metrics::MetricScope::Process)?);
                if read_only { addresses.read_only_pgwire = Some(handle.address()); } else { addresses.pgwire = Some(handle.address()); }
                let accept = Listening::new(
                    listener,
                    ListenerMode::Plain,
                    AcceptConfig { max_connections: settings.connections, ..AcceptConfig::default() },
                    Arc::new(AcceptMetrics::default()),
                    Arc::clone(effects.monotonic()),
                    cancellation.child_token(),
                );
                accept_loops.push(ListenerAccept::Pgwire { accept, handle: handle.clone(), memory: Arc::clone(node.memory()) });
                pgwire.push((handle, driver));
            }
        }
        let mut flight = Vec::new();
        if let Some(settings) = &config.flight_sql
            && settings.port >= 0
        {
            let listener = network.bind(address(&network, &settings.host, settings.port).await?).await?;
            let bound = socket_address(listener.local_addr())?;
            let transport = rtdb_flight_sql::FlightTransport {
                address: bound,
                transaction_idle_timeout: settings.transaction_idle_timeout,
                prepared_statement_idle_timeout: settings.prepared_statement_idle_timeout,
                session_idle_timeout: settings.session_idle_timeout,
                session_unclaimed_timeout: settings.session_unclaimed_timeout,
                page_token_ttl: settings.page_token_ttl,
                ..Default::default()
            };
            let ports = rtdb_flight_sql::FlightPorts {
                forwarded_peer: flight_peer,
                // A chain opening a Flight SQL session is admitted under the same trust roots as a gRPC call's.
                #[cfg(feature = "multi")]
                chains: config.trust_roots.clone()
                    .map(|roots| rtdb_session::admission::chain::ChainAdmission::new(auth.clone(), roots)),
                #[cfg(not(feature = "multi"))]
                chains: None,
            };
            let mode = match &placed_tls {
                Some(tls) => {
                    if !bound.ip().is_loopback() {
                        return Err(Anomaly::from_code(rtdb_flight_sql::errors::DEVELOPMENT_TLS, "Development Flight TLS requires a loopback address"));
                    }
                    let mut tls = tls.as_ref().clone();
                    tls.alpn_protocols = vec![b"h2".to_vec()];
                    ListenerMode::Tls {
                        acceptance: Acceptance::Tls(Arc::new(tls)),
                        alpn_protocols: vec![b"h2".to_vec()],
                    }
                }
                None => ListenerMode::Plain,
            };
            #[cfg(feature = "multi")]
            let maximum_concurrent_calls = transport.maximum_concurrent_calls;
            let (handle, driver) = rtdb_flight_sql::ServerDriver::without_listener(transport, ports, sessions.clone(), auth.clone())?;
            // `rtdb.v1.Rtdb`, `rtdb.data.v1.Data`, `rtdb.cell.v1.Cell` and `rtdb.admin.v1.Admin` share the Flight SQL
            // listener, routed by path, behind the shared gRPC admission.
            #[cfg(feature = "multi")]
            let driver = {
                let admission = rtdb_grpc::admission::AdmissionLayer::new(
                    auth.clone(), config.trust_roots.clone(), node.memory(), Arc::clone(effects.wall()),
                    cancellation.child_token(), maximum_concurrent_calls,
                );
                let data = rtdb_adapter_server::data::service::DataService::new(node.clone(), match pool_data {
                    Some(pool) => rtdb_adapter_server::data::service::DataRoutes::Pool(pool),
                    None => rtdb_adapter_server::data::service::DataRoutes::Catalog,
                }, admission.chains().cloned());
                let cell = rtdb_adapter_server::cell::service::CellService::new(
                    rtdb_adapter_server::cell::service::CellRoutes {
                        lifecycle: config.adapter_lifecycle.clone(), heads: config.adapter_heads.clone(), control_lifecycle,
                    },
                    admission.chains().cloned(),
                    Arc::clone(effects.wall()),
                );
                let native = rtdb_native_api::grpc::NativeService::new(sessions.clone(), settings.page_token_ttl);
                let native = match exact_replicas {
                    Some(resolver) => native.with_exact_replicas(resolver),
                    None => native,
                };
                let admin = rtdb_adapter_server::admin::AdminService::new(rtdb_adapter_server::admin::AdminRoutes {
                    lifecycle: config.adapter_lifecycle.clone(),
                    authority: config.deployment_admin.clone(),
                });
                let mut router = rtdb_grpc::router::GrpcPathRouter::default();
                router.register_admitted(admission.admit(native));
                router.register_admitted(admission.admit(data));
                router.register_admitted(admission.admit(cell));
                router.register_admitted(admission.admit(admin));
                driver.with_grpc(router)
            };
            addresses.flight_sql = Some(handle.address());
            let accept = Listening::new(
                listener,
                mode,
                AcceptConfig::default(),
                Arc::new(AcceptMetrics::default()),
                Arc::clone(effects.monotonic()),
                cancellation.child_token(),
            );
            accept_loops.push(ListenerAccept::Flight { accept, handle: handle.clone() });
            flight.push((handle, driver));
        }
        let health = match &config.health {
            Some(settings) if settings.port >= 0 => {
                let configuration = HealthConfig { address: socket_address(address(&network, &settings.host, settings.port).await?)?, ..Default::default() };
                let (handle, driver) = HealthDriver::bind(configuration, node.clone(), metrics.clone(), &cancellation).await?;
                addresses.health = Some(handle.address());
                Some((handle, driver))
            }
            _ => None,
        };
        Ok::<_, Anomaly>((addresses, accept_loops, pgwire, flight, health))
        }.await;
        let (addresses, accept_loops, pgwire, flight, health) = match listeners {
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
            node, auth, metrics, addresses, primary_pgwire, cancellation, disk_cache, derived_repairs,
        };
        Ok((handle.clone(), Self { handle, node: driver, accept_loops, pgwire, flight, health, registrations, tracing, metric_export }))
    }

    /// Releases bound listeners and drains an unstarted node's resources without starting its workers.
    pub async fn close_without_run(self) -> Result<()> {
        self.handle.shutdown();
        drop(self.accept_loops); drop(self.pgwire); drop(self.flight); drop(self.health);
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
        for accept in self.accept_loops { listeners.spawn(accept.run()); }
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
        while let Some(result) = exporters.join_next().await { if let Err(error) = result { remember(&mut failure, Err(Anomaly::from_code(crate::errors::TRACING_TASK, error.to_string()))); } }
        if let Some(cache) = &self.handle.disk_cache { cache.close_and_wait().await; }
        drop(guard);
        failure.map_or(Ok(()), Err)
    }
}

struct ShutdownGuard { node: Node, cancellation: CancellationToken }
impl Drop for ShutdownGuard { fn drop(&mut self) { self.cancellation.cancel(); self.node.shutdown(); } }

fn socket_address(address: NetAddress) -> Result<SocketAddr> {
    address.as_tcp().ok_or_else(|| Anomaly::from_code(crate::errors::SERVER_LISTENER, "Expected a socket listener address"))
}

async fn address(network: &dyn Network, host: &str, port: i32) -> Result<NetAddress> {
    let port = u16::try_from(port).map_err(|_| Anomaly::from_code(crate::errors::PORT, "Listener port is outside the unsigned 16-bit range"))?;
    network.resolve(host, port, Duration::from_secs(10)).await?.into_iter().next()
        .ok_or_else(|| Anomaly::from_code(crate::errors::HOST, "Listener hostname resolved to no addresses"))
}
fn joined(result: std::result::Result<Result<()>, JoinError>) -> Result<()> { result.map_err(|error| Anomaly::from_code(crate::errors::SERVER_TASK, error.to_string()))? }
fn unexpected(component: &str) -> Anomaly { Anomaly::from_code(crate::errors::COMPONENT_STOPPED, format!("Server {component} stopped before shutdown was requested")) }
fn remember(first: &mut Option<Anomaly>, result: Result<()>) { if let Err(error) = result { if first.is_none() && error.category() != AnomalyCategory::Interrupted { *first = Some(error); } } }
