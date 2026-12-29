#[path = "runtime_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod runtime_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod runtime_w50_step;
use runtime_step as step;

use std::sync::Arc;

use rtdb_auth::Authenticator;
use rtdb_budget::memory::MemoryBudget;
use rtdb_telemetry::metrics::Registry;
use rtdb_net::Network;
use rtdb_session::node_runtime::{Node, NodeDriver, NodeServices};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::config::NodeConfiguration;

struct ScopedWorkers(usize);

impl rtdb_columnar::BatchWorkers for ScopedWorkers {
    fn run(&self, additional: usize, work: &(dyn Fn(usize) + Sync)) {
        std::thread::scope(|scope| {
            for id in 1..=runtime_w50_step::batch_siblings(additional, self.0) {
                scope.spawn(move || work(id));
            }
            work(0);
        });
    }
}

#[test]
fn scoped_workers_finish_before_the_borrow_ends() {
    use rtdb_columnar::BatchWorkers;
    for (available, requested, last) in [(2, 5, 2), (5, 2, 2), (0, 5, 0), (5, 0, 0), (2, 2, 2)] {
        let seen = std::sync::Mutex::new(Vec::new());
        ScopedWorkers(available).run(requested, &|id| seen.lock().unwrap().push(id));
        let mut ids = seen.into_inner().unwrap();
        ids.sort_unstable();
        assert_eq!(ids, (0..=last).collect::<Vec<_>>());
    }
}

/// What a node placed by an outside authority needs beyond its configuration.
#[derive(Default)]
pub struct HostedOptions {
    #[cfg(feature = "flight-sql")]
    pub flight_peer: Option<Arc<dyn rtdb_flight_sql::FlightPeerVerifier>>,
    /// The hosted native enrollment authority for database births, installations and replica instances.
    #[cfg(feature = "native-api")]
    pub exact_replicas: Option<Arc<dyn rtdb_native_api::grpc::ExactReplicaResolver>>,
    /// A pool member's data routes; absent, the data service serves this node's catalog only.
    #[cfg(feature = "servers")]
    pub pool_data: Option<rtdb_adapter_services::data::service::PoolData>,
    pub recovery_coverage: Option<Arc<dyn rtdb_recovery_proof::cell::CellCoverageRead>>,
    /// Every key home this process uses: RTDB's, and Logkeeper's where it opens logs.
    pub key_homes: Vec<crate::NodeKeyHome>,
    /// The cell's principal-scoped key bindings, which every name-only keyed Native request resolves first.
    pub key_births: Option<Arc<dyn rtdb_session::key_births::KeyBirths>>,
    /// Live stateless analytical reader pool directory (Monitor Object) synced from `PoolView` membership.
    pub analytical_directory: Option<Arc<rtdb_cell::analytical_pool::AnalyticalReaderDirectory>>,
    /// On-demand pool database opener for disaggregated `StatelessReader` nodes.
    pub stateless_analytical: Option<Arc<dyn rtdb_session::StatelessAnalyticalPort>>,
}

/// Combines live, undrained endpoints from `directory` with statically configured `configured` endpoints.
#[cfg(any(feature = "flight-sql", test))]
pub(crate) fn resolved_analytical_endpoints(
    configured: &[String],
    directory: Option<&rtdb_cell::analytical_pool::AnalyticalReaderDirectory>,
) -> Vec<String> {
    let mut endpoints = Vec::new();
    if let Some(directory) = directory {
        let snapshot = directory.snapshot();
        for endpoint in &snapshot.endpoints {
            if step::include_endpoint(endpoint.is_eligible(), endpoints.contains(&endpoint.uri)) {
                endpoints.push(endpoint.uri.clone());
            }
        }
    }
    for uri in configured {
        if step::include_static(endpoints.contains(uri)) {
            endpoints.push(uri.clone());
        }
    }
    endpoints
}

/// Dynamic [`rtdb_flight_sql::AnalyticalEndpointRouter`] backed by a live
/// [`rtdb_cell::analytical_pool::AnalyticalReaderDirectory`] plus optional static fallback URIs.
#[cfg(feature = "flight-sql")]
#[derive(Clone)]
pub(crate) struct LiveAnalyticalRouter {
    directory: Arc<rtdb_cell::analytical_pool::AnalyticalReaderDirectory>,
    static_endpoints: Vec<String>,
}

#[cfg(feature = "flight-sql")]
impl std::fmt::Debug for LiveAnalyticalRouter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LiveAnalyticalRouter")
            .field("pool", self.directory.pool())
            .field("static_endpoints", &self.static_endpoints)
            .finish()
    }
}

#[cfg(feature = "flight-sql")]
impl LiveAnalyticalRouter {
    pub(crate) fn new(
        directory: Arc<rtdb_cell::analytical_pool::AnalyticalReaderDirectory>,
        static_endpoints: Vec<String>,
    ) -> Self {
        Self { directory, static_endpoints }
    }
}

#[cfg(feature = "flight-sql")]
impl rtdb_flight_sql::AnalyticalEndpointRouter for LiveAnalyticalRouter {
    fn assign_slice_uris(&self, database_id: rtdb_storage_encoding::coord::DatabaseId, slice_count: u32) -> Vec<String> {
        if !step::has_slices(slice_count) {
            return Vec::new();
        }
        let snapshot = self.directory.snapshot();
        let mut uris: Vec<String> = snapshot
            .select_endpoints(database_id, slice_count)
            .into_iter()
            .map(|endpoint| endpoint.uri)
            .collect();
        for uri in &self.static_endpoints {
            if step::include_static(uris.contains(uri)) {
                uris.push(uri.clone());
            }
        }
        uris.iter().cycle().take(slice_count as usize).cloned().collect()
    }

    fn eligible_count(&self) -> usize {
        let snapshot = self.directory.snapshot();
        let mut seen: Vec<&str> = Vec::new();
        for endpoint in &snapshot.endpoints {
            if step::include_endpoint(endpoint.is_eligible(), seen.contains(&endpoint.uri.as_str())) {
                seen.push(endpoint.uri.as_str());
            }
        }
        for uri in &self.static_endpoints {
            if step::include_static(seen.contains(&uri.as_str())) {
                seen.push(uri.as_str());
            }
        }
        seen.len()
    }
}

#[derive(Clone)]
pub struct ServerHandle {
    node: Node,
    auth: Arc<Authenticator>,
    metrics: Arc<Registry>,
    #[cfg(feature = "pgwire")]
    pgwire: Option<rtdb_pgwire::ServerHandle>,
    #[cfg(feature = "servers")]
    grpc: Option<rtdb_grpc::server::ServerHandle>,
    #[cfg(feature = "servers")]
    pub(crate) grpc_router: Option<Arc<rtdb_grpc::router::ListenerRouter>>,
    #[cfg(feature = "flight-sql")]
    flight: Option<rtdb_flight_sql::ServerHandle>,
    #[cfg(feature = "flight-sql")]
    flight_transport: Option<rtdb_flight_sql::FlightTransport>,
    analytical_directory: Option<Arc<rtdb_cell::analytical_pool::AnalyticalReaderDirectory>>,
    #[cfg(feature = "flight-sql")]
    analytical_router: Option<Arc<dyn rtdb_flight_sql::AnalyticalEndpointRouter>>,
    cancellation: CancellationToken,
    disk_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
}
impl ServerHandle {
    pub fn node(&self) -> &Node { &self.node }
    pub fn disk_cache(&self) -> Option<&Arc<rtdb_read_tiers::DiskCache>> { self.disk_cache.as_ref() }

    pub fn authenticator(&self) -> &Arc<Authenticator> { &self.auth }
    pub fn metrics(&self) -> &impl rtdb_observe::CatalogMetrics { self.metrics.as_ref() }
    pub(crate) fn metric_registry(&self) -> &Arc<Registry> { &self.metrics }
    /// The node's gRPC services, absent only for an ingest configuration.
    #[cfg(feature = "servers")]
    pub fn grpc(&self) -> Option<&rtdb_grpc::server::ServerHandle> { self.grpc.as_ref() }
    /// The Flight SQL service mounted beside the gRPC services, absent when `flightSql` is null.
    #[cfg(feature = "flight-sql")]
    pub fn flight(&self) -> Option<&rtdb_flight_sql::ServerHandle> { self.flight.as_ref() }
    #[cfg(feature = "flight-sql")]
    #[allow(dead_code)]
    pub(crate) fn flight_transport(&self) -> Option<&rtdb_flight_sql::FlightTransport> { self.flight_transport.as_ref() }
    #[allow(dead_code)]
    pub(crate) fn analytical_directory(&self) -> Option<&Arc<rtdb_cell::analytical_pool::AnalyticalReaderDirectory>> {
        self.analytical_directory.as_ref()
    }
    #[cfg(feature = "flight-sql")]
    #[allow(dead_code)]
    pub(crate) fn analytical_router(&self) -> Option<&Arc<dyn rtdb_flight_sql::AnalyticalEndpointRouter>> {
        self.analytical_router.as_ref()
    }
    /// The pgwire service, absent when the process serves no pgwire.
    #[cfg(feature = "pgwire")]
    pub fn pgwire(&self) -> Option<&rtdb_pgwire::ServerHandle> { self.pgwire.as_ref() }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

pub struct ServerDriver {
    handle: ServerHandle,
    node: NodeDriver,
    #[cfg(feature = "pgwire")]
    pgwire: Option<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver)>,
    #[cfg(feature = "servers")]
    grpc: Option<(rtdb_grpc::server::ServerHandle, rtdb_grpc::server::ServerDriver, rtdb_grpc::router::ListenerRouter)>,
    #[cfg(feature = "flight-sql")]
    flight: Option<(rtdb_flight_sql::ServerHandle, rtdb_flight_sql::ServerDriver)>,
    registrations: Vec<rtdb_observe::registry::MetricRegistration>,
    second_key_buckets: Vec<Arc<rtdb_cell_custody::second_key_bucket::SecondKeyBucket>>,
    exports: Exports,
    /// `None` once they run apart from the server.
    exporters: Option<Exporters>,
}

/// The server's hold on its exporters. It closes them once the server stopped, or was dropped before it ran.
struct Exports {
    tracing: Option<rtdb_telemetry::tracing::TraceExportHandle>,
    metrics: Option<rtdb_telemetry::metric_export::MetricExportHandle>,
    ended: CancellationToken,
}

impl Exports {
    /// Closes the exporters. They still publish what they hold, for a bounded time.
    fn close(&self) {
        if let Some(tracing) = &self.tracing { tracing.close(); }
        if let Some(metrics) = &self.metrics { metrics.close(); }
    }
}
impl Drop for Exports { fn drop(&mut self) { self.close(); } }

struct Exporters {
    tracing: Option<rtdb_telemetry::tracing::TraceExporter>,
    metrics: Option<rtdb_telemetry::metric_export::MetricsExporter>,
    _ended: tokio_util::sync::DropGuard,
}

impl Exporters {
    async fn run(self) {
        let mut tasks = JoinSet::new();
        if let Some(tracing) = self.tracing { tasks.spawn(tracing.run()); }
        if let Some(metrics) = self.metrics { tasks.spawn(metrics.run()); }
        while let Some(stopped) = tasks.join_next().await {
            if let Err(error) = stopped {
                let stopped = Anomaly::from_code(crate::errors::TRACING_TASK, rtdb_effects::task_stopped(&error));
                ::tracing::error!(target: "rtdb::incident", code = %stopped.code.name, "An exporter stopped; its metrics or traces no longer leave the process");
            }
        }
    }
}

fn validated_options(
    config: &NodeConfiguration, allocation_limit_bytes: usize, memory: &MemoryBudget,
) -> Result<rtdb_session::node_runtime::NodeOptions> {
    config.validate_client_auth()?;
    if matches!(config.auth, rtdb_auth::AuthConfig::InsecureLocalRoot) {
        ::tracing::warn!("INSECURE LOCAL AUTHENTICATION ENABLED: loopback clients can log in as rtdb without a password");
    }
    config.validate_analytical()?;
    let options = config.node_options(allocation_limit_bytes)?;
    let execution_memory_bytes = runtime_w50_step::execution_budget(memory.limit_bytes(), options.execution_memory_bytes)
        .ok_or_else(|| Anomaly::from_code(rtdb_host_config::errors::INVALID_MEMORY_BUDGET,
            "Supplied execution budget differs from the configured allocation split"))?;
    crate::config::require_page_schema(execution_memory_bytes)?;
    if let Some(missing) = crate::config::erase_reserve_shortage(allocation_limit_bytes) {
        ::tracing::warn!(allocation_limit_bytes, missing, "The memory limit of this node is below what the largest erase may hold, so such an erase can end the process. Raise the memory limit by the missing bytes");
    }
    Ok(options)
}

struct HostedTelemetry {
    metrics: Arc<Registry>,
    tracing: Option<(rtdb_telemetry::tracing::TraceExportHandle, rtdb_telemetry::tracing::TraceExporter)>,
    metric_export: Option<(rtdb_telemetry::metric_export::MetricExportHandle, rtdb_telemetry::metric_export::MetricsExporter)>,
}

impl HostedTelemetry {
    fn open(
        config: &NodeConfiguration, memory: &Arc<MemoryBudget>, effects: &rtdb_effects::Effects,
        network: &Arc<dyn Network>, process: rtdb_telemetry::metric_export::Process, reports: &Arc<rtdb_tx_contract::unexplained::Reports>,
    ) -> Result<Self> {
        let metrics = Registry::new(&config.node_id, Arc::clone(memory), Arc::clone(effects.monotonic()))?;
        let telemetry = config.tracing.enabled.then(|| rtdb_outbound::binding::bind(
            rtdb_outbound::binding::ExportEndpoint {
                url: config.tracing.endpoint.clone(),
                anchors: config.tracing.ca_anchors.clone(),
            },
            network,
            memory,
        ));
        let metric_export = rtdb_telemetry::metric_export::MetricsExporter::open(
            &config.modules, #[cfg(feature = "cloudwatch")] config.cloudwatch.as_ref(), metrics.clone(), process, crate::meters::unexplained_changes(Arc::clone(reports)), effects, network,
        )?;
        let tracing = if let Some(export) = telemetry {
            match export.and_then(|export| rtdb_telemetry::tracing::TraceExporter::open(
                &config.tracing,
                Arc::clone(memory),
                Arc::clone(effects.monotonic()),
                Arc::clone(effects.wall()),
                Arc::clone(effects.entropy()),
                export,
            )) { Ok(tracing) => Some(tracing), Err(error) => { ::tracing::warn!(code = %error.code.name, "Failed to create tracer; tracing is disabled"); None } }
        } else { None };
        Ok(Self { metrics, tracing, metric_export })
    }

    fn register(
        &self, node: &Node, key_homes: &[crate::NodeKeyHome], registrations: &mut Vec<rtdb_observe::registry::MetricRegistration>,
    ) -> Result<()> {
        let metrics = &self.metrics;
        registrations.push(metrics.register_provider(node.metrics_provider()?, rtdb_observe::registry::MetricScope::Process)?);
        if let Some((handle, _)) = &self.tracing {
            registrations.push(metrics.register_trace_stats(Arc::clone(handle.recorder()))?);
        }
        registrations.extend(crate::meters::register_key_homes(metrics, key_homes)?);
        Ok(())
    }
}

fn oidc_transport(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, effects: &rtdb_effects::Effects, network: &Arc<dyn Network>,
) -> Option<rtdb_auth::OidcTransport> {
    match &config.auth {
        rtdb_auth::AuthConfig::OpenIdConnect(issuer) => {
            let connector = rtdb_outbound::External::new(Arc::new(issuer.egress()), Arc::clone(network));
            Some(rtdb_auth::OidcTransport {
                http: Arc::new(rtdb_outbound::HttpClient::new(connector, Arc::clone(memory))),
                wall: Arc::clone(effects.wall()),
            })
        }
        _ => None,
    }
}

async fn open_authenticator(
    config: &NodeConfiguration, memory: &Arc<MemoryBudget>, effects: &rtdb_effects::Effects, oidc: Option<rtdb_auth::OidcTransport>,
) -> Result<Arc<Authenticator>> {
    // A cell node's configured access holds only while the cell records its policy. Every serving placement is in a
    // cell; only a test opens a node outside one, which has no grant-root stream.
    match &config.cell_trust {
        Some(trust) => Authenticator::open_in_cell(
            config.auth.clone(), Arc::clone(memory), Arc::clone(effects.monotonic()), effects.entropy().as_ref(), oidc, trust.realm.clone(), trust.roots.clone(),
        ).await,
        #[cfg(any(test, feature = "test-support"))]
        None => Authenticator::open(config.auth.clone(), Arc::clone(memory), Arc::clone(effects.monotonic()), oidc).await,
        #[cfg(not(any(test, feature = "test-support")))]
        None => Err(Anomaly::from_code(crate::errors::CELL_TRUST, "A serving node is placed in a cell")),
    }
}

async fn open_placed_node(
    config: &NodeConfiguration, options: rtdb_session::node_runtime::NodeOptions, memory: Arc<MemoryBudget>,
    effects: &rtdb_effects::Effects, telemetry: &HostedTelemetry, placed: &mut HostedOptions,
) -> Result<(Node, NodeDriver)> {
    let metrics = &telemetry.metrics;
    let tracer = telemetry.tracing.as_ref().map(|(handle, _)| handle.recorder().clone() as Arc<dyn rtdb_observe::Tracer>);
    let mut services = NodeServices { execution_observer: Some(metrics.clone()), tracer,
        ..rtdb_engine::node_assembly::local_services(effects, metrics.clone()) };
    if !config.search.enabled {
        // Search off reads every scan exactly except through the ordered index, as it did before side indexes.
        services.side_indexes = Arc::new(services.side_indexes.retaining(|kind| *kind == rtdb_format_keys::ordered_index_key::ORDERED_KIND));
    }
    let serving_role = config.serving_role();
    let (node, driver) = rtdb_engine::node_assembly::open_with_role(options, services, memory, serving_role).await?;
    let node = if effects.monotonic().parallel() {
        let additional = std::thread::available_parallelism().map_or(0, |n| runtime_w50_step::additional_workers(n.get()));
        node.with_workers(Arc::new(ScopedWorkers(additional)))
    } else {
        node
    };
    let node = match placed.stateless_analytical.take() {
        Some(port) => node.with_stateless_analytical(port),
        None => node,
    };
    Ok((node, driver))
}

async fn close_cache_on_error<T>(result: Result<T>, cache: Option<&Arc<rtdb_read_tiers::DiskCache>>) -> Result<T> {
    if result.is_err() && let Some(cache) = cache { cache.close_and_wait().await; }
    result
}

#[cfg(not(feature = "servers"))]
async fn reject_listeners(driver: NodeDriver, cache: Option<&Arc<rtdb_read_tiers::DiskCache>>) -> Anomaly {
    let _ = driver.close_without_run().await;
    if let Some(cache) = cache { cache.close_and_wait().await; }
    Anomaly::from_code(crate::errors::NOT_SERVING, "pgwire and gRPC listeners require the rtdb-host `servers` feature")
}

async fn close_failed_start(
    driver: NodeDriver, cache: Option<&Arc<rtdb_read_tiers::DiskCache>>, error: Anomaly,
) -> Anomaly {
    let closed = driver.close_without_run().await;
    if let Some(cache) = cache { cache.close_and_wait().await; }
    match closed {
        Ok(()) => error,
        Err(close) => error.with_context("resource-close-error", close.to_string().into()),
    }
}

#[derive(Default)]
struct Listeners {
    #[cfg(feature = "pgwire")]
    pgwire: Option<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver)>,
    #[cfg(feature = "servers")]
    grpc: Option<(rtdb_grpc::server::ServerHandle, rtdb_grpc::server::ServerDriver, rtdb_grpc::router::ListenerRouter)>,
    #[cfg(feature = "flight-sql")]
    flight: Option<(rtdb_flight_sql::ServerHandle, rtdb_flight_sql::ServerDriver)>,
    #[cfg(feature = "flight-sql")]
    flight_transport: Option<rtdb_flight_sql::FlightTransport>,
    #[cfg(feature = "flight-sql")]
    analytical_router: Option<Arc<dyn rtdb_flight_sql::AnalyticalEndpointRouter>>,
}

#[cfg(feature = "servers")]
struct ListenerSetup<'a> {
    config: &'a NodeConfiguration,
    effects: &'a rtdb_effects::Effects,
    node: &'a Node,
    auth: &'a Arc<Authenticator>,
    cancellation: &'a CancellationToken,
    #[cfg(feature = "pgwire")]
    metrics: &'a Registry,
    #[cfg(feature = "flight-sql")]
    execution_memory_bytes: usize,
}

#[cfg(feature = "servers")]
impl ListenerSetup<'_> {
    fn open_listeners(
        &self, placed: &mut HostedOptions, session_state: rtdb_session::portable::SessionStateKeyring,
        #[cfg(feature = "pgwire")] registrations: &mut Vec<rtdb_observe::registry::MetricRegistration>,
    ) -> Result<Listeners> {
        let config = self.config;
        let mut listeners = Listeners::default();
        // Native Transact/TxStatus and every SQL commit resolve a client key's original birth through one port.
        let session_node = match placed.key_births.take() {
            Some(births) => self.node.clone().with_key_births(births),
            None => self.node.clone(),
        };
        #[cfg(any(feature = "pgwire", feature = "native-api", feature = "flight-sql"))]
        let sessions = rtdb_session::host::SessionHost::new(session_node, Arc::new(session_state));
        #[cfg(not(any(feature = "pgwire", feature = "native-api", feature = "flight-sql")))]
        drop((session_node, session_state));
        #[cfg(feature = "pgwire")]
        if let Some(settings) = &config.pgwire {
            listeners.pgwire = Some(self.open_pgwire(settings, &sessions, registrations)?);
        }
        #[cfg(not(feature = "pgwire"))]
        if config.pgwire.is_some() {
            return Err(Anomaly::from_code(
                crate::errors::NOT_SERVING,
                "pgwire listener requires the rtdb-host `pgwire` feature",
            ));
        }
        if let Some(settings) = &config.grpc {
            self.open_grpc(settings, placed, &mut listeners,
                #[cfg(any(feature = "native-api", feature = "flight-sql"))] &sessions,
            )?;
        }
        Ok(listeners)
    }

    #[cfg(feature = "pgwire")]
    fn open_pgwire(
        &self, settings: &crate::config::PgwireSettings, sessions: &rtdb_session::host::SessionHost,
        registrations: &mut Vec<rtdb_observe::registry::MetricRegistration>,
    ) -> Result<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver)> {
        let config = self.config;
        let mut configuration = rtdb_pgwire::ServerConfig { scratch_parent: config.scratch_parent.clone(), maximum_connections: settings.connections,
            pending_connections: settings.connections, ..Default::default() };
        configuration.parameters.insert("timezone".into(), config.pgwire_timezone().to_owned());
        let (handle, driver) = rtdb_pgwire::ServerDriver::without_listener(configuration, sessions.clone(), self.auth.clone())?;
        registrations.push(self.metrics.register_provider(handle.metrics_provider()?, rtdb_observe::registry::MetricScope::Process)?);
        Ok((handle, driver))
    }

    fn open_grpc(
        &self, settings: &crate::config::GrpcSettings, placed: &mut HostedOptions, listeners: &mut Listeners,
        #[cfg(any(feature = "native-api", feature = "flight-sql"))] sessions: &rtdb_session::host::SessionHost,
    ) -> Result<()> {
        let (handle, driver) = rtdb_grpc::server::ServerDriver::new(self.cancellation.child_token());
        let mut router = rtdb_grpc::router::ListenerRouter::new(Arc::clone(self.effects.monotonic()));
        self.register_services(settings, placed, &mut router, #[cfg(feature = "native-api")] sessions);
        #[cfg(feature = "flight-sql")]
        if let Some(flight_settings) = &settings.flight_sql {
            self.open_flight(settings, flight_settings, placed, sessions, &mut router, listeners)?;
        }
        #[cfg(not(feature = "flight-sql"))]
        if settings.flight_sql.is_some() {
            return Err(Anomaly::from_code(
                crate::errors::NOT_SERVING,
                "Flight SQL requires the rtdb-host `flight-sql` feature",
            ));
        }
        listeners.grpc = Some((handle, driver, router));
        Ok(())
    }

    // All but Flight SQL, which admits inside its session protocol, pass the shared gRPC admission.
    fn register_services(
        &self, settings: &crate::config::GrpcSettings, placed: &mut HostedOptions, router: &mut rtdb_grpc::router::ListenerRouter,
        #[cfg(feature = "native-api")] sessions: &rtdb_session::host::SessionHost,
    ) {
        let (config, effects, node, auth, cancellation) = (self.config, self.effects, self.node, self.auth, self.cancellation);
        let admission = rtdb_grpc::admission::AdmissionLayer::new(
            auth.clone(), config.cell_trust.as_ref().map(|trust| trust.roots.clone()), node.memory(),
            Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), cancellation.child_token(),
            rtdb_grpc::server::MAXIMUM_CONCURRENT_CALLS,
        );
        let data = rtdb_adapter_services::data::service::RtdbService::new(node.serving_catalog(), node.monotonic(), Arc::clone(node.clock()), match placed.pool_data.take() {
            Some(pool) => rtdb_adapter_services::data::service::DataRoutes::Pool(pool),
            None => rtdb_adapter_services::data::service::DataRoutes::Catalog,
        }, admission.bearers().cloned(), settings.typed_read_time);
        let cell = rtdb_adapter_services::cell::service::Observations::new(
            rtdb_adapter_services::cell::service::CellRoutes {
                heads: config.adapter_heads.clone(),
            },
        );
        #[cfg(feature = "native-api")]
        let data = {
            let native = rtdb_native_api::grpc::NativeService::new(sessions.clone(), settings.page_token_ttl);
            let native = match placed.exact_replicas.take() {
                Some(resolver) => native.with_exact_replicas(resolver),
                None => native,
            };
            data.with_statements(native)
        };
        let admin = rtdb_adapter_services::admin::AdminService::new(rtdb_adapter_services::admin::AdminRoutes {
            retention: Some(data.clone()),
            lifecycle: config.adapter_lifecycle.clone().map(|lifecycle| {
                lifecycle as Arc<dyn rtdb_adapter_services::cell::lifecycle::DatabaseLifecycle>
            }),
            authority: config.database_admin.clone(),
        });
        rtdb_adapter_server::AdapterServer {
            rtdb: admission.admit(data),
            directory: admission.admit(rtdb_adapter_services::verbs::peer_directory(&cell)),
            admin: admission.admit(admin),
        }.register(router.routes());
    }

    #[cfg(feature = "flight-sql")]
    fn open_flight(
        &self, settings: &crate::config::GrpcSettings, flight_settings: &crate::config::FlightSettings, placed: &mut HostedOptions,
        sessions: &rtdb_session::host::SessionHost, router: &mut rtdb_grpc::router::ListenerRouter, listeners: &mut Listeners,
    ) -> Result<()> {
        let config = self.config;
        let dynamic_endpoints = resolved_analytical_endpoints(
            &[],
            placed.analytical_directory.as_deref(),
        );
        let transport = config.flight_transport(
            flight_settings,
            settings.page_token_ttl,
            self.execution_memory_bytes,
            &dynamic_endpoints,
        )?;
        listeners.flight_transport = Some(transport.clone());
        let live_router: Option<Arc<dyn rtdb_flight_sql::AnalyticalEndpointRouter>> =
            if transport.is_stateless_analytical() {
                None
            } else {
                placed.analytical_directory.as_ref().map(|directory| {
                    Arc::new(LiveAnalyticalRouter::new(
                        Arc::clone(directory),
                        config.analytical.endpoints().to_vec(),
                    )) as Arc<dyn rtdb_flight_sql::AnalyticalEndpointRouter>
                })
            };
        listeners.analytical_router = live_router.clone();
        let ports = rtdb_flight_sql::FlightPorts {
            forwarded_peer: placed.flight_peer.take(),
            // A chain opening a Flight SQL session is admitted under the same trust roots as a gRPC call's.
            bearers: config.cell_trust.as_ref().map(|trust| trust.roots.clone())
                .map(|roots| rtdb_auth::bearer::BearerAdmission::new(self.auth.clone(), roots)),
            analytical_router: live_router,
        };
        let (flight_handle, flight_driver) = rtdb_flight_sql::ServerDriver::new(transport, ports, sessions.clone(), self.auth.clone())?;
        flight_driver.register_flight(router);
        listeners.flight = Some((flight_handle, flight_driver));
        Ok(())
    }
}

impl ServerDriver {
    /// Opens the placed application engine and its connection services.
    /// Run exactly once; request shutdown through the handle and join this run before releasing dependencies.
    /// The supplied execution budget must match the cache/execution split of the process allocation ceiling.
    /// Every frontend seals its portable session state under `session_state`, the keyring of the node's pool.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn open_hosted_application(
        config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: HostedOptions,
        session_state: rtdb_session::portable::SessionStateKeyring, effects: rtdb_effects::Effects, network: Arc<dyn Network>,
    ) -> Result<(ServerHandle, Self)> {
        let process = rtdb_telemetry::metric_export::Process::fixture(rtdb_telemetry::metric_export::Role::Node, &config.node_id);
        let ((handle, driver), ()) = Self::open_hosted_application_with(
            config, allocation_limit_bytes, memory, session_state, effects, network, process,
            |_, _, _, _| Ok((placed, ())),
        ).await?;
        Ok((handle, driver))
    }

    /// Construct the placed ports with the application's cache and metrics before constructing services.
    pub(crate) async fn open_hosted_application_with<T>(
        mut config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>,
        session_state: rtdb_session::portable::SessionStateKeyring, effects: rtdb_effects::Effects, network: Arc<dyn Network>,
        process: rtdb_telemetry::metric_export::Process,
        place: impl FnOnce(
            &mut NodeConfiguration, Option<&Arc<rtdb_read_tiers::DiskCache>>, &Registry, Arc<rtdb_tx_contract::unexplained::Reports>,
        ) -> Result<(HostedOptions, T)>,
    ) -> Result<((ServerHandle, Self), T)> {
        let options = validated_options(&config, allocation_limit_bytes, &memory)?;
        #[cfg(feature = "flight-sql")]
        let execution_memory_bytes = options.execution_memory_bytes;
        let reports = Arc::default();
        let telemetry = HostedTelemetry::open(&config, &memory, &effects, &network, process, &reports)?;
        let oidc = oidc_transport(&config, &memory, &effects, &network);
        let (disk_cache, mut registrations) = crate::resources::open_disk_cache(
            &config, &memory, &telemetry.metrics, Arc::clone(effects.monotonic()),
        )?;
        let placed = place(&mut config, disk_cache.as_ref(), &telemetry.metrics, reports);
        let (mut placed, placement) = close_cache_on_error(placed, disk_cache.as_ref()).await?;
        let opened = open_authenticator(&config, &memory, &effects, oidc).await;
        let auth = close_cache_on_error(opened, disk_cache.as_ref()).await?;
        let opened = open_placed_node(&config, options, memory, &effects, &telemetry, &mut placed).await;
        let (node, driver) = close_cache_on_error(opened, disk_cache.as_ref()).await?;
        let cancellation = CancellationToken::new();
        #[cfg(not(feature = "servers"))]
        if config.pgwire.is_some() || config.grpc.is_some() {
            return Err(reject_listeners(driver, disk_cache.as_ref()).await);
        }
        let setup = telemetry.register(&node, &placed.key_homes, &mut registrations);
        #[cfg(feature = "servers")]
        let setup = setup.and_then(|()| ListenerSetup {
            config: &config, effects: &effects, node: &node, auth: &auth, cancellation: &cancellation,
            #[cfg(feature = "pgwire")]
            metrics: &telemetry.metrics,
            #[cfg(feature = "flight-sql")]
            execution_memory_bytes,
        }.open_listeners(&mut placed, session_state, #[cfg(feature = "pgwire")] &mut registrations));
        #[cfg(not(feature = "servers"))]
        let setup = setup.map(|()| {
            drop(session_state);
            Listeners::default()
        });
        let listeners = match setup {
            Ok(listeners) => listeners,
            Err(error) => return Err(close_failed_start(driver, disk_cache.as_ref(), error).await),
        };
        #[cfg(not(feature = "servers"))]
        let node = match placed.key_births.take() {
            Some(births) => node.with_key_births(births),
            None => node,
        };
        let server = Self::assemble(node, driver, auth, telemetry, placed, cancellation, disk_cache, registrations, listeners);
        Ok((server, placement))
    }

    fn assemble(
        node: Node, driver: NodeDriver, auth: Arc<Authenticator>, telemetry: HostedTelemetry, placed: HostedOptions,
        cancellation: CancellationToken, disk_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
        registrations: Vec<rtdb_observe::registry::MetricRegistration>, listeners: Listeners,
    ) -> (ServerHandle, Self) {
        let HostedTelemetry { metrics, tracing, metric_export } = telemetry;
        let HostedOptions { key_homes, analytical_directory, .. } = placed;
        let Listeners {
            #[cfg(feature = "pgwire")]
            pgwire,
            #[cfg(feature = "servers")]
            grpc,
            #[cfg(feature = "flight-sql")]
            flight,
            #[cfg(feature = "flight-sql")]
            flight_transport,
            #[cfg(feature = "flight-sql")]
            analytical_router,
        } = listeners;
        let handle = ServerHandle {
            #[cfg(feature = "servers")]
            grpc_router: grpc.as_ref().map(|(_, _, router)| Arc::new(router.clone())),
            #[cfg(feature = "servers")]
            grpc: grpc.as_ref().map(|(handle, _, _)| handle.clone()),
            #[cfg(feature = "flight-sql")]
            flight: flight.as_ref().map(|(handle, _)| handle.clone()),
            #[cfg(feature = "flight-sql")]
            flight_transport,
            analytical_directory,
            #[cfg(feature = "flight-sql")]
            analytical_router,
            #[cfg(feature = "pgwire")]
            pgwire: pgwire.as_ref().map(|(handle, _)| handle.clone()),
            node, auth, metrics, cancellation, disk_cache,
        };
        let ((tracing, trace_exporter), (metrics, metrics_exporter)) = (tracing.unzip(), metric_export.unzip());
        let ended = CancellationToken::new();
        let exporters = Exporters { tracing: trace_exporter, metrics: metrics_exporter, _ended: ended.clone().drop_guard() };
        let exports = Exports { tracing, metrics, ended };
        let second_key_buckets = key_homes.into_iter().map(|home| home.second).collect();
        (handle.clone(), Self {
            handle, node: driver,
            #[cfg(feature = "pgwire")]
            pgwire,
            #[cfg(feature = "servers")]
            grpc,
            #[cfg(feature = "flight-sql")]
            flight,
            registrations, second_key_buckets, exports, exporters: Some(exporters),
        })
    }

    /// Releases services and drains an unstarted node's resources without starting its workers.
    pub async fn close_without_run(self) -> Result<()> {
        self.handle.shutdown();
        #[cfg(feature = "pgwire")]
        drop(self.pgwire);
        #[cfg(feature = "servers")]
        drop(self.grpc);
        #[cfg(feature = "flight-sql")]
        drop(self.flight);
        self.exports.close();
        let closed = self.node.close_without_run().await;
        if let Some(cache) = &self.handle.disk_cache { cache.close_and_wait().await; }
        closed
    }

    /// The server's exporters, for a process that publishes its metrics before it lets the server run. They end once the
    /// server stopped or was dropped. [`Self::run`] runs those that were not taken.
    pub(crate) fn export(&mut self) -> impl Future<Output = ()> + Send + use<> {
        let exporters = self.exporters.take();
        async move {
            if let Some(exporters) = exporters { exporters.run().await; }
        }
    }

    pub async fn run(mut self) -> Result<()> {
        let guard = ShutdownGuard { node: self.handle.node.clone(), cancellation: self.handle.cancellation.clone() };
        let mut exporters = JoinSet::new();
        exporters.spawn(self.export());
        let _registrations = self.registrations;
        let mut probes = JoinSet::new();
        for second in self.second_key_buckets { probes.spawn(rtdb_cell_custody::second_key_bucket::probe(second)); }
        let mut node = tokio::spawn(self.node.run());
        let mut listeners: JoinSet<Result<()>> = JoinSet::new();
        #[cfg(feature = "pgwire")]
        let pgwire = self.pgwire.map(|(handle, driver)| { listeners.spawn(driver.run()); handle });
        #[cfg(feature = "servers")]
        let grpc = self.grpc.map(|(handle, driver, router)| { listeners.spawn(driver.run(router)); handle });
        #[cfg(feature = "flight-sql")]
        let flight = self.flight.map(|(handle, driver)| { listeners.spawn(driver.run()); handle });
        use step::Exit;
        let exit = tokio::select! {
            biased;
            _ = self.handle.cancellation.cancelled() => Exit::Requested,
            result = &mut node => Exit::Node(result),
            result = listeners.join_next(), if step::listen(listeners.len()) => Exit::Listener(result),
        };
        let join_node = step::join_node(&exit);
        let mut failure = match exit {
            Exit::Requested => None,
            Exit::Node(result) => joined(result).err().or_else(|| Some(unexpected("node"))),
            Exit::Listener(result) => result.and_then(|result| joined(result).err()).or_else(|| Some(unexpected("listener"))),
        };
        #[cfg(feature = "pgwire")]
        if let Some(listener) = pgwire { listener.shutdown(); }
        #[cfg(feature = "servers")]
        if let Some(listener) = grpc { listener.shutdown(); }
        #[cfg(feature = "flight-sql")]
        if let Some(service) = flight { service.shutdown(); }
        while let Some(result) = listeners.join_next().await { remember(&mut failure, joined(result)); }
        self.handle.node.shutdown();
        if join_node { remember(&mut failure, joined(node.await)); }
        self.exports.close();
        self.exports.ended.cancelled().await;
        if let Some(cache) = &self.handle.disk_cache { cache.close_and_wait().await; }
        drop(guard);
        step::finish(failure)
    }
}

struct ShutdownGuard { node: Node, cancellation: CancellationToken }
impl Drop for ShutdownGuard { fn drop(&mut self) { self.cancellation.cancel(); self.node.shutdown(); } }

fn joined(result: std::result::Result<Result<()>, JoinError>) -> Result<()> {
    step::task_result(result.map_err(|error| Anomaly::from_code(crate::errors::SERVER_TASK, rtdb_effects::task_stopped(&error))))
}
fn unexpected(component: &str) -> Anomaly { Anomaly::from_code(crate::errors::COMPONENT_STOPPED, format!("Server {component} stopped before shutdown was requested")) }
fn remember(first: &mut Option<Anomaly>, result: Result<()>) {
    if let Err(error) = result {
        if step::keep_error(first.is_some(), error.category() == AnomalyCategory::Interrupted) {
            *first = Some(error);
        }
    }
}

#[cfg(all(test, feature = "flight-sql"))]
mod tests {
    use super::*;
    use rtdb_cell::analytical_pool::{AnalyticalReaderDirectory, AnalyticalReaderEndpoint};
    use rtdb_database::serving::ServingRole;
    use rtdb_domain::names::NodeId as DomainNodeId;
    use rtdb_wire::analytical::AnalyticalSettings;
    use rtdb_store::register::Pool;

    fn test_keyring() -> rtdb_session::portable::SessionStateKeyring {
        rtdb_session::portable::SessionStateKeyring::new(
            rtdb_session::portable::SessionStateKey::new(1, [0x42; 32]),
        )
    }

    #[tokio::test]
    async fn stateless_reader_server_assembly_sets_serving_role_and_flight_transport_mode() {
        let config = NodeConfiguration::from_engine(crate::config::yaml::parse_yaml("authn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: stateless_reader, analyticalMemoryBytes: 33554432}").unwrap(), std::time::UNIX_EPOCH).unwrap();
        let limit = 128 << 20;
        let memory = config.execution_memory(limit).unwrap();
        let effects = rtdb_effects::system::effects();
        let network: Arc<dyn Network> = Arc::new(rtdb_net::MemoryNetwork::new(Arc::clone(effects.monotonic())));
        let (handle, driver) = ServerDriver::open_hosted_application(
            config, limit, memory, HostedOptions::default(), test_keyring(), effects, network,
        ).await.unwrap();
        assert_eq!(handle.node().serving_role(), ServingRole::StatelessAnalytical);
        assert!(handle.node().is_stateless_analytical());
        let transport = handle.flight_transport().expect("Flight SQL transport mounted");
        assert_eq!(
            transport.analytical,
            AnalyticalSettings::StatelessReader { analytical_memory_bytes: 33_554_432 },
        );
        assert!(transport.analytical.endpoints().is_empty());
        driver.close_without_run().await.unwrap();
    }

    #[tokio::test]
    async fn read_write_server_assembly_syncs_analytical_directory_and_parallel_slices_into_flight_transport() {
        let pool = Pool::new("analytics");
        let node_a = DomainNodeId::new(uuid::Uuid::from_bytes([1; 16])).unwrap();
        let node_b = DomainNodeId::new(uuid::Uuid::from_bytes([2; 16])).unwrap();
        let node_c = DomainNodeId::new(uuid::Uuid::from_bytes([3; 16])).unwrap();
        let directory = Arc::new(AnalyticalReaderDirectory::new(pool));
        let _ = directory.register(
            AnalyticalReaderEndpoint::new(node_a, "grpc+tls://reader-1.internal:50051", "az-a", 0.2).unwrap(),
        );
        let _ = directory.register(
            AnalyticalReaderEndpoint::new(node_b, "grpc+tls://reader-2.internal:50051", "az-b", 0.1).unwrap(),
        );
        let _ = directory.set_draining(node_b, true);
        let _ = directory.register(
            AnalyticalReaderEndpoint::new(node_c, "grpc+tls://reader-3.internal:50051", "az-c", 0.15).unwrap(),
        );

        let config = NodeConfiguration::from_engine(crate::config::yaml::parse_yaml("authn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: read_write, parallelSlices: 4, analyticalEndpoints: ['grpc+tls://static-reader.internal:50051']}").unwrap(), std::time::UNIX_EPOCH).unwrap();
        let limit = 128 << 20;
        let memory = config.execution_memory(limit).unwrap();
        let effects = rtdb_effects::system::effects();
        let network: Arc<dyn Network> = Arc::new(rtdb_net::MemoryNetwork::new(Arc::clone(effects.monotonic())));
        let (handle, driver) = ServerDriver::open_hosted_application(
            config,
            limit,
            memory,
            HostedOptions { analytical_directory: Some(Arc::clone(&directory)), ..Default::default() },
            test_keyring(),
            effects,
            network,
        ).await.unwrap();
        assert_eq!(handle.node().serving_role(), ServingRole::ReadWrite);
        assert!(handle.analytical_directory().is_some());
        let transport = handle.flight_transport().expect("Flight SQL transport mounted");
        assert!(matches!(transport.analytical, AnalyticalSettings::ReadWrite { .. }));
        assert_eq!(transport.analytical.parallel_slices(), 4);
        assert_eq!(transport.effective_parallel_slices(), 4);
        assert!(transport.analytical.endpoints().contains(&"grpc+tls://reader-1.internal:50051".to_owned()));
        assert!(transport.analytical.endpoints().contains(&"grpc+tls://reader-3.internal:50051".to_owned()));
        assert!(transport.analytical.endpoints().contains(&"grpc+tls://static-reader.internal:50051".to_owned()));
        assert!(!transport.analytical.endpoints().contains(&"grpc+tls://reader-2.internal:50051".to_owned()));

        // Dynamic live router reflects directory updates after startup without restarting the server.
        let router = handle.analytical_router().expect("live analytical endpoint router");
        let db = rtdb_storage_encoding::coord::DatabaseId([0x77; 16]);
        assert_eq!(router.eligible_count(), 3);
        let initial_uris = router.assign_slice_uris(db, 3);
        assert!(initial_uris.contains(&"grpc+tls://reader-1.internal:50051".to_owned()));
        assert!(initial_uris.contains(&"grpc+tls://reader-3.internal:50051".to_owned()));
        assert!(initial_uris.contains(&"grpc+tls://static-reader.internal:50051".to_owned()));

        let node_d = DomainNodeId::new(uuid::Uuid::from_bytes([4; 16])).unwrap();
        let _ = directory.register(
            AnalyticalReaderEndpoint::new(node_d, "grpc+tls://reader-4.internal:50051", "az-d", 0.05).unwrap(),
        );
        let _ = directory.set_draining(node_a, true);
        let _ = directory.withdraw(node_c);
        assert_eq!(router.eligible_count(), 2);
        let updated_uris = router.assign_slice_uris(db, 4);
        assert!(updated_uris.contains(&"grpc+tls://reader-4.internal:50051".to_owned()));
        assert!(updated_uris.contains(&"grpc+tls://static-reader.internal:50051".to_owned()));
        assert!(!updated_uris.contains(&"grpc+tls://reader-1.internal:50051".to_owned()));
        assert!(!updated_uris.contains(&"grpc+tls://reader-3.internal:50051".to_owned()));
        driver.close_without_run().await.unwrap();
    }
}
