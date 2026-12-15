use std::{net::SocketAddr, sync::Arc, time::Duration};

use rtdb_auth::Authenticator;
use rtdb_budget::memory::MemoryBudget;
use crate::metrics::Registry;
use rtdb_net::{NetAddress, Network, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
use rtdb_session::node_runtime::{Node, NodeDriver, NodeServices};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::task::{JoinError, JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    config::NodeConfiguration,
    health::{HealthConfig, HealthDriver, HealthHandle},
};

/// What a node placed by an outside authority needs beyond its configuration.
#[derive(Default)]
pub struct HostedOptions {
    pub flight_peer: Option<Arc<dyn rtdb_flight_sql::FlightPeerVerifier>>,
    /// The hosted native enrollment authority for database births, installations and replica instances.
    pub exact_replicas: Option<Arc<dyn rtdb_native_api::grpc::ExactReplicaResolver>>,
    /// A pool member's data routes; absent, the data service serves this node's catalog only.
    pub pool_data: Option<rtdb_adapter_server::data::service::PoolData>,
    pub control_lifecycle: Option<Arc<rtdb_cell::control::ControlLifecycleClient>>,
    pub recovery_coverage: Option<Arc<dyn rtdb_keys::family_head::recovery::cell::CellCoverageRead>>,
    pub key_home: Option<Arc<keyhome::KeyHome>>,
    /// The cell's principal-scoped key bindings, which every name-only keyed Native request resolves first.
    pub key_births: Option<Arc<dyn rtdb_native_api::grpc::KeyBirths>>,
}

#[derive(Clone, Debug, Default)]
pub struct ListenerAddresses { pub pgwire: Option<NetAddress>, pub read_only_pgwire: Option<NetAddress>, pub grpc: Option<NetAddress>, pub health: Option<NetAddress> }

#[derive(Clone)]
pub struct ServerHandle {
    node: Node,
    auth: Arc<Authenticator>,
    metrics: Arc<Registry>,
    addresses: ListenerAddresses,
    primary_pgwire: Option<rtdb_pgwire::ServerHandle>,
    grpc: Option<rtdb_grpc::server::ServerHandle>,
    flight: Option<rtdb_flight_sql::ServerHandle>,
    cancellation: CancellationToken,
    disk_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
}
impl ServerHandle {
    pub fn node(&self) -> &Node { &self.node }
    pub fn disk_cache(&self) -> Option<&Arc<rtdb_read_tiers::DiskCache>> { self.disk_cache.as_ref() }

    pub fn authenticator(&self) -> &Arc<Authenticator> { &self.auth }
    pub fn metrics(&self) -> &impl rtdb_observe::CatalogMetrics { self.metrics.as_ref() }
    pub(crate) fn metric_registry(&self) -> &Arc<Registry> { &self.metrics }
    pub fn addresses(&self) -> &ListenerAddresses { &self.addresses }
    /// The node's gRPC listener, absent when `grpc` is off.
    pub fn grpc(&self) -> Option<&rtdb_grpc::server::ServerHandle> { self.grpc.as_ref() }
    /// The Flight SQL service mounted on the gRPC listener, absent when either is off.
    pub fn flight(&self) -> Option<&rtdb_flight_sql::ServerHandle> { self.flight.as_ref() }
    pub fn primary_pgwire(&self) -> Option<&rtdb_pgwire::ServerHandle> { self.primary_pgwire.as_ref() }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
}

enum ListenerAccept {
    Pgwire {
        accept: Listening,
        handle: rtdb_pgwire::ServerHandle,
        memory: Arc<MemoryBudget>,
    },
    Grpc {
        accept: Listening,
        handle: rtdb_grpc::server::ServerHandle,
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
                            let _ = handle.serve_connection(conn);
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
            Self::Grpc { accept, handle } => handle.listen(accept).await,
        }
    }
}

pub struct ServerDriver {
    handle: ServerHandle,
    node: NodeDriver,
    accept_loops: Vec<ListenerAccept>,
    pgwire: Vec<(rtdb_pgwire::ServerHandle, rtdb_pgwire::ServerDriver)>,
    grpc: Option<(rtdb_grpc::server::ServerHandle, rtdb_grpc::server::ServerDriver, rtdb_grpc::router::GrpcPathRouter)>,
    flight: Option<(rtdb_flight_sql::ServerHandle, rtdb_flight_sql::ServerDriver)>,
    health: Option<(HealthHandle, HealthDriver)>,
    registrations: Vec<crate::metrics::MetricRegistration>,
    tracing: Option<(crate::tracing::TraceExportHandle, crate::tracing::TraceExporter)>,
    metric_export: Option<(crate::metric_export::MetricExportHandle, crate::metric_export::MetricsExporter)>,
}
impl ServerDriver {
    /// Opens the placed application engine and binds every listener before starting any driver.
    /// Run exactly once; request shutdown through the handle and join this run before releasing dependencies.
    /// The supplied execution budget must match the cache/execution split of the process allocation ceiling.
    /// Every frontend seals its portable session state under `session_state`, the keyring of the node's pool.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn open_hosted_application(
        config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>, placed: HostedOptions,
        session_state: rtdb_session::portable::SessionStateKeyring, effects: rtdb_effects::Effects, network: Arc<dyn Network>,
    ) -> Result<(ServerHandle, Self)> {
        let ((handle, driver), ()) = Self::open_hosted_application_with(
            config, allocation_limit_bytes, memory, session_state, effects, network,
            |_, _, _| Ok((placed, ())),
        ).await?;
        Ok((handle, driver))
    }

    /// Construct the placed ports with the application's cache and metrics before binding listeners.
    pub(crate) async fn open_hosted_application_with<T>(
        mut config: NodeConfiguration, allocation_limit_bytes: usize, memory: Arc<MemoryBudget>,
        session_state: rtdb_session::portable::SessionStateKeyring, effects: rtdb_effects::Effects, network: Arc<dyn Network>,
        place: impl FnOnce(
            &mut NodeConfiguration, Option<&Arc<rtdb_read_tiers::DiskCache>>, &Registry,
        ) -> Result<(HostedOptions, T)>,
    ) -> Result<((ServerHandle, Self), T)> {
        config.validate_client_auth()?;
        if matches!(config.auth, rtdb_auth::AuthConfig::InsecureLocalRoot) {
            ::tracing::warn!("INSECURE LOCAL AUTHENTICATION ENABLED: loopback clients can log in as rtdb without a password");
        }
        let options = config.node_options(allocation_limit_bytes)?;
        if memory.limit_bytes() != options.execution_memory_bytes { return Err(Anomaly::from_code(crate::errors::INVALID_MEMORY_BUDGET, "Supplied execution budget differs from the configured allocation split")); }
        let metrics = Registry::new(&config.node_id, Arc::clone(&memory), Arc::clone(effects.monotonic()))?;
        let telemetry = rtdb_outbound::binding::bind(
            rtdb_outbound::binding::ServerTelemetry {
                otlp: config.tracing.enabled.then(|| rtdb_outbound::binding::ExportEndpoint {
                    url: config.tracing.endpoint.clone(),
                    anchors: config.tracing.ca_anchors.clone(),
                }),
            },
            &network,
            &memory,
        )?;
        let metric_export = crate::metric_export::MetricsExporter::open(
            &config.modules,
            config.cloudwatch.clone(),
            metrics.clone(),
            Arc::clone(&memory),
            Arc::clone(effects.monotonic()),
            Arc::clone(effects.wall()),
            Arc::clone(effects.entropy()),
        ).await?;
        let tracing = if let Some(export) = telemetry.otlp {
            match export.and_then(|export| crate::tracing::TraceExporter::open(
                &config.tracing,
                Arc::clone(&memory),
                Arc::clone(effects.monotonic()),
                Arc::clone(effects.wall()),
                Arc::clone(effects.entropy()),
                export,
            )) { Ok(tracing) => Some(tracing), Err(error) => { ::tracing::warn!("Failed to create tracer; tracing is disabled: {error}"); None } }
        } else { None };
        let tracer = tracing.as_ref().map(|(handle, _)| handle.recorder().clone() as Arc<dyn rtdb_observe::Tracer>);
        let oidc = match &config.auth {
            rtdb_auth::AuthConfig::OpenIdConnect(issuer) => {
                let connector = rtdb_outbound::External::new(Arc::new(issuer.egress()), Arc::clone(&network));
                Some(rtdb_auth::OidcTransport {
                    http: Arc::new(rtdb_outbound::HttpClient::new(connector, Arc::clone(&memory))),
                    wall: Arc::clone(effects.wall()),
                })
            }
            _ => None,
        };
        let (disk_cache, mut registrations) = crate::resources::open_disk_cache(&config, &memory, &metrics, Arc::clone(effects.monotonic()))?;
        let (placed, placement) = match place(&mut config, disk_cache.as_ref(), &metrics) {
            Ok(placement) => placement,
            Err(error) => {
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return Err(error);
            }
        };
        // A cell node's configured access holds only while the cell records its policy. Every serving placement is in a
        // cell; only a test opens a node outside one, which has no grant-root stream.
        let opened = match &config.cell_trust {
            Some(trust) => Authenticator::open_in_cell(
                config.auth.clone(), Arc::clone(&memory), Arc::clone(effects.monotonic()), oidc, trust.realm.clone(), trust.roots.clone(),
            ).await,
            #[cfg(any(test, feature = "test-support"))]
            None => Authenticator::open(config.auth.clone(), Arc::clone(&memory), Arc::clone(effects.monotonic()), oidc).await,
            #[cfg(not(any(test, feature = "test-support")))]
            None => Err(Anomaly::from_code(crate::errors::CELL_TRUST, "A serving node is placed in a cell")),
        };
        let auth = match opened {
            Ok(auth) => auth,
            Err(error) => {
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return Err(error);
            }
        };
        let HostedOptions {
            flight_peer,
            exact_replicas,
            pool_data,
            control_lifecycle,
            recovery_coverage,
            key_home,
            key_births,
        } = placed;
        let mut services = NodeServices { execution_observer: Some(metrics.clone()), tracer,
            ..crate::node_assembly::local_services(&effects, metrics.clone()) };
        if !config.search.enabled {
            // Search off reads every scan exactly except through the ordered index, as it did before side indexes.
            services.side_indexes = Arc::new(services.side_indexes.retaining(|kind| *kind == rtdb_format::ordered_index_key::ORDERED_KIND));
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
        registrations.push(metrics.register_provider(node.metrics_provider()?, crate::metrics::MetricScope::Process)?);
        if let Some((handle, _)) = &tracing {
            registrations.push(metrics.register_trace_stats(Arc::clone(handle.recorder()))?);
        }
        if let Some(home) = key_home {
            registrations.push(crate::prometheus::register_key_home(&metrics, home)?);
        }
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
                let listener = network.bind(address(network.as_ref(), &settings.host, port).await?).await?;
                let bound = listener.local_addr();
                config.require_bound_local_root_loopback(bound.as_tcp())?;
                let mut configuration = rtdb_pgwire::ServerConfig { address: bound, maximum_connections: settings.connections,
                    pending_connections: settings.connections, read_only, transport, ..Default::default() };
                configuration.parameters.insert("timezone".into(), timezone.clone());
                // A chain in a startup's `rtdb.capability_chain` is admitted under the same trust roots as Flight SQL's.
                let roots = config.cell_trust.as_ref().map(|trust| trust.roots.clone());
                let (handle, driver) = rtdb_pgwire::ServerDriver::without_listener(configuration, sessions.clone(), auth.clone(), roots)?;
                registrations.push(metrics.register_provider(handle.metrics_provider()?, crate::metrics::MetricScope::Process)?);
                if read_only { addresses.read_only_pgwire = Some(handle.address().clone()); } else { addresses.pgwire = Some(handle.address().clone()); }
                let accept_metrics = Arc::new(AcceptMetrics::default());
                registrations.push(metrics.register_accept(if read_only { "pgwire_ro" } else { "pgwire" }, Arc::clone(&accept_metrics))?);
                let accept = Listening::new(
                    listener,
                    ListenerMode::Plain,
                    AcceptConfig { max_connections: settings.connections, ..AcceptConfig::default() },
                    accept_metrics,
                    Arc::clone(effects.monotonic()),
                    cancellation.child_token(),
                );
                accept_loops.push(ListenerAccept::Pgwire { accept, handle: handle.clone(), memory: Arc::clone(node.memory()) });
                pgwire.push((handle, driver));
            }
        }
        let mut grpc = None;
        let mut flight = None;
        if let Some(settings) = &config.grpc
            && settings.port >= 0
        {
            let listener = network.bind(address(network.as_ref(), &settings.host, settings.port).await?).await?;
            let bound = listener.local_addr();
            config.require_bound_local_root_loopback(bound.as_tcp())?;
            let (handle, driver) = rtdb_grpc::server::ServerDriver::new(bound, cancellation.child_token());
            // `rtdb.v1.Rtdb`, `rtdb.data.v1.Data`, `rtdb.cell.v1.Cell`, `rtdb.admin.v1.Admin` and Flight SQL share the
            // gRPC listener, routed by path; all but Flight SQL, which admits inside its session protocol, pass the
            // shared gRPC admission.
            let mut router = rtdb_grpc::router::GrpcPathRouter::default();
            let admission = rtdb_grpc::admission::AdmissionLayer::new(
                auth.clone(), config.cell_trust.as_ref().map(|trust| trust.roots.clone()), node.memory(), Arc::clone(effects.wall()),
                cancellation.child_token(), rtdb_grpc::server::MAXIMUM_CONCURRENT_CALLS,
            );
            let data = rtdb_adapter_server::data::service::DataService::new(node.serving_catalog(), node.monotonic(), Arc::clone(node.clock()), match pool_data {
                Some(pool) => rtdb_adapter_server::data::service::DataRoutes::Pool(pool),
                None => rtdb_adapter_server::data::service::DataRoutes::Catalog,
            }, admission.chains().cloned());
            let cell = rtdb_adapter_server::cell::service::CellService::new(
                rtdb_adapter_server::cell::service::CellRoutes {
                    lifecycle: config.adapter_lifecycle.clone(), heads: config.adapter_heads.clone(), control_lifecycle,
                    recovery_coverage,
                },
                admission.chains().cloned(),
                Arc::clone(effects.wall()),
            );
            let native = rtdb_native_api::grpc::NativeService::new(sessions.clone(), settings.page_token_ttl);
            let native = match exact_replicas {
                Some(resolver) => native.with_exact_replicas(resolver),
                None => native,
            };
            let native = match key_births {
                Some(births) => native.with_key_births(births),
                None => native,
            };
            let admin = rtdb_adapter_server::admin::AdminService::new(rtdb_adapter_server::admin::AdminRoutes {
                lifecycle: config.adapter_lifecycle.clone().map(|lifecycle| {
                    lifecycle as Arc<dyn rtdb_adapter_server::cell::lifecycle::InstallationLifecycle>
                }),
                authority: config.installation_admin.clone(),
            });
            router.register_admitted(admission.admit(native));
            router.register_admitted(admission.admit(data));
            router.register_admitted(admission.admit(cell));
            router.register_admitted(admission.admit(admin));
            if let Some(flight_settings) = &settings.flight_sql {
                let transport = rtdb_flight_sql::FlightTransport {
                    transaction_idle_timeout: flight_settings.transaction_idle_timeout,
                    prepared_statement_idle_timeout: flight_settings.prepared_statement_idle_timeout,
                    session_idle_timeout: flight_settings.session_idle_timeout,
                    session_unclaimed_timeout: flight_settings.session_unclaimed_timeout,
                    page_token_ttl: settings.page_token_ttl,
                    ..Default::default()
                };
                let ports = rtdb_flight_sql::FlightPorts {
                    forwarded_peer: flight_peer,
                    // A chain opening a Flight SQL session is admitted under the same trust roots as a gRPC call's.
                    chains: config.cell_trust.as_ref().map(|trust| trust.roots.clone())
                        .map(|roots| rtdb_auth::chain::ChainAdmission::new(auth.clone(), roots)),
                };
                let (flight_handle, flight_driver) = rtdb_flight_sql::ServerDriver::new(transport, ports, sessions.clone(), auth.clone())?;
                flight_driver.register_flight(&mut router);
                flight = Some((flight_handle, flight_driver));
            }
            addresses.grpc = Some(handle.address().clone());
            // Flight SQL shares this listener, so its connections are counted under `grpc`.
            let accept_metrics = Arc::new(AcceptMetrics::default());
            registrations.push(metrics.register_accept("grpc", Arc::clone(&accept_metrics))?);
            let accept = Listening::new(
                listener,
                ListenerMode::Plain,
                AcceptConfig::default(),
                accept_metrics,
                Arc::clone(effects.monotonic()),
                cancellation.child_token(),
            );
            accept_loops.push(ListenerAccept::Grpc { accept, handle: handle.clone() });
            grpc = Some((handle, driver, router));
        }
        let health = match &config.health {
            Some(settings) if settings.port >= 0 => {
                let configuration = HealthConfig { address: address(network.as_ref(), &settings.host, settings.port).await?, ..Default::default() };
                let (handle, driver) = HealthDriver::bind(configuration, network.as_ref(), node.clone(), metrics.clone(), auth.clone(), &cancellation).await?;
                registrations.push(metrics.register_accept("health", Arc::clone(driver.accept_metrics()))?);
                addresses.health = Some(handle.address().clone());
                Some((handle, driver))
            }
            _ => None,
        };
        Ok::<_, Anomaly>((addresses, accept_loops, pgwire, grpc, flight, health))
        }.await;
        let (addresses, accept_loops, pgwire, grpc, flight, health) = match listeners {
            Ok(listeners) => listeners,
            Err(error) => {
                let closed = driver.close_without_run().await;
                if let Some(cache) = &disk_cache { cache.close_and_wait().await; }
                return match closed { Ok(()) => Err(error), Err(close) => Err(error.with_context("resource-close-error", close.to_string().into())) };
            }
        };
        let primary_pgwire = pgwire.iter().find(|(listener, _)| Some(listener.address()) == addresses.pgwire.as_ref())
            .map(|(listener, _)| listener.clone());
        let handle = ServerHandle {
            grpc: grpc.as_ref().map(|(handle, _, _)| handle.clone()), flight: flight.as_ref().map(|(handle, _)| handle.clone()),
            node, auth, metrics, addresses, primary_pgwire, cancellation, disk_cache,
        };
        Ok(((handle.clone(), Self { handle, node: driver, accept_loops, pgwire, grpc, flight, health, registrations, tracing, metric_export }), placement))
    }

    /// Releases bound listeners and drains an unstarted node's resources without starting its workers.
    pub async fn close_without_run(self) -> Result<()> {
        self.handle.shutdown();
        drop(self.accept_loops); drop(self.pgwire); drop(self.grpc); drop(self.flight); drop(self.health);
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
        let grpc = self.grpc.map(|(handle, driver, router)| { listeners.spawn(driver.run(router)); handle });
        let flight = self.flight.map(|(handle, driver)| { listeners.spawn(driver.run()); handle });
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
        if let Some(listener) = grpc { listener.shutdown(); }
        if let Some(service) = flight { service.shutdown(); }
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

async fn address(network: &dyn Network, host: &str, port: i32) -> Result<NetAddress> {
    let port = u16::try_from(port).map_err(|_| Anomaly::from_code(crate::errors::PORT, "Listener port is outside the unsigned 16-bit range"))?;
    if let Ok(ip) = host.parse::<std::net::IpAddr>() { return Ok(SocketAddr::new(ip, port).into()) }
    network.resolve(host, port, Duration::from_secs(10)).await?.into_iter().next()
        .ok_or_else(|| Anomaly::from_code(crate::errors::HOST, "Listener hostname resolved to no addresses"))
}
fn joined(result: std::result::Result<Result<()>, JoinError>) -> Result<()> { result.map_err(|error| Anomaly::from_code(crate::errors::SERVER_TASK, error.to_string()))? }
fn unexpected(component: &str) -> Anomaly { Anomaly::from_code(crate::errors::COMPONENT_STOPPED, format!("Server {component} stopped before shutdown was requested")) }
fn remember(first: &mut Option<Anomaly>, result: Result<()>) { if let Err(error) = result { if first.is_none() && error.category() != AnomalyCategory::Interrupted { *first = Some(error); } } }
