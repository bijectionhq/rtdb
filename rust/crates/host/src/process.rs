//! Starts the `rtdb` service modes: node, worker, ingress (the edge) and control (SPEC §6.1, SPEC r4 §3.3).
//!
//! The edge holds only the public trust anchor for membership gossip and splices client traffic unchanged.
//! Other processes hold a node certificate (P6).
//! No mode keeps durable state (R2); no mode needs a control service to serve (R4).

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_tx::ingest::SourceRuntime;
use rtdb_cell::registers::Registers;
use rtdb_identity::{NodeIdentity, Standing, PeerPolicy};
use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::{HostHandle, NodeParts};
use crate::providers::{DomainMedia, OpenedObjects, Keys, Providers, StorageMedia};
use crate::spec::NodeSections;
use crate::logkeeper_logs::LogkeeperLogs;
use crate::{PlacedOptions, ServerDriver, config::{CloudObjects, DomainObjects, NodeConfiguration, PeerCacheSettings}};
use rtdb_unit_store::IoRegion;
use rtdb_read_tiers::DiskCache;
use rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_unit_store::plaintext_cache::{PlaintextCacheConfig, PlaintextTier, SpillConfig};
use rtdb_erasure::ByReachability;
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight};
use rtdb_store_fs::LocalStore;
use rtdb_writer::{DomainOptions, DomainStorage, domain::PlacedDomainInputs};
use rtdb_blob::key::ObjectKey;
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_keys::lineage::LineageSecrets};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, mover::{AdapterOrigin, AdapterWriter}, pool_acts::PoolActs, residency::WakeKind};
use rtdb_cell::lifecycle_directory::{CellLifecycle, LifecycleOptions};
use rtdb_cell_api::lifecycle::PoolLifecycle;
use rtdb_cell::routing::CellRouter;
use rtdb_cell::membership::{Membership, MembershipClient};
use rtdb_edge::front::{FlightIngress, Front, PgwireIngress};
use rtdb_edge::ingress::{Ingress, IngressOptions};
use rtdb_cell::peer::advertised;
use rtdb_edge::relay::{NodeActs, NodeHandler};
use rtdb_cell::zone_peers;

/// How long a node's drain may take: inside ECS's `stopTimeout = 90` (SPEC §5.5).
pub const DRAIN_WITHIN: Duration = Duration::from_secs(80);

/// Opens the media of the storage domain `configuration`'s `domainStorage` section names, for a process of `scope`'s
/// pool: its objects (a local directory or a provider leaf) and the services of its key home, `key_home`.
pub async fn open_domain_media(
    configuration: &NodeConfiguration, key_home: &crate::KeyHomeMedia, scope: &rtdb_identity::PoolAddress,
    effects: &rtdb_effects::Effects,
) -> Result<DomainMedia> {
    let settings = domain_settings(configuration)?;
    let domain = settings.domain.clone();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
    let root = rtdb_blob::StorageRoot::parse(format!("data/{domain}"))?;
    let objects = match &settings.objects {
        DomainObjects::Files(directory) => OpenedObjects::Store(Arc::new(LocalStore::open(
            directory.join("objects").join(domain.as_str()),
            Arc::clone(effects.monotonic()),
        )?)),
        DomainObjects::S3 { bucket, prefix } => {
            let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
            let mut objects = rtdb_s3::S3Config::new(bucket.clone());
            objects.prefix = prefix.clone();
            objects.region = aws.region().map(|region| region.as_ref().to_owned());
            let wall = Arc::clone(effects.wall());
            let creds = Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_env_chain(wall).await?);
            OpenedObjects::Provider(objects.open(creds, rtdb_blob::IoRegion::new(), &root).await?)
        }
        DomainObjects::Cloud(objects) => OpenedObjects::Provider(open_cloud_objects(objects, &root, rtdb_blob::IoRegion::new()).await?),
    };
    Ok(DomainMedia {
        storage: StorageMedia {
            domain,
            objects,
            // A process over a storage domain disposes of its databases' key series, so it holds the retirement.
            keys: Keys::Retiring(crate::resources::domain_key_service(settings).await?.with_retirement::<rtdb_erasure::CondemnedSeries>().1),
            keyrings: key_home.keyrings(scope).await?,
        },
        due_keys: key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
        credentials: Arc::new(key_home.source_credentials()?),
    })
}

/// The process's `Keys` arm does not match its role (cross-pass X13-p).
pub const KEY_RETIREMENT_ROLE: &str = "rtdb.host/key-retirement-role";

fn domain_settings(configuration: &NodeConfiguration) -> Result<&crate::config::DomainStorageSettings> {
    configuration.domain_storage.as_ref().ok_or_else(|| {
        Anomaly::incorrect("rtdb.multi/domain-storage", "A placed node requires a domainStorage section")
    })
}

/// The storage domain over `media`, with `configuration`'s `domainStorage` settings. Its databases charge their memory
/// to a scope of the process's `memory`. With `cache`, the node's or worker's disk cache, its immutable objects are read
/// from that cache, then from the zone peer the cache consults, then from storage. Each database derives its iids from
/// its fork family's lineage secret, from the domain's key home; its log records are sealed by Logkeeper's client under
/// each segment's own key `K_S`.
pub fn domain_storage(
    configuration: &NodeConfiguration, media: StorageMedia, memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>, effects: &rtdb_effects::Effects,
) -> Result<DomainStorage> {
    let settings = domain_settings(configuration)?;
    let StorageMedia { domain, objects, keys, keyrings } = media;
    let plaintext_tier = match &settings.plaintext_cache {
        None => PlaintextTier::Off,
        Some(cache) => PlaintextTier::enabled(
            PlaintextCacheConfig {
                memory_bytes: cache.memory_bytes,
                spill: cache.spill_path.clone().map(|directory| SpillConfig { directory, bytes: cache.spill_bytes }),
                swap_encrypted: cache.swap_encrypted,
            },
            memory.scope(),
        ),
    };
    let units = match objects {
        OpenedObjects::Store(store) => rtdb_unit_store::unit_store::UnitStore::open(store, Arc::clone(&keyrings), plaintext_tier.clone())?,
        OpenedObjects::Provider(opened) => {
            let (units, _spaces) = rtdb_unit_store::unit_store::UnitStore::open_provider(opened, Arc::clone(&keyrings), plaintext_tier.clone())?;
            units
        }
    };
    let lineage_secrets: Arc<dyn LineageSecrets> = Arc::new(KeyHomeLineageSecrets::new(
        Arc::new(units.clone()),
        Arc::clone(keyrings.lineages()),
    ));
    let options = DomainOptions::placed(PlacedDomainInputs {
        monotonic: Arc::clone(effects.monotonic()),
        wall: Arc::clone(effects.wall()),
        memory: memory.scope(),
        disposal_pace: settings.collection_interval,
        derived_kinds: rtdb_fold_persisted::derived::DerivedKinds::new(
            crate::node_assembly::default_artefact_kinds(),
        )?,
        read_cache: cache.cloned(),
        plaintext_tier,
        lineage_secrets,
        erase_inflight: EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?,
    });
    let Keys::Retiring(retirement) = keys else {
        return Err(Anomaly::incorrect(KEY_RETIREMENT_ROLE, "A process over a storage domain disposes of its key series and needs the key retirement"));
    };
    let keys = Arc::clone(retirement.service());
    DomainStorage::from_units(domain, units, keys, options, Arc::new(rtdb_cell::DomainCollection(ByReachability::new(retirement))))
}

async fn open_cloud_objects(
    objects: &CloudObjects,
    root: &rtdb_blob::StorageRoot,
    io: Arc<rtdb_blob::IoRegion>,
) -> Result<rtdb_blob::OpenedProvider> {
    #[cfg(not(any(feature = "azure", feature = "gcs")))]
    let _ = (root, io);

    match objects {
        #[cfg(feature = "azure")]
        CloudObjects::Azure { storage_account, container, prefix, user_managed_identity_client_id, storage_account_endpoint } => {
            let mut config = rtdb_azure::AzureConfig::new(storage_account.clone(), container.clone());
            config.prefix = prefix.clone();
            config.user_managed_identity_client_id = user_managed_identity_client_id.clone();
            config.storage_account_endpoint = storage_account_endpoint.clone();
            let wall = Arc::clone(rtdb_effects::system::effects().wall());
            let creds: Arc<dyn rtdb_azure::credential_port::AzureCredentialPort> =
                Arc::new(rtdb_cloud_identity::AzureManagedIdentitySource::new(user_managed_identity_client_id.clone(), wall)?);
            Ok(config.open(creds, io, root).await?)
        }
        #[cfg(not(feature = "azure"))]
        CloudObjects::Azure { .. } => Err(Anomaly::incorrect(
            "rtdb.server/domain-storage", "Azure domain objects require the azure feature",
        )),
        #[cfg(feature = "gcs")]
        CloudObjects::Gcs { project_id, bucket, prefix } => {
            let mut config = rtdb_gcs::GcsConfig::new(project_id.clone(), bucket.clone());
            config.prefix = prefix.clone();
            let wall = Arc::clone(rtdb_effects::system::effects().wall());
            let creds: Arc<dyn rtdb_gcs::credential_port::GcsCredentialPort> =
                Arc::new(rtdb_cloud_identity::GcpAdcSource::default_adc(wall)?);
            Ok(config.open(creds, io, root).await?)
        }
        #[cfg(not(feature = "gcs"))]
        CloudObjects::Gcs { .. } => Err(Anomaly::incorrect(
            "rtdb.server/domain-storage", "GCS domain objects require the gcs feature",
        )),
    }
}

struct NodeSettings {
    effects: rtdb_effects::Effects,
    identity: NodeIdentity,
    /// The registers (`route/`, `name/`, `member/`, `due/`): `--registers`.
    registers: rtdb_cell::registers::Registers,
    /// The head registers of the cell's pools (SPEC r4 §5.2), through Logkeeper.
    logs: rtdb_cell::lifecycle::LifecycleLogs,
    heads: Arc<rtdb_cell_api::heads::route::NodeHeads>,
    /// The certificate's renewal standing, from `rtdb_identity::Renewal::standing`.
    standing: watch::Receiver<Standing>,
    /// Also opens the pool's storage domain (`databases::writer_databases`), once the serving node exists: its writers
    /// tell the node's erasure observer, and wake parked descendants through the cell.
    configuration: NodeConfiguration,
    allocation_limit_bytes: usize,
    /// The node's execution memory, shared by the serving engine and the storage domain's databases.
    memory: Arc<MemoryBudget>,
    /// Where the node accepts verified peers: operator requests, the control process's acts and its pool's nodes.
    peer: SocketAddr,
    /// Where the node accepts client TLS from the edge (`front`): the peer listener's host at the cell's client port.
    client: SocketAddr,
    /// The certificate the node presents to clients for its cell's database names.
    client_tls: Arc<tokio_rustls::rustls::ServerConfig>,
    /// The address peers use when the listener binds on all interfaces.
    advertise_host: Option<String>,
    /// Where the node serves its disk cache to its zone's nodes and workers (`--peer-cache-port`, default
    /// `zone_peers::PEER_CACHE_PORT`, on the peer listener's IP); `None` keeps it out of the peer cache.
    /// `peerCache.enabled: false` does too.
    peer_cache: Option<SocketAddr>,
    cache_dir: PathBuf,
    /// Whether this node's writers compact their own databases; off when the pool has workers.
    local_compaction: bool,
    /// The source runtime installed on this node's writers.
    sources: Arc<dyn SourceRuntime>,
    agent: AgentOptions,
    history_policy: rtdb_cell::records::HistoryPolicy,
}

#[derive(Debug)]
struct PoolAdapter {
    pool: String,
    memory: Arc<MemoryBudget>,
    agent: std::sync::OnceLock<std::sync::Weak<Agent>>,
}

impl PoolAdapter {
    fn agent(&self) -> Result<Arc<Agent>> {
        self.agent.get().and_then(std::sync::Weak::upgrade)
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/adapter-starting", "The pool node is unavailable"))
    }
}

#[async_trait::async_trait]
impl rtdb_data_api::AdapterIngress for PoolAdapter {
    fn pool(&self) -> &str { &self.pool }

    async fn reader(&self, name: &str, principal: &rtdb_auth::Principal) -> Result<Arc<dyn rtdb_session::AdapterAttachment>> {
        let agent = self.agent()?;
        let db_id = agent.residency().admit_adapter_database(name, principal.user_id()).await?;
        let feed_key = agent.residency().adapter_feed_key(db_id).await?;
        Ok(Arc::new(
            rtdb_session::serving::Attachment::new(agent.residency().adapter_reader(db_id).await?, Arc::clone(&self.memory))
                .with_capability_scope(self.pool.clone(), feed_key),
        ))
    }

    async fn writer(
        &self, name: &str, principal: &rtdb_auth::Principal, origin: rtdb_data_api::RequestOrigin,
        purpose: rtdb_data_api::WriterPurpose,
    ) -> Result<rtdb_data_api::WriterTarget> {
        let agent = self.agent()?;
        let db_id = agent.residency().admit_adapter_database(name, principal.user_id()).await?;
        use rtdb_data_api::{WriterPurpose, WriterTarget};
        let origin = if origin.relayed {
            AdapterOrigin::Relay
        } else {
            AdapterOrigin::Client { proof: origin.proof, remote: origin.remote }
        };
        let wake = match purpose {
            WriterPurpose::Serving => WakeKind::Demand,
            WriterPurpose::Erasure => WakeKind::Erasure,
        };
        Ok(match agent.mover().adapter_writer(db_id, origin, wake).await? {
            AdapterWriter::Local { catalog, hold } => WriterTarget::Local { catalog, hold: Box::new(hold) },
            AdapterWriter::Peer(stream) => WriterTarget::Peer(stream),
        })
    }
}

struct PoolPgwire(rtdb_pgwire::ServerHandle);
impl PgwireIngress for PoolPgwire {
    fn client(&self, stream: tokio_rustls::server::TlsStream<TcpStream>, remote: SocketAddr) -> Result<()> {
        self.0.accept_pool_client(stream, remote)
    }
}

struct PoolFlight(rtdb_flight_sql::ServerHandle);

impl FlightIngress for PoolFlight {
    fn client(&self, stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>, remote: SocketAddr) -> Result<()> {
        self.0.accept_pool_client(stream, remote)
    }

    fn peer(&self, stream: Box<dyn rtdb_cell::peer::Transport>, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.0.accept_pool_relay(stream, proof, remote)
    }
}

/// Assembles a node: its serving engine, storage domain, agent, client front and peer relay, as components of one
/// [`HostDriver`]. The node serves once its listeners are bound and its member record names its peer address.
pub(crate) async fn start_node(sections: NodeSections, providers: Providers) -> Result<(HostHandle, HostDriver)> {
    let Providers { effects, identity, certification, registers: store, log, keeper_verifier, segment_keys, domain, client_tls } = providers;
    let standing = certification.standing();
    let NodeSections {
        mut configuration, allocation_limit_bytes, memory, limits, scale, peer, client, advertise_host, peer_cache, cache_dir,
        local_compaction, agent, history_policy,
    } = sections;
    let registers = Registers::new(Arc::clone(&store));
    let logs = LogkeeperLogs::over(&identity, log, store, limits, scale, keeper_verifier, segment_keys, &effects)?;
    if let Err(error) = logs.refresh_keepers().await {
        tracing::warn!(code = %error.code, "The keeper hints could not be read at startup; the node retries before placing a segment");
    }
    let heads = rtdb_cell_api::heads::route::NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(),
        Some((rtdb_store::register::Pool::new(identity.scope().pool.to_string()), logs.pool_feed())),
        rtdb_store::register::Cell::new(identity.scope().cell.to_string()),
    ));
    configuration = configuration.with_adapter_heads(Arc::new(rtdb_cell_api::heads::route::HeadsRoute(Arc::clone(&heads))));
    configuration.trust_roots = Some(heads.clone());
    let sources = crate::source_kinds(&domain.credentials, &effects, configuration.egress.clone());
    let settings = NodeSettings {
        effects, identity, registers, logs: logs.lifecycle_logs(), heads, standing, configuration, allocation_limit_bytes, memory,
        peer, client, client_tls, advertise_host, peer_cache, cache_dir, local_compaction, sources, agent, history_policy,
    };
    let (handle, mut driver) = node(settings, domain).await?;
    let cancellation = driver.cancellation();
    driver.spawn(async move { logs.run_keepers(cancellation).await; Ok(()) });
    driver.hold(certification);
    Ok((handle, driver))
}

async fn node(mut settings: NodeSettings, domain: DomainMedia) -> Result<(HostHandle, HostDriver)> {
    // The storage domain is opened from the configuration as given, before the node's own adjustments below.
    let storage_configuration = settings.configuration.clone();
    // The node's own listeners are reached only through its client front, which terminates client TLS.
    if let Some(server) = settings.configuration.server.as_mut() { server.host = "127.0.0.1".into(); server.ssl = None; }
    if let Some(flight) = settings.configuration.flight_sql.as_mut() { flight.host = "127.0.0.1".into(); }
    if settings.configuration.disk_cache.is_none() {
        settings.configuration.disk_cache = Some(crate::config::DiskCacheSettings { path: settings.cache_dir.clone(), maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    if !settings.local_compaction { settings.configuration.compactor.threads = 0; }
    // Validates the adjusted configuration; the budget itself was sized before the databases were built.
    settings.configuration.node_options(settings.allocation_limit_bytes)?;
    let cache_root = settings.configuration.disk_cache.as_ref().map(|cache| cache.path.clone());
    let peer_cache_settings = settings.configuration.peer_cache.clone();
    let memory = Arc::clone(&settings.memory);
    let pool = rtdb_cell::peer::own_pool(&settings.identity.scope())?;
    let membership = Arc::new(rtdb_cell::membership::Membership::default());
    let effects = settings.effects;
    let lifecycle_acts = Arc::new(PoolActs::new(&settings.identity, Arc::clone(effects.wall()))?);
    let cell_lifecycle = Arc::new(CellLifecycle::new(
        settings.registers.clone(), rtdb_store::register::Cell::new(settings.identity.scope().cell.to_string()),
        lifecycle_acts.clone(),
        LifecycleOptions {
            history_policy: settings.history_policy,
            ..LifecycleOptions::for_pool(pool.clone(), settings.identity.node().to_string())
        },
        Arc::clone(effects.wall()),
    ));
    let lifecycle = Arc::new(PoolLifecycle::new(Arc::clone(&cell_lifecycle), pool.clone(), Arc::clone(effects.wall())));
    settings.configuration = settings.configuration.with_adapter_lifecycle(lifecycle.clone());
    settings.configuration = settings.configuration.with_adapter_handoff(Arc::new(rtdb_cell::handoff::HandToSuccessor::new(
        &settings.identity, Arc::clone(&membership), Arc::clone(effects.wall()),
    )?));
    let adapter = Arc::new(PoolAdapter { pool: pool.as_str().to_owned(), memory: Arc::clone(&settings.memory), agent: Default::default() });
    let placed = PlacedOptions { adapter_ingress: Some(adapter.clone()), ..Default::default() };
    let (server, server_driver) = Box::pin(ServerDriver::open_placed_application(
        settings.configuration, settings.allocation_limit_bytes, memory, placed, effects.clone(),
    )).await?;
    let opened = async {
        let own_log = settings.logs.pools.of(&pool)?;
        let DomainMedia { storage, due_keys, credentials: _ } = domain;
        let storage = domain_storage(&storage_configuration, storage, &settings.memory, server.disk_cache(), &effects)?;
        let grants = rtdb_cell::grant_roots::GrantSource::new(settings.registers.shared().clone(), pool.clone());
        let roots = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), grants, due_keys);
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(settings.registers.shared().clone(), pool.clone());
        settings.heads.attach_pool_watch(pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), roots.freshness());
        let control_dialer = rtdb_cell::peer::Dialer::new(settings.identity.clone(), Duration::from_secs(2), Arc::clone(effects.wall()))?;
        settings.heads.attach_remote_footprint_roots(rtdb_cell::grant_roots::RemoteFootprintRoots::new(
            settings.registers.clone(), control_dialer, Arc::clone(effects.wall()),
        ));
        settings.heads.attach_seal_history(rtdb_cell::seal_history::SealHistory::new(storage.buffers().object_store().clone(), storage.domain_name().into()));
        settings.heads.attach_footprint_inventory(rtdb_cell::head_access::FootprintInventory::new(storage.clone()));
        settings.heads.attach_fork_filter_reader(rtdb_cell::head_access::ForkFilterReader::new(pool.clone(), storage.clone()));
        let databases = rtdb_cell::databases::writer_databases(
            storage, &settings.identity, &settings.registers, &pool,
            settings.logs.parent_roots.clone(), own_log, Arc::clone(&membership),
        );
        settings.heads.attach_sealed_changes_reader(rtdb_cell::head_access::SealedChangesReader::new(
            pool.clone(), databases.storage().clone(),
        ));
        Ok::<_, Anomaly>((databases, roots, rotations))
    }.await;
    let (databases, roots, rotations) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    let pgwire = server.primary_pgwire().map(|handle| Arc::new(PoolPgwire(handle.clone())) as Arc<dyn PgwireIngress>);
    let flight = server.flight().map(|handle| Arc::new(PoolFlight(handle.clone())) as Arc<dyn FlightIngress>);
    let peer = TcpListener::bind(settings.peer).await.map_err(io)?;
    let client = TcpListener::bind(settings.client).await.map_err(io)?;
    let peer_address = peer.local_addr().map_err(io)?;
    let client_address = client.local_addr().map_err(io)?;
    let addr = advertised(peer_address, settings.advertise_host.as_deref())?;
    let registers = settings.registers.clone();
    let Supervision { mut driver, commands, lifecycle: host_lifecycle } = HostDriver::supervise();
    let cancellation = driver.cancellation();
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(rotations, cancellation).await; Ok(()) });
    }
    // The disk cache's lifetime orders this node in `rank`, and the zone's peers read its cache over mTLS.
    let mut agent_options = settings.agent;
    if let (Some(cache), Some(root)) = (server.disk_cache().cloned(), cache_root) {
        let lifetime = zone_peers::cache_lifetime(&root)?;
        agent_options.cache = Some(lifetime.hyphenated().to_string());
        if let Some(bind) = settings.peer_cache {
            let peer = PeerCache {
                wall: Arc::clone(effects.wall()),
                identity: &settings.identity, registers: settings.registers.clone(), membership: Some(Arc::clone(&membership)),
                zone: agent_options.zone.clone(), settings: &peer_cache_settings, cache, lifetime, memory: &settings.memory,
                bind, advertise_host: settings.advertise_host.as_deref(),
            };
            agent_options.peer_cache = join(peer, cancellation.clone(), driver.components()).await?;
        }
    }
    let agent = Agent::new(AgentParts {
        monotonic: Arc::clone(effects.monotonic()),
        wall: Arc::clone(effects.wall()),
        identity: settings.identity.clone(), registers: settings.registers.clone(),
        logs: settings.logs, databases, sources: settings.sources, attachments: Arc::new(server.node().clone()), addr, standing: settings.standing,
        retries: Some(cell_lifecycle),
        options: agent_options,
    })?;
    let _ = adapter.agent.set(Arc::downgrade(&agent));
    agent.bind_pool_acts(&lifecycle_acts);
    {
        let (registers, pool, node) = (registers.clone(), agent.pool().clone(), rtdb_store::register::NodeId::new(agent.node_id()));
        let addresses = Addresses {
            peer: Some(peer_address), client: Some(client_address), flight: server.addresses().flight_sql,
            listen: Vec::new(), node: Some(agent.node_id().to_owned()),
        };
        let monotonic = Arc::clone(effects.monotonic());
        driver.ready_with(Box::pin(async move {
            let peer = peer_address.to_string();
            loop {
                let record = registers.control_records().read_member(&pool, &node).await?;
                if record.is_some_and(|record| record.addr() == peer && !record.draining()) {
                    return Ok(addresses);
                }
                monotonic.sleep(MEMBERSHIP_POLL).await;
            }
        }));
    }
    // The agent's exit request (drained, certificate expiry, every watchdog fired) stops the node.
    driver.exit_on(agent.exit());
    driver.spawn(server_driver.run());
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); driver.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    let front = Arc::new(Front { pool: pool.as_str().to_owned(), tls: settings.client_tls, pgwire, flight: flight.clone() });
    driver.spawn(rtdb_edge::front::serve(client, front, cancellation.clone()));
    let heads = Arc::clone(&settings.heads);
    let roots_rotated = Arc::new(move |version| heads.roots_rotated(version));
    let handler = Arc::new(NodeHandler { node: Arc::clone(&agent) as Arc<dyn NodeActs>, flight, roots_rotated, membership });
    driver.spawn(rtdb_cell::peer::serve(peer, settings.identity, Arc::clone(effects.wall()), handler, cancellation.clone()));
    {
        let agent = Arc::clone(&agent);
        driver.drain_with(DRAIN_WITHIN, Box::pin(async move { let _ = agent.mover().drain().await; }));
    }
    {
        let server = server.clone();
        driver.stop_with(move || server.shutdown());
    }
    let handle = HostHandle::new(commands, host_lifecycle, Some(NodeParts { server, agent, lifecycle, registers }));
    Ok((handle, driver))
}

/// How often a starting node reads its member record until it names the node's peer address.
const MEMBERSHIP_POLL: Duration = Duration::from_millis(100);

pub struct IngressSettings {
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub cell: rtdb_store::register::Cell,
    pub registers: rtdb_cell::registers::Registers,
    pub membership_client: MembershipClient,
    /// The client listeners: pgwire, and Flight SQL when the cell serves it. The edge treats them alike.
    pub listeners: Vec<TcpListener>,
    pub options: IngressOptions,
}

/// Runs the edge until cancelled. It splices client TLS and learns pool membership from authenticated servers.
pub async fn run_ingress(settings: IngressSettings, cancellation: CancellationToken) -> Result<()> {
    let wall = settings.wall;
    let router = CellRouter::new(settings.registers.clone(), settings.cell, settings.options.route_ttl, None, Arc::clone(&wall));
    let membership = Arc::clone(router.membership());
    let ingress = Ingress::new(router, settings.options)?;
    let mut served = JoinSet::new();
    for listener in settings.listeners {
        served.spawn(rtdb_edge::ingress::serve(listener, Arc::clone(&ingress), cancellation.clone()));
    }
    let refresh = cancellation.child_token();
    let membership_task = tokio::spawn(async move {
        rtdb_cell::membership::run_cell(&membership, &settings.registers, &settings.membership_client, wall.as_ref(), refresh).await;
    });
    let mut failure = None;
    while let Some(result) = served.join_next().await {
        if let Ok(Err(error)) = result { failure.get_or_insert(error); }
    }
    membership_task.abort();
    let _ = membership_task.await;
    failure.map_or(Ok(()), Err)
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/listener", error.to_string()) }

/// What one process brings to its zone's peer cache.
pub struct PeerCache<'a> {
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub identity: &'a NodeIdentity,
    pub registers: Registers,
    pub membership: Option<Arc<rtdb_cell::membership::Membership>>,
    pub zone: String,
    pub settings: &'a PeerCacheSettings,
    pub cache: Arc<DiskCache>,
    /// The cache's lifetime, from [`zone_peers::cache_lifetime`].
    pub lifetime: Uuid,
    pub memory: &'a Arc<MemoryBudget>,
    /// Where the verified peer-cache listener binds.
    pub bind: SocketAddr,
    pub advertise_host: Option<&'a str>,
}

/// Joins the zone's peer cache unless `peerCache.enabled` is false: `cache` asks the zone's peers before its provider,
/// and serves them on `bind` until `cancellation`. Both directions use the job protocol's mTLS with this process's
/// certificate, admitting only certificates of its own pool, whose zone's members are its roster. Answers the address to advertise as
/// the member record's `peer_cache`.
pub async fn join(peer: PeerCache<'_>, cancellation: CancellationToken, tasks: &mut JoinSet<Result<()>>) -> Result<Option<String>> {
    if !peer.settings.enabled { return Ok(None); }
    let pool = rtdb_cell::peer::own_pool(&peer.identity.scope())?;
    let admitted = || PeerPolicy::Pool(peer.identity.scope());
    let membership = if let Some(membership) = peer.membership {
        membership
    } else {
        let membership = Arc::new(Membership::default());
        let reader = Arc::clone(&membership);
        let registers = peer.registers;
        let pool = pool.clone();
        let client = MembershipClient::new(&peer.identity.scope().cell, peer.identity.trust().clone())?;
        let id = peer.identity.node().to_string();
        let wall = Arc::clone(&peer.wall);
        let cancellation = cancellation.clone();
        tasks.spawn(async move {
            rtdb_cell::membership::run_pool(&reader, &registers, &client, &pool, &id, wall.as_ref(), cancellation).await;
            Ok(())
        });
        membership
    };
    let peers = zone_peers::RosterPeers::new(membership, pool, peer.zone, peer.wall);
    let client = peer.identity.client_config(admitted())?;
    if peer.settings.enabled {
        crate::peer_cache_server::attach_peer_cache(peer.settings.timeout, &peer.cache, zone_peers::peer_node(peer.lifetime), peers, client, peer.memory)?;
    }
    let server = peer.identity.server_config(admitted())?;
    let listener = TcpListener::bind(peer.bind).await.map_err(peer_cache_io)?;
    let advertised = advertised(listener.local_addr().map_err(peer_cache_io)?, peer.advertise_host)?;
    if advertised.parse::<SocketAddr>().is_err() {
        tracing::warn!(%advertised, "The peer cache is advertised by name; zone peers reach only IP:PORT addresses");
    }
    tasks.spawn(crate::peer_cache_server::serve_peer_cache(listener, server, peer.cache, cancellation));
    Ok(Some(advertised))
}

fn peer_cache_io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/peer-cache", error.to_string()) }
