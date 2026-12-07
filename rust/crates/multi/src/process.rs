//! Starts the `rtdb-multi` service modes: node, worker, ingress (the edge) and control (SPEC §6.1, SPEC r4 §3.3).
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
use crate::{PlacedOptions, ServerDriver, ServerHandle, config::{CloudObjects, DomainObjects, NodeConfiguration, PeerCacheSettings}};
use rtdb_unit_store::{IoRegion, ObjectStore};
use rtdb_unit_store::disk_cache::DiskCache;
use rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_unit_store::plaintext_cache::{PlaintextCache, PlaintextCacheConfig, SpillConfig, SystemPageLock};
use rtdb_erasure::ByReachability;
use rtdb_fold_core::erasure::{ERASE_REWRITE_BOUND, EraseInflight};
use rtdb_store_fs::LocalStore;
use rtdb_writer::{DomainOptions, DomainStorage, domain::PlacedDomainInputs};
use rtdb_blob::key::ObjectKey;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp}, rtdb_keys::lineage::LineageSecrets};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_cell::agent::{Agent, AgentOptions, AgentParts, mover::{AdapterOrigin, AdapterWriter}, pool_acts::PoolActs, residency::WakeKind};
use rtdb_cell::lifecycle_directory::{CellLifecycle, LifecycleOptions};
use rtdb_adapter_server::lifecycle::PoolLifecycle;
use rtdb_cell::routing::CellRouter;
use rtdb_cell::membership::{Membership, MembershipClient};
use rtdb_edge::front::{FlightIngress, Front, PgwireIngress};
use rtdb_edge::ingress::{Ingress, IngressOptions};
use rtdb_cell::peer::advertised;
use rtdb_edge::relay::{NodeActs, NodeHandler};
use rtdb_cell::zone_peers;

/// How long a node's drain may take: inside ECS's `stopTimeout = 90` (SPEC §5.5).
pub const DRAIN_WITHIN: Duration = Duration::from_secs(80);

/// The storage domain named by `configuration`'s `domainStorage` section, for a node of `scope`'s pool.
/// Its databases charge their memory to a scope of the node's `memory`. With `cache`, the node's or worker's disk
/// cache, its immutable objects are read from that cache, then from the zone peer the cache consults, then from storage.
/// Each database derives its iids from its fork family's lineage secret, from the domain's key home; its log records
/// are sealed by Logkeeper's client under each segment's own key `K_S`.
pub async fn domain_storage(
    configuration: &NodeConfiguration, scope: &rtdb_identity::PoolAddress, memory: &Arc<MemoryBudget>,
    cache: Option<&Arc<DiskCache>>, runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
) -> Result<DomainStorage> {
    let settings = configuration.domain_storage.as_ref().ok_or_else(|| {
        Anomaly::incorrect("rtdb.multi/domain-storage", "A placed node requires a domainStorage section")
    })?;
    let domain = settings.domain.clone();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
    let store: Arc<dyn ObjectStore> = match &settings.objects {
        DomainObjects::Files(directory) => Arc::new(LocalStore::open(directory.join("objects").join(domain.as_str()), Arc::clone(crate::host_effects::os_effects().monotonic()))?),
        DomainObjects::S3 { bucket, prefix } => {
            let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).load().await;
            let mut objects = rtdb_s3::S3Config::new(bucket.clone());
            objects.prefix = prefix.clone();
            objects.region = aws.region().map(|region| region.as_ref().to_owned());
            let wall = Arc::clone(crate::host_effects::os_effects().wall());
            let creds = Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_env_chain(wall).await?);
            let opened = objects
                .open(creds, rtdb_blob::IoRegion::new(), &rtdb_blob::StorageRoot::parse(format!("data/{domain}"))?)
                .await?;
            Arc::new(OpenedProviderObjectStore(opened))
        }
        DomainObjects::Cloud(objects) => {
            let opened = open_cloud_objects(objects, &rtdb_blob::StorageRoot::parse(format!("data/{domain}"))?, rtdb_blob::IoRegion::new()).await?;
            Arc::new(OpenedProviderObjectStore(opened))
        }
    };
    let keys = crate::resources::domain_key_service(settings).await?;
    let keyrings = crate::resources::domain_keyrings(settings, scope).await?;
    let lineage_secrets: Arc<dyn LineageSecrets> = Arc::new(KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages())));
    let clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(move || Timestamp(rtdb_effects::WallTime::from_system_time(runtime_clock.wall_now()).as_micros()));
    let options = DomainOptions::placed(PlacedDomainInputs {
        runtime_clock,
        memory: memory.scope(),
        clock,
        disposal_pace: settings.collection_interval,
        derived_kinds: rtdb_fold_persisted::derived::DerivedKinds::new(
            crate::node_assembly::default_artefact_kinds(crate::node_assembly::SearchFileFormat::default()),
        )?,
        read_cache: cache.cloned(),
        plaintext_cache: plaintext_cache(settings, memory)?,
        lineage_secrets,
        erase_inflight: EraseInflight::new(settings.erase_inflight, ERASE_REWRITE_BOUND)?,
    });
    DomainStorage::new(domain, store, Arc::new(keys), keyrings, options, Arc::new(ByReachability))
}

/// The plaintext cache `settings` configure, charged to `memory`; `None` where none is configured or the node
/// may not run one (DEC-E6), which `PlaintextCache::enable` warns of.
fn plaintext_cache(
    settings: &crate::config::DomainStorageSettings, memory: &Arc<MemoryBudget>,
) -> Result<Option<Arc<PlaintextCache>>> {
    let Some(cache) = &settings.plaintext_cache else { return Ok(None) };
    let config = PlaintextCacheConfig {
        memory_bytes: cache.memory_bytes,
        spill: cache.spill_path.clone().map(|directory| SpillConfig { directory, bytes: cache.spill_bytes }),
        swap_encrypted: cache.swap_encrypted,
    };
    Ok(PlaintextCache::enable(&config, memory.scope(), Arc::new(SystemPageLock))?)
}

struct OpenedProviderObjectStore(rtdb_blob::OpenedProvider);

#[async_trait::async_trait]
impl rtdb_store::ObjectStore for OpenedProviderObjectStore {
    async fn head(&self, key: &ObjectKey) -> rtdb_blob::Result<rtdb_store::StoredObject> {
        let meta = self.0.units.head(key).await?;
        Ok(rtdb_store::StoredObject { key: meta.key, size: meta.size })
    }
    async fn read_object(&self, key: &ObjectKey, read: rtdb_store::ObjectRead<'_>) -> rtdb_blob::Result<bytes::Bytes> {
        match read {
            rtdb_store::ObjectRead::Range(range) => self.0.units.read(key, Some(range)).await,
            _ => self.0.units.read(key, None).await,
        }
    }
    async fn get_tagged(&self, key: &ObjectKey) -> rtdb_blob::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        Ok(self.0.registers.get_tagged(key).await?.map(|(b, t)| (
            b.clone(),
            rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                .unwrap_or_else(|| rtdb_store::Tag::content(&b)),
        )))
    }
    async fn put_if(&self, key: &ObjectKey, bytes: bytes::Bytes, condition: rtdb_store::Condition) -> rtdb_blob::Result<rtdb_store::PutOutcome> {
        match condition {
            rtdb_store::Condition::Absent | rtdb_store::Condition::AbsentOrIdentical => {
                match self.0.registers.create(key, bytes.clone()).await? {
                    rtdb_blob::CreateOutcome::Created(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                            .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    rtdb_blob::CreateOutcome::Occupied => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
            rtdb_store::Condition::Matches(tag) => {
                let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
                    .unwrap_or_else(|| rtdb_blob::Tag::new(""));
                match self.0.registers.replace(key, &blob_tag, bytes.clone()).await? {
                    rtdb_blob::ReplaceOutcome::Replaced(t) => Ok(rtdb_store::PutOutcome::Applied(
                        rtdb_store::Tag::provider(t.entity_tag().map(str::to_owned), t.generation().map(str::to_owned))
                            .unwrap_or_else(|| rtdb_store::Tag::content(&bytes)),
                    )),
                    rtdb_blob::ReplaceOutcome::Conflict => Ok(rtdb_store::PutOutcome::Conflict),
                }
            }
        }
    }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_store::Tag) -> rtdb_blob::Result<bool> {
        let blob_tag = rtdb_blob::Tag::provider(tag.entity_tag().map(str::to_owned), tag.generation().map(str::to_owned))
            .unwrap_or_else(|| rtdb_blob::Tag::new(""));
        self.0.registers.delete_tagged(key, &blob_tag).await
    }
    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> rtdb_blob::Result<()> {
        let _ = self.0.units.publish_file(key, source).await?;
        Ok(())
    }
    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_blob::Result<Vec<rtdb_store::StoredObject>> {
        let entries = self.0.units.list_all(directory).await?;
        Ok(entries.into_iter().map(|m| rtdb_store::StoredObject { key: m.key, size: m.size }).collect())
    }
    async fn delete(&self, key: &ObjectKey) -> rtdb_blob::Result<()> {
        if let Some((_, tag)) = self.0.registers.get_tagged(key).await? {
            let _ = self.0.registers.delete_tagged(key, &tag).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl rtdb_unit_store::ReservedReads for OpenedProviderObjectStore {
    async fn get_reserved_range(&self, key: &ObjectKey, range: std::ops::Range<u64>, reservation: rtdb_unit_store::ReadReservation) -> rtdb_blob::Result<rtdb_unit_store::RetainedBytes> {
        let bytes = self.0.units.read(key, Some(range)).await?;
        reservation.finish(bytes)
    }
}

#[async_trait::async_trait]
impl ObjectStore for OpenedProviderObjectStore {
    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: bytes::Bytes) -> rtdb_blob::Result<rtdb_unit_store::StoredUnit> {
        let published = self.0.units.publish(name.key(), bytes).await?;
        Ok(rtdb_unit_store::StoredUnit { sha256: published.digest, length: published.size, sealed: None })
    }
    async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &std::path::Path) -> rtdb_blob::Result<rtdb_unit_store::StoredUnit> {
        let published = self.0.units.publish_file(name.key(), source).await?;
        Ok(rtdb_unit_store::StoredUnit { sha256: published.digest, length: published.size, sealed: None })
    }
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
            let wall = Arc::clone(crate::host_effects::os_effects().wall());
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
            let wall = Arc::clone(crate::host_effects::os_effects().wall());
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

pub struct NodeSettings {
    pub runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
    pub identity: NodeIdentity,
    /// The registers (`route/`, `name/`, `member/`, `due/`): `--registers`.
    pub registers: rtdb_cell::registers::Registers,
    /// The head registers of the cell's pools (SPEC r4 §5.2), through Logkeeper.
    pub logs: rtdb_cell::lifecycle::LifecycleLogs,
    pub heads: Arc<rtdb_adapter_server::heads::route::NodeHeads>,
    /// The certificate's renewal standing, from `rtdb_identity::Renewal::standing`.
    pub standing: watch::Receiver<Standing>,
    /// Also opens the pool's storage domain (`databases::writer_databases`), once the serving node exists: its writers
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
    /// The source runtime installed on this node's writers.
    pub sources: Arc<dyn SourceRuntime>,
    pub agent: AgentOptions,
    pub history_policy: rtdb_cell::records::HistoryPolicy,
}

/// A running node. Dropping it does not stop it; call `shutdown` (drain, then stop) or `kill`.
pub struct RunningNode {
    pub server: ServerHandle,
    pub agent: Arc<Agent>,
    pub lifecycle: Arc<PoolLifecycle>,
    pub peer_address: SocketAddr,
    pub client_address: SocketAddr,
    cancellation: CancellationToken,
    tasks: JoinSet<Result<()>>,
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
impl rtdb_adapter_server::AdapterIngress for PoolAdapter {
    fn pool(&self) -> &str { &self.pool }

    async fn reader(&self, name: &str, principal: &rtdb_auth::Principal) -> Result<Arc<dyn rtdb_session::AdapterAttachment>> {
        use rtdb_auth::SessionIdentity;
        let agent = self.agent()?;
        let db_id = agent.residency().admit_adapter_database(name, principal.user_id()).await?;
        Ok(Arc::new(rtdb_session::serving::Attachment::new(agent.residency().adapter_reader(db_id).await?, Arc::clone(&self.memory))))
    }

    async fn writer(
        &self, name: &str, principal: &rtdb_auth::Principal, origin: rtdb_adapter_server::RequestOrigin,
        purpose: rtdb_adapter_server::WriterPurpose,
    ) -> Result<rtdb_adapter_server::WriterTarget> {
        use rtdb_auth::SessionIdentity;
        let agent = self.agent()?;
        let db_id = agent.residency().admit_adapter_database(name, principal.user_id()).await?;
        use rtdb_adapter_server::{WriterPurpose, WriterTarget};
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

    async fn erase_preflight(
        &self, name: &str, principal: &rtdb_auth::Principal, request: &rtdb_tx::adapter_erase::EraseRows,
    ) -> Result<(rtdb_value::lineage::LineageDbId, Result<rtdb_adapter_server::ErasePreflight>)> {
        use rtdb_auth::SessionIdentity;
        let agent = self.agent()?;
        let db_id = agent.residency().admit_adapter_database(name, principal.user_id()).await?;
        Ok((db_id, agent.residency().preflight_erase(db_id, request).await))
    }

    async fn resident_reader(
        &self, database_id: uuid::Uuid, principal: &rtdb_auth::Principal,
    ) -> Result<rtdb_adapter_server::ResidentAttachment> {
        use rtdb_auth::{DatabaseAccess, SessionIdentity};
        use rtdb_cell::agent::residency::ResidentReader;
        let agent = self.agent()?;
        let resident = agent.residency().resident_adapter_reader(
            rtdb_value::lineage::LineageDbId(database_id),
            principal.user_id(),
            |name| principal.authorize_database(name, DatabaseAccess::Read).is_ok(),
        ).await?;
        Ok(match resident {
            ResidentReader::Local(handle) => rtdb_adapter_server::ResidentAttachment::Local(
                Arc::new(rtdb_session::serving::Attachment::new(handle, Arc::clone(&self.memory))),
            ),
            ResidentReader::NotResident { hint } => rtdb_adapter_server::ResidentAttachment::NotResident {
                node: hint.as_ref().map(|route| route.node.clone()),
                addr: hint.and_then(|route| route.addr),
            },
            ResidentReader::Gone(gone) => rtdb_adapter_server::ResidentAttachment::Gone(gone),
            ResidentReader::Unauthorized => rtdb_adapter_server::ResidentAttachment::Unauthorized,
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

pub async fn start_node(mut settings: NodeSettings) -> Result<RunningNode> {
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
    let lifecycle_acts = Arc::new(PoolActs::new(&settings.identity, settings.runtime_clock)?);
    let cell_lifecycle = Arc::new(CellLifecycle::new(
        settings.registers.clone(), rtdb_store::directory::Cell::new(settings.identity.scope().cell.to_string()),
        lifecycle_acts.clone(),
        LifecycleOptions { pool: Some(pool.clone()), history_policy: settings.history_policy,
            armed_by: settings.identity.node().to_string(), ..LifecycleOptions::default() },
        settings.runtime_clock,
    ));
    let lifecycle = Arc::new(PoolLifecycle::new(Arc::clone(&cell_lifecycle), pool.clone()));
    settings.configuration = settings.configuration.with_adapter_lifecycle(lifecycle.clone());
    settings.configuration = settings.configuration.with_adapter_handoff(Arc::new(rtdb_cell::handoff::HandToSuccessor::new(
        &settings.identity, Arc::clone(&membership), settings.runtime_clock,
    )?));
    let adapter = Arc::new(PoolAdapter { pool: pool.as_str().to_owned(), memory: Arc::clone(&settings.memory), agent: Default::default() });
    let placed = PlacedOptions { adapter_ingress: Some(adapter.clone()), ..Default::default() };
    let (server, driver) = Box::pin(ServerDriver::open_placed_application(
        settings.configuration, settings.allocation_limit_bytes, memory, placed, settings.runtime_clock,
    )).await?;
    let opened = async {
        let own_log = settings.logs.pools.of(&pool)?;
        let storage = domain_storage(&storage_configuration, &settings.identity.scope(), &settings.memory, server.disk_cache(), settings.runtime_clock).await?
            .with_reclaim_observer(server.metrics().clone());
        let domain = storage_configuration.domain_storage.as_ref().ok_or_else(||
            Anomaly::incorrect("rtdb.multi/domain-storage", "A node needs its pool's domain storage"))?;
        let due_keys = crate::resources::domain_due_signing_keys(
            domain, settings.identity.scope().cell.as_str(), pool.as_str(),
        ).await?;
        let effects = crate::host_effects::os_effects();
        let grants = rtdb_cell::grant_roots::GrantSource::new(settings.registers.shared().clone(), pool.clone());
        let roots = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), grants, due_keys);
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(settings.logs.head_feed.clone(), own_log.scope.pool.clone());
        settings.heads.attach_pool_watch(pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), roots.freshness());
        let control_dialer = rtdb_cell::peer::Dialer::new(settings.identity.clone(), Duration::from_secs(2), Arc::clone(crate::host_effects::os_effects().wall()))?;
        settings.heads.attach_remote_footprint_roots(rtdb_cell::grant_roots::RemoteFootprintRoots::new(
            settings.registers.clone(), control_dialer, settings.runtime_clock,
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
    let cancellation = CancellationToken::new();
    let mut tasks = JoinSet::new();
    {
        let cancellation = cancellation.clone();
        tasks.spawn(async move { roots.follow(rotations, cancellation).await; Ok(()) });
    }
    // The disk cache's lifetime orders this node in `rank`, and the zone's peers read its cache over mTLS.
    let mut agent_options = settings.agent;
    if let (Some(cache), Some(root)) = (server.disk_cache().cloned(), cache_root) {
        let lifetime = zone_peers::cache_lifetime(&root)?;
        agent_options.cache = Some(lifetime.hyphenated().to_string());
        if let Some(bind) = settings.peer_cache {
            let peer = PeerCache {
                clock: settings.runtime_clock,
                identity: &settings.identity, registers: settings.registers.clone(), membership: Some(Arc::clone(&membership)),
                zone: agent_options.zone.clone(), settings: &peer_cache_settings, cache, lifetime, memory: &settings.memory,
                bind, advertise_host: settings.advertise_host.as_deref(),
            };
            agent_options.peer_cache = join(peer, cancellation.clone(), &mut tasks).await?;
        }
    }
    let agent = Agent::new(AgentParts {
        clock: settings.runtime_clock,
        identity: settings.identity.clone(), registers: settings.registers.clone(),
        logs: settings.logs, databases, sources: settings.sources, attachments: Arc::new(server.node().clone()), addr, standing: settings.standing,
        retries: Some(cell_lifecycle),
        options: agent_options,
    })?;
    let _ = adapter.agent.set(Arc::downgrade(&agent));
    agent.bind_pool_acts(&lifecycle_acts);
    tasks.spawn(driver.run());
    { let agent = Arc::clone(&agent); let cancellation = cancellation.clone(); tasks.spawn(async move { agent.run(cancellation).await; Ok(()) }); }
    let front = Arc::new(Front { pool: pool.as_str().to_owned(), tls: settings.client_tls, pgwire, flight: flight.clone() });
    tasks.spawn(rtdb_edge::front::serve(client, front, cancellation.clone()));
    let heads = Arc::clone(&settings.heads);
    let roots_rotated = Arc::new(move |version| heads.roots_rotated(version));
    let handler = Arc::new(NodeHandler { node: Arc::clone(&agent) as Arc<dyn NodeActs>, flight, roots_rotated, membership });
    tasks.spawn(rtdb_cell::peer::serve(peer, settings.identity, Arc::clone(crate::host_effects::os_effects().wall()), handler, cancellation.clone()));
    Ok(RunningNode { server, agent, lifecycle, peer_address, client_address, cancellation, tasks })
}

impl RunningNode {
    /// `SIGTERM` (OD-SP12): drain within the stop timeout, then stop. Databases still held by then fail over when another node seals them.
    pub async fn shutdown(mut self) -> Result<()> {
        let _ = tokio::time::timeout(DRAIN_WITHIN, self.agent.mover().drain()).await;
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
    pub clock: &'static dyn rtdb_budget::runtime::HostClock,
    pub cell: rtdb_store::directory::Cell,
    pub registers: rtdb_cell::registers::Registers,
    pub membership_client: MembershipClient,
    /// The client listeners: pgwire, and Flight SQL when the cell serves it. The edge treats them alike.
    pub listeners: Vec<TcpListener>,
    pub options: IngressOptions,
}

/// Runs the edge until cancelled. It splices client TLS and learns pool membership from authenticated servers.
pub async fn run_ingress(settings: IngressSettings, cancellation: CancellationToken) -> Result<()> {
    let router = CellRouter::new(settings.registers.clone(), settings.cell, settings.options.route_ttl, None, settings.clock);
    let membership = Arc::clone(router.membership());
    let ingress = Ingress::new(router, settings.options)?;
    let mut served = JoinSet::new();
    for listener in settings.listeners {
        served.spawn(rtdb_edge::ingress::serve(listener, Arc::clone(&ingress), cancellation.clone()));
    }
    let refresh = cancellation.child_token();
    let wall = Arc::clone(crate::host_effects::os_effects().wall());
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
    pub clock: &'static dyn rtdb_budget::runtime::HostClock,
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
        let wall = Arc::clone(crate::host_effects::os_effects().wall());
        let cancellation = cancellation.clone();
        tasks.spawn(async move {
            rtdb_cell::membership::run_pool(&reader, &registers, &client, &pool, &id, wall.as_ref(), cancellation).await;
            Ok(())
        });
        membership
    };
    let peers = zone_peers::RosterPeers::new(membership, pool, peer.zone, peer.clock);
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
