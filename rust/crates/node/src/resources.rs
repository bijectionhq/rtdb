use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use futures::{FutureExt, future::BoxFuture};
use prost_types::Any;
use rtdb_format::{database::proto::{DatabaseConfig, database_config}, keys::{CURRENT_STORAGE_VERSION, StorageRoot}};
use rtdb_storage::{AppleSync, IoRegion, LocalStore, MemoryStore, ObjectKey, ObjectStore, log::{AppendTimestampSource, IntakeLog, LocalLog, LocalLogDriver, LocalLogOptions, Log, LogOffset, MemoryLog, ReadOnlyLocalLog, ReadOnlyLocalLogOptions}};
use rtdb_storage::disk_cache::DiskCache;
use rtdb_types::{Anomaly, Result, SourcePosition, StorageEpoch, StorageVersion, Timestamp};
use tokio_util::sync::CancellationToken;

pub type ResourceDriver = BoxFuture<'static, Result<()>>;
pub type TransactionClock = dyn Fn() -> Result<Timestamp> + Send + Sync;

#[async_trait]
pub trait ReplicaReadIndex: Send + Sync {
    fn deployment(&self) -> Option<uuid::Uuid> { None }
    fn requires_anchored_catalog(&self) -> bool { false }

    /// Bounds writes completed before the call on the replica log opened with this capability.
    async fn confirm(&self) -> Result<rtdb_storage::log::LogOffset>;

    /// Keeps the protected source basis alive until the database applies it.
    async fn protect(&self, _applied: rtdb_storage::log::LogOffset) -> Result<ProtectedReadIndex> {
        Ok(ProtectedReadIndex {
            offset: self.confirm().await?,
            wait: std::time::Duration::from_millis(20),
            retention: None,
            certified_read: None,
        })
    }
}

pub struct ProtectedReadIndex {
    pub offset: rtdb_storage::log::LogOffset,
    pub wait: std::time::Duration,
    pub retention: Option<Arc<dyn Send + Sync>>,
    pub certified_read: Option<Arc<rtdb_types::residence_trace::CertifiedRead>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogAccess { ReadOnly, SourceWriter, ReadWrite }
impl LogAccess {
    pub fn source_read_only(self) -> bool { self == Self::ReadOnly }
    pub fn replica_read_only(self) -> bool { self != Self::ReadWrite }
}

pub struct OpenedLogs {
    pub source: Arc<dyn Log>,
    pub replica: Arc<dyn Log>,
    pub source_epoch: StorageEpoch,
    pub replica_epoch: StorageEpoch,
    pub placed_transfer: Option<rtdb_types::PlacedTransfer>,
    pub replica_read_index: Option<Box<dyn ReplicaReadIndex>>,
    pub await_authority: crate::AwaitAuthority,
    pub drivers: Vec<ResourceDriver>,
}

pub struct DatabaseResources {
    pub logs: OpenedLogs,
    pub store: Arc<dyn ObjectStore>,
    pub storage_epoch: StorageEpoch,
    pub storage_version: StorageVersion,
    /// The database closes admission and joins this region after its workers stop during teardown.
    pub io: Arc<IoRegion>,
}

pub struct DatabaseStorage {
    pub store: Arc<dyn ObjectStore>,
    /// An installed ordered journal serves this storage; original custody release is refused on it.
    pub installed_journal: bool,
    pub checkpoint_metadata: Option<Arc<dyn Send + Sync>>,
    pub fragment_storage: Option<Arc<str>>,
    pub storage_epoch: StorageEpoch,
    pub storage_version: StorageVersion,
    /// The caller drains this region if later database assembly fails.
    pub io: Arc<IoRegion>,
}

#[async_trait]
pub trait LogFactory: Send + Sync {
    /// Opens distinct source and replica logs without spawning their drivers.
    /// Returned drivers finish all admitted appends when `cancellation` is cancelled.
    async fn open(&self, configuration: &Any, access: LogAccess, cancellation: CancellationToken) -> Result<OpenedLogs>;

    async fn open_for_default_erasure(&self, _configuration: &Any, _access: LogAccess, _cancellation: CancellationToken,
        _owner: uuid::Uuid, _topics: Option<[uuid::Uuid; 2]>,
    ) -> Result<OpenedLogs> {
        Err(Anomaly::unsupported("rtdb/default-erasure-history", "The log provider cannot reopen the original Default erasure history"))
    }
}

pub struct OpenedRecoveryStore {
    pub store: Arc<dyn ObjectStore>,
    /// An installed ordered journal serves this storage; original custody release is refused on it.
    pub installed_journal: bool,
    /// Held through disk-cache and provider I/O for checkpoint discovery and load.
    pub checkpoint_metadata: Option<Arc<dyn Send + Sync>>,
    /// Identity of the actual opened storage for delegated scans.
    pub fragment_storage: Option<Arc<str>>,
    pub publication_sealing: Option<rtdb_storage::sealing::PublicationSealing>,
}

#[async_trait]
pub trait RemoteStorageFactory: Send + Sync {
    fn table_history(&self, _configuration: &Any) -> Result<Option<Arc<dyn rtdb_maintenance::TableHistorySource>>> { Ok(None) }

    /// The returned store is scoped to `storage_root`, under the provider's configured prefix.
    /// Retained provider operations belong to the supplied database region, including after caller cancellation.
    async fn open(&self, configuration: &Any, storage_root: &ObjectKey, io: Arc<IoRegion>) -> Result<Arc<dyn ObjectStore>>;
    /// Opens the store and chooses checkpoint discovery under the provider's admission rules.
    async fn open_for_recovery(&self, configuration: &Any, storage_root: &ObjectKey, io: Arc<IoRegion>) -> Result<OpenedRecoveryStore> {
        let store = self.open(configuration, storage_root, io).await?;
        Ok(OpenedRecoveryStore { store, installed_journal: false, checkpoint_metadata: None, fragment_storage: None, publication_sealing: None })
    }
    /// These provider configurations use the Classic installation's key authority.
    fn uses_classic_custody(&self) -> bool { false }

    /// A remote store normally uses a disk cache. An isolated read-only
    /// factory may opt out to avoid retaining an extra physical copy.
    fn use_disk_cache(&self) -> bool { true }
    /// Wraps the ordinary disk view admitted by `open_for_recovery`.
    async fn wrap_stores(&self, _configuration: &Any, cached: Arc<dyn ObjectStore>, _publication_sealing: Option<rtdb_storage::sealing::PublicationSealing>) -> Result<Arc<dyn ObjectStore>> {
        Ok(cached)
    }
    /// Identifies the raw objects returned by `open` before `wrap_stores`.
    /// Two configurations may share an identity when a matching immutable key has the same bytes in both.
    fn cache_identity<'a>(&self, configuration: &'a Any) -> Result<Cow<'a, [u8]>> {
        Ok(Cow::Borrowed(&configuration.value))
    }
}

#[cfg(feature = "multi")]
pub enum DeploymentTransfer {
    Restore {
        ticket: Vec<u8>,
    },
    Fork {
        pin: uuid::Uuid,
        basis: rtdb_types::rtdb_v1::Basis,
        retain_until: Option<rtdb_types::Timestamp>,
    },
    /// Private host operation for a source with an installed custody authority.
    ManagedFork {
        pin: uuid::Uuid,
        basis: rtdb_types::rtdb_v1::Basis,
    },
}

#[async_trait]
pub trait ResourceFactory: Send + Sync {
    fn apple_sync(&self) -> AppleSync { AppleSync::Full }
    /// Provisions or recovers an ordered registration before the node attaches it.
    async fn provision_managed_database(&self, _name: &str, _expected: Option<uuid::Uuid>) -> Result<(DatabaseConfig, uuid::Uuid)> {
        Err(Anomaly::unsupported("rtdb/deployment-catalog", "The runtime has no ordered deployment catalog"))
    }

    /// Routes an exact export to the current deployment writer.
    #[cfg(feature = "multi")]
    async fn export_managed_database(
        &self, _name: &str, _pin: uuid::Uuid, _basis: rtdb_types::rtdb_v1::Basis,
        _until: Option<rtdb_types::Timestamp>, _cancellation: &CancellationToken,
    ) -> Result<Vec<u8>> {
        Err(Anomaly::unsupported("rtdb/deployment-export", "The runtime has no managed checkpoint export authority"))
    }

    /// Installs an exact checkpoint before making its destination available for attachment.
    #[cfg(feature = "multi")]
    async fn transfer_managed_database(
        &self, _source: &str, _destination: &str, _transfer: DeploymentTransfer,
        _cancellation: &CancellationToken,
    ) -> Result<(DatabaseConfig, rtdb_types::rtdb_v1::Basis)> {
        Err(Anomaly::unsupported("rtdb/deployment-restore", "The runtime has no managed checkpoint transfer authority"))
    }

    #[cfg(feature = "multi")]
    async fn check_managed_checkpoint_read(
        &self, _name: &str, _incarnation: [u8; 16], _read: crate::ManagedCheckpointRead<'_>,
        _cancellation: &CancellationToken,
    ) -> Result<()> {
        Err(Anomaly::unsupported("rtdb/managed-checkpoint-read", "The runtime has no managed checkpoint read authority"))
    }

    /// Returns the authenticated erasure evidence and the latest time of confirmed unreadability.
    async fn erase_managed_database(&self, _name: &str) -> Result<(Vec<u8>, rtdb_types::Timestamp)> {
        Err(Anomaly::unsupported("rtdb/deployment-erasure", "The runtime has no deployment erasure authority"))
    }

    fn serving_driver(&self, _name: &str, _configuration: &DatabaseConfig, _cancellation: &CancellationToken)
        -> Result<Option<Arc<dyn crate::serving::ServingDriver>>> { Ok(None) }
    fn native_serving_authority(&self, _name: &str, _configuration: &DatabaseConfig)
        -> Result<Option<crate::serving::NativeServingAuthority>> { Ok(None) }
    /// Holds the default `xtdb` database's checkpoint generation.
    fn native_checkpoint_keys(&self) -> Option<Arc<dyn rtdb_crypt::KeyService>> { None }
    fn journal_native_sql(&self) -> bool { false }
    fn table_history(&self, _configuration: &DatabaseConfig) -> Result<Option<Arc<dyn rtdb_maintenance::TableHistorySource>>> { Ok(None) }
    /// Holds each database's token keys. Without one, only an in-memory database issues tokens, under a volatile key service.
    fn key_service(&self) -> Option<Arc<dyn rtdb_crypt::KeyService>> { None }
    /// The key home of every database's lineage secret, which the database derives its iids from when it opens.
    /// Wrappers around another resource factory must forward this call.
    fn lineage_secrets(&self) -> Result<Arc<dyn rtdb_types::LineageSecrets>> { Err(lineage_secrets_unconfigured()) }

    fn validate(&self, name: &str, configuration: &DatabaseConfig) -> Result<()>;
    /// Opens a fresh database storage region without opening logs; partial failures drain that region.
    /// The region's operations also belong to this factory's node region, which retains them after caller cancellation.
    async fn open_storage(&self, name: &str, configuration: &DatabaseConfig) -> Result<DatabaseStorage>;
    /// Opens unstarted log owners within the caller's opened storage region.
    /// Storage must come from this factory's `open_storage` for the same name and configuration.
    /// An error drops partial log owners; the caller must then drain the storage region.
    async fn open_logs(&self, name: &str, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken, storage: &DatabaseStorage) -> Result<OpenedLogs>;
    /// Opens logs for native logical history, binding the replica journal's identity where supported.
    /// A read-only attachment observes lineage from the header. Storage and driver obligations follow [`Self::open_logs`].
    async fn open_logs_with_replica_lineage(&self, name: &str, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken,
        storage: &DatabaseStorage,
    ) -> Result<OpenedLogs> {
        self.open_logs(name, configuration, access, log_cancellation, storage).await
    }
    /// No driver may run before this returns; an error releases partial owners and drains their admitted I/O.
    /// This convenience operation opens storage and logs without recovering persisted database state between them.
    async fn open(&self, name: &str, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken) -> Result<DatabaseResources> {
        let storage = self.open_storage(name, configuration).await?;
        let logs = match self.open_logs(name, configuration, access, log_cancellation, &storage).await {
            Ok(logs) => logs,
            Err(error) => { storage.io.close_and_wait().await; return Err(error); }
        };
        Ok(DatabaseResources { logs, store: storage.store, storage_epoch: storage.storage_epoch, storage_version: storage.storage_version, io: storage.io })
    }
    /// The node calls this after its database workers join, or after an ordinary open failure.
    /// Closes this node's resource region and joins work retained beyond a cancelled I/O caller.
    /// Wrappers around another resource factory must forward this call.
    async fn close(&self) -> Result<()> { Ok(()) }
}

type NativeServingAuthorities = BTreeMap<String, crate::serving::NativeServingAuthority>;

fn lineage_secrets_unconfigured() -> Anomaly {
    Anomaly::unsupported("rtdb/lineage-secrets-unconfigured", "The runtime has no key home for its databases' lineage secrets")
}

/// Passive: the native node's lineage secrets, each database the founder of its own fork family.
#[cfg(feature = "multi")]
struct NativeLineageSecrets(rtdb_db::KeyHomeLineageSecrets);

#[cfg(feature = "multi")]
impl rtdb_types::LineageSecrets for NativeLineageSecrets {
    fn of(&self, database: [u8; 16]) -> Arc<dyn rtdb_types::LineageSecret> {
        Arc::new(NativeLineageSecret { families: self.0.clone(), database: uuid::Uuid::from_bytes(database) })
    }
}

#[cfg(feature = "multi")]
struct NativeLineageSecret {
    families: rtdb_db::KeyHomeLineageSecrets,
    database: uuid::Uuid,
}

#[cfg(feature = "multi")]
impl rtdb_types::LineageSecret for NativeLineageSecret {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async move {
            self.families.found(self.database).await?;
            let secret = rtdb_types::LineageSecrets::of(&self.families, *self.database.as_bytes());
            secret.lineage_secret().await
        })
    }
}

pub struct NativeResources {
    pub maximum_log_message_bytes: usize,
    pub log_queue_capacity: usize,
    pub read_only_log: ReadOnlyLocalLogOptions,
    log_factories: BTreeMap<String, Arc<dyn LogFactory>>,
    storage_factories: BTreeMap<String, Arc<dyn RemoteStorageFactory>>,
    disk_cache: Option<Arc<DiskCache>>,
    pub(crate) classic_vault: Option<rtdb_storage::sealing::ClassicKeyVault>,
    key_service: Option<Arc<dyn rtdb_crypt::KeyService>>,
    lineage_secrets: Option<Arc<dyn rtdb_types::LineageSecrets>>,
    native_checkpoint_keys: Option<Arc<dyn rtdb_crypt::KeyService>>,
    local_checkpoint_vault: Option<PathBuf>,
    kafka_checkpoint_vault: Option<PathBuf>,
    io: Arc<IoRegion>,
    /// Shared by every local log this node opens, which it takes to sit on one drive.
    memory_transaction_clock: Option<Arc<TransactionClock>>,
    local_log_clock: Arc<TransactionClock>,
    local_log_uses_clock_for_non_transactions: bool,
    apple_sync: AppleSync,
    checkpoint_segments: bool,
    single_journal: bool,
    serving_authorities: NativeServingAuthorities,
}

impl Default for NativeResources {
    fn default() -> Self {
        Self { maximum_log_message_bytes: 64 * 1024 * 1024, log_queue_capacity: 64, read_only_log: ReadOnlyLocalLogOptions::default(),
            log_factories: BTreeMap::new(), storage_factories: BTreeMap::new(), disk_cache: None, classic_vault: None, key_service: None, lineage_secrets: None, native_checkpoint_keys: None, local_checkpoint_vault: None, kafka_checkpoint_vault: None, io: IoRegion::new(),
            memory_transaction_clock: None, local_log_clock: Arc::new(|| Ok(crate::Clock::now(&crate::SystemClock))), local_log_uses_clock_for_non_transactions: false,
            apple_sync: AppleSync::Full, checkpoint_segments: false, single_journal: false,
            serving_authorities: BTreeMap::new() }
    }
}

impl NativeResources {
    pub fn with_apple_sync(mut self, apple_sync: AppleSync) -> Self { self.apple_sync = apple_sync; self }
    /// Publishes Classic Local checkpoints as segment files.
    pub fn with_checkpoint_segments(mut self, enabled: bool) -> Self { self.checkpoint_segments = enabled; self }
    pub fn uses_checkpoint_segments(&self) -> bool { self.checkpoint_segments }

    /// Opens local history initialized with one durable replica journal and volatile intake.
    pub fn with_single_journal(mut self) -> Self {
        self.single_journal = true;
        self
    }
    pub fn uses_single_journal(&self) -> bool { self.single_journal }
    pub fn with_disk_cache(mut self, cache: Arc<DiskCache>) -> Self { self.disk_cache = Some(cache); self }
    pub fn disk_cache(&self) -> Option<&Arc<DiskCache>> { self.disk_cache.as_ref() }
    pub fn with_key_service(mut self, keys: Arc<dyn rtdb_crypt::KeyService>) -> Self {
        self.key_service = Some(keys);
        self
    }
    pub fn with_lineage_secrets(mut self, secrets: Arc<dyn rtdb_types::LineageSecrets>) -> Self {
        self.lineage_secrets = Some(secrets);
        self
    }
    /// Derives each database's lineage secret from `families`' key home. A native database has no birth root, so it
    /// founds its own fork family the first time its secret is asked for.
    #[cfg(feature = "multi")]
    pub fn with_key_home(self, families: rtdb_db::KeyHomeLineageSecrets) -> Self {
        self.with_lineage_secrets(Arc::new(NativeLineageSecrets(families)))
    }
    pub fn with_native_checkpoint_keys(mut self, keys: Arc<dyn rtdb_crypt::KeyService>) -> Self {
        self.native_checkpoint_keys = Some(keys);
        self.local_checkpoint_vault = None;
        self.kafka_checkpoint_vault = None;
        self
    }
    /// `vault` is the directory a sealed residence enrolls beside its payload and journal; the keys live in `keys`.
    pub fn with_default_erasure_checkpoint_keys(
        mut self, keys: Arc<dyn rtdb_crypt::KeyService>, vault: PathBuf, local: bool, kafka: bool,
    ) -> Self {
        self.local_checkpoint_vault = local.then(|| vault.clone());
        self.kafka_checkpoint_vault = kafka.then_some(vault);
        self.native_checkpoint_keys = Some(keys);
        self
    }
    /// Installs the same durable database incarnation and claim authority on each replica.
    pub fn with_native_serving_authority(mut self, database: impl Into<String>, authority: crate::serving::NativeServingAuthority) -> Self {
        self.serving_authorities.insert(database.into(), authority);
        self
    }
    pub fn with_classic_key_vault(mut self, vault: rtdb_storage::sealing::ClassicKeyVault) -> Self {
        self.classic_vault = Some(vault);
        self
    }

    /// Samples this clock for each transaction appended to an in-memory or local source log.
    /// Calls into a shared clock can originate from different databases concurrently.
    pub fn with_log_clock(mut self, clock: Arc<TransactionClock>) -> Self {
        self.memory_transaction_clock = Some(Arc::clone(&clock));
        self.local_log_clock = clock;
        self
    }
    pub fn with_local_log_clock(mut self, clock: Arc<dyn crate::Clock>, use_for_non_transactions: bool) -> Self {
        self.local_log_clock = Arc::new(move || Ok(clock.now()));
        self.local_log_uses_clock_for_non_transactions = use_for_non_transactions;
        self
    }
    pub fn register_log(mut self, protobuf_type: impl Into<String>, factory: Arc<dyn LogFactory>) -> Result<Self> {
        let name = protobuf_type.into();
        if self.log_factories.insert(name, factory).is_some() { return Err(invalid("A log factory is already registered for this protobuf type")); }
        Ok(self)
    }
    pub fn register_storage(mut self, protobuf_type: impl Into<String>, factory: Arc<dyn RemoteStorageFactory>) -> Result<Self> {
        let name = protobuf_type.into();
        if self.storage_factories.insert(name, factory).is_some() { return Err(invalid("A storage factory is already registered for this protobuf type")); }
        Ok(self)
    }
    fn local_log(&self, path: PathBuf, source: bool, read_only: bool, io: Arc<IoRegion>, bind_lineage: bool)
        -> Result<(Arc<dyn Log>, Option<LocalLogDriver>)> {
        let keys = self.classic_vault.as_ref().map(|vault| vault.log_keys(&path, !read_only, Arc::clone(&io))).transpose()?;
        if read_only {
            let log = match keys {
                Some(keys) => ReadOnlyLocalLog::open_with_key_slots(path, self.read_only_log.clone(), io, keys)?,
                None => ReadOnlyLocalLog::open_in(path, self.read_only_log.clone(), io)?,
            };
            return Ok((log, None));
        }
        let timestamps = Arc::new(NativeLogTimestamps { clock: Arc::clone(&self.local_log_clock), source, use_for_non_transactions: self.local_log_uses_clock_for_non_transactions });
        let options = LocalLogOptions { maximum_message_bytes: self.maximum_log_message_bytes, queue_capacity: self.log_queue_capacity };
        let (log, driver) = if bind_lineage {
            LocalLog::open_replica_with_sync(path, options, timestamps, io, keys, self.apple_sync)?
        } else if !source && keys.is_none() {
            LocalLog::open_classic_replica_with_sync(path, options, timestamps, io, self.apple_sync)?
        } else {
            LocalLog::open_with_key_slots_and_sync(path, options, timestamps, io, keys, self.apple_sync)?
        };
        Ok((log, Some(driver)))
    }
}

struct NativeLogTimestamps { clock: Arc<TransactionClock>, source: bool, use_for_non_transactions: bool }
impl AppendTimestampSource for NativeLogTimestamps {
    fn timestamp(&self, payload: &[u8], _: rtdb_types::Timestamp) -> rtdb_storage::Result<rtdb_types::Timestamp> {
        use crate::Clock;
        let transaction = self.source && is_source_transaction(payload)?;
        if transaction || self.use_for_non_transactions {
            (self.clock)().map_err(|error| rtdb_storage::Error::Task(error.to_string()))
        } else {
            Ok(crate::SystemClock.now())
        }
    }
}

struct MemoryLogTransactionTimestamps(Arc<TransactionClock>);
impl AppendTimestampSource for MemoryLogTransactionTimestamps {
    fn timestamp(&self, payload: &[u8], supplied: Timestamp) -> rtdb_storage::Result<Timestamp> {
        if is_source_transaction(payload)? {
            (self.0)().map_err(|error| rtdb_storage::Error::Task(error.to_string()))
        } else {
            Ok(supplied)
        }
    }
}

fn is_source_transaction(payload: &[u8]) -> rtdb_storage::Result<bool> {
    rtdb_format::envelope::SourceMessage::is_transaction_encoded(payload)
        .map_err(|error| rtdb_storage::Error::Task(error.to_string()))
}

fn type_name(configuration: &Any) -> Result<&str> {
    configuration.type_url.rsplit('/').next().filter(|name| !name.is_empty()).ok_or_else(|| invalid("Backend configuration has no protobuf type"))
}

pub(crate) fn validate_database_shape(name: &str, configuration: &DatabaseConfig) -> Result<()> {
    let partitions = configuration.partitions.unwrap_or(0).max(1);
    if partitions > 1 {
        return Err(Anomaly::incorrect("xtdb/multi-partition-not-yet-enabled", format!("multi-partition external-source databases are not yet enabled (config declared partitions={partitions})"))
            .with_context("db-name", name.into()).with_context("partitions", partitions.into()));
    }
    Ok(())
}

#[async_trait]
impl ResourceFactory for NativeResources {
    fn apple_sync(&self) -> AppleSync { self.apple_sync }
    fn key_service(&self) -> Option<Arc<dyn rtdb_crypt::KeyService>> { self.key_service.clone() }
    fn lineage_secrets(&self) -> Result<Arc<dyn rtdb_types::LineageSecrets>> {
        self.lineage_secrets.clone().ok_or_else(lineage_secrets_unconfigured)
    }

    fn native_checkpoint_keys(&self) -> Option<Arc<dyn rtdb_crypt::KeyService>> { self.native_checkpoint_keys.clone() }

    fn native_serving_authority(&self, name: &str, _configuration: &DatabaseConfig)
        -> Result<Option<crate::serving::NativeServingAuthority>> {
        Ok(self.serving_authorities.get(name).cloned())
    }

    fn table_history(&self, configuration: &DatabaseConfig) -> Result<Option<Arc<dyn rtdb_maintenance::TableHistorySource>>> {
        let Some(database_config::Storage::RemoteStorage(storage)) = &configuration.storage else { return Ok(None); };
        let configuration = storage.object_store.as_ref().ok_or_else(|| invalid("Remote storage has no provider configuration"))?;
        let factory = self.storage_factories.get(type_name(configuration)?).ok_or_else(|| invalid("Native storage factory is unavailable"))?;
        factory.table_history(configuration)
    }

    async fn close(&self) -> Result<()> { if let Some(cache) = &self.disk_cache { cache.close_and_wait().await; } self.io.close_and_wait().await; Ok(()) }
    fn validate(&self, name: &str, configuration: &DatabaseConfig) -> Result<()> {
        validate_database_shape(name, configuration)?;
        if self.single_journal && (self.classic_vault.is_some() || configuration.external_source.is_some()
            || !matches!(&configuration.log, Some(database_config::Log::LocalLog(_)))
            || !matches!(&configuration.storage, Some(database_config::Storage::LocalStorage(_))))
        {
            return Err(invalid("A single local journal requires local storage and native transaction intake"));
        }
        if self.maximum_log_message_bytes == 0 || self.maximum_log_message_bytes > i32::MAX as usize || self.log_queue_capacity == 0 { return Err(invalid("Invalid local log message or queue capacity")); }
        match &configuration.log {
            Some(database_config::Log::InMemoryLog(log)) => { SourcePosition::from_epoch_offset(StorageEpoch(log.epoch.unwrap_or(0)), -1)?; }
            Some(database_config::Log::LocalLog(log)) => {
                SourcePosition::from_epoch_offset(StorageEpoch(log.epoch.unwrap_or(0)), -1)?;
                if log.path.as_deref().is_none_or(str::is_empty) { return Err(invalid("Local log has no path")); }
            }
            Some(database_config::Log::OtherLog(log)) => {
                if !self.log_factories.contains_key(type_name(log)?) { return Err(invalid(format!("No native log factory is registered for {}", log.type_url))); }
            }
            None => (),
        }
        let epoch = match &configuration.storage {
            Some(database_config::Storage::InMemoryStorage(storage)) => storage.epoch.unwrap_or(0),
            Some(database_config::Storage::LocalStorage(storage)) => {
                if storage.path.as_deref().is_none_or(str::is_empty) { return Err(invalid("Local storage has no path")); }
                storage.epoch.unwrap_or(0)
            }
            Some(database_config::Storage::RemoteStorage(storage)) => {
                if self.disk_cache.is_none() { return Err(invalid("Remote storage requires a disk cache")); }
                let store = storage.object_store.as_ref().ok_or_else(|| invalid("Remote storage has no provider configuration"))?;
                if !self.storage_factories.contains_key(type_name(store)?) { return Err(invalid(format!("No native storage factory is registered for {}", store.type_url))); }
                storage.epoch.unwrap_or(0)
            }
            None => 0,
        };
        StorageRoot::new(CURRENT_STORAGE_VERSION, StorageEpoch(epoch))?;
        Ok(())
    }

    async fn open_storage(&self, name: &str, configuration: &DatabaseConfig) -> Result<DatabaseStorage> {
        self.validate(name, configuration)?;
        let local_erasure_vault = self.local_checkpoint_vault.as_deref().filter(|_| {
            name == "xtdb" && self.classic_vault.is_some() && configuration.external_source.is_none()
        });
        let kafka = match &configuration.log {
            Some(database_config::Log::OtherLog(log)) if type_name(log)? == "xtdb.kafka.proto.KafkaLogConfig" => Some(log),
            _ => None,
        };
        let kafka_erasure_vault = self.kafka_checkpoint_vault.as_deref().filter(|_| {
            name == "xtdb" && kafka.is_some() && self.classic_vault.is_some() && configuration.external_source.is_none()
        });
        let residence = match (&configuration.storage, &configuration.log) {
            (Some(database_config::Storage::LocalStorage(storage)), log)
                if configuration.mode.unwrap_or(0) != 1 || kafka.is_some()
                    || matches!(log, Some(database_config::Log::LocalLog(_))) && local_erasure_vault.is_some() =>
            {
                let path = PathBuf::from(storage.path.as_deref().ok_or_else(|| invalid("Local storage has no path"))?);
                let exclusive = kafka_erasure_vault.is_some()
                    || local_erasure_vault.is_some() && matches!(log, Some(database_config::Log::LocalLog(_)));
                let apple_sync = self.apple_sync;
                Some(Arc::new(self.io.run_blocking(move || {
                    std::fs::create_dir_all(&path).map_err(|error| rtdb_storage::Error::Task(error.to_string()))?;
                    rtdb_storage::sealing::open_local_residence(&path, exclusive, apple_sync)
                }).await?) as Arc<dyn Send + Sync>)
            }
            _ => None,
        };
        let io = self.io.child_holding(residence);
        let opened = async {
            let epoch = match &configuration.storage {
                Some(database_config::Storage::InMemoryStorage(storage)) => storage.epoch,
                Some(database_config::Storage::LocalStorage(storage)) => storage.epoch,
                Some(database_config::Storage::RemoteStorage(storage)) => storage.epoch,
                None => None,
            }.unwrap_or(0);
            let storage_epoch = StorageEpoch(epoch);
            let root = ObjectKey::new(StorageRoot::new(CURRENT_STORAGE_VERSION, storage_epoch)?.key())?;
            let allow_enrollment = configuration.mode.unwrap_or(0) != 1;
            let mut checkpoint_metadata = None;
            let mut fragment_storage = None;
            let mut installed_journal = false;
            let store: Arc<dyn ObjectStore> = match &configuration.storage {
                None | Some(database_config::Storage::InMemoryStorage(_)) => Arc::new(MemoryStore::default()),
                Some(database_config::Storage::LocalStorage(storage)) => {
                    let payload = PathBuf::from(storage.path.as_deref().ok_or_else(|| invalid("Local storage has no path"))?);
                    let store = LocalStore::open_in(payload.join(root.as_str()), Arc::clone(&io))?.with_apple_sync(self.apple_sync)
                        .with_checkpoint_segments(self.checkpoint_segments);
                    let kafka_erasure_epoch = if let (Some(_), Some(log)) = (kafka_erasure_vault, kafka) {
                        Some(kafka_log_epoch(log)?)
                    } else { None };
                    let store = if let Some(database_config::Log::LocalLog(log)) = &configuration.log {
                        store.with_catalog_ledger(StorageEpoch(log.epoch.unwrap_or_default()))
                    } else { store };
                    if let Some(vault) = &self.classic_vault {
                        vault.require_separate_path(&payload)?;
                        let residence = match (local_erasure_vault, kafka_erasure_vault, &configuration.log) {
                            (Some(checkpoint), _, Some(database_config::Log::LocalLog(log))) if epoch == 0 => {
                                let journal = PathBuf::from(log.path.as_deref().ok_or_else(|| invalid("Local log has no path"))?);
                                std::fs::create_dir_all(&journal).map_err(|error| rtdb_storage::Error::Task(error.to_string()))?;
                                vault.require_separate_path(&journal)?;
                                Some(rtdb_storage::sealing::LocalErasureResidence::open(
                                    store.root(), &journal, checkpoint, log.epoch.unwrap_or_default(),
                                )?)
                            }
                            (_, Some(checkpoint), _) if epoch == 0 => {
                                Some(rtdb_storage::sealing::LocalErasureResidence::open_kafka(
                                    store.root(), checkpoint, kafka_erasure_epoch.ok_or_else(|| invalid("Kafka erasure has no topic epoch"))?,
                                )?)
                            }
                            _ => None,
                        };
                        let keys = vault.local_units(&store, Arc::clone(&io), allow_enrollment, residence).await?;
                        let store = match kafka_erasure_epoch {
                            Some(epoch) if keys.has_erasure_custody() => store.with_catalog_ledger(StorageEpoch(epoch)),
                            _ => store,
                        };
                        Arc::new(rtdb_storage::sealing::ClassicKeyVault::wrap(Arc::new(store), keys)?)
                    } else {
                        rtdb_storage::sealing::ClassicKeyVault::require_unenrolled(&store).await?;
                        Arc::new(store)
                    }
                }
                Some(database_config::Storage::RemoteStorage(storage)) => {
                    let configuration = storage.object_store.as_ref().ok_or_else(|| invalid("Remote storage has no provider configuration"))?;
                    let factory = self.storage_factories.get(type_name(configuration)?).ok_or_else(|| invalid("Native storage factory is unavailable"))?;
                    let opened = factory.open_for_recovery(configuration, &root, Arc::clone(&io)).await?;
                    let remote = opened.store;
                    let classic_keys = match &self.classic_vault {
                        Some(vault) if factory.uses_classic_custody() => {
                            Some(vault.units(remote.as_ref(), Arc::clone(&io), allow_enrollment).await?)
                        }
                        None if factory.uses_classic_custody() => {
                            rtdb_storage::sealing::ClassicKeyVault::require_unenrolled(remote.as_ref()).await?;
                            None
                        }
                        _ => None,
                    };
                    installed_journal = opened.installed_journal;
                    checkpoint_metadata = opened.checkpoint_metadata;
                    fragment_storage = opened.fragment_storage;
                    let storage = if factory.use_disk_cache() && remote.permits_shared_read_cache() {
                        let cache = self.disk_cache.as_ref().ok_or_else(|| invalid("Remote storage requires a disk cache"))?;
                        let namespace = cache_namespace(&configuration.type_url, &factory.cache_identity(configuration)?, storage_epoch)?;
                        cache.scope_in(namespace, remote, Arc::clone(&io))?
                    } else {
                        remote
                    };
                    let ordinary = factory.wrap_stores(configuration, storage, opened.publication_sealing).await?;
                    match classic_keys {
                        Some(keys) => Arc::new(rtdb_storage::sealing::ClassicKeyVault::wrap(ordinary, keys)?),
                        None => ordinary,
                    }
                }
            };
            Ok(DatabaseStorage { store, installed_journal, checkpoint_metadata, fragment_storage, storage_epoch, storage_version: CURRENT_STORAGE_VERSION, io: Arc::clone(&io) })
        }.await;
        if opened.is_err() { io.close_and_wait().await; }
        opened
    }

    async fn open_logs(&self, _: &str, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken, storage: &DatabaseStorage) -> Result<OpenedLogs> {
        self.open_selected_logs(configuration, access, log_cancellation, storage, false).await
    }

    async fn open_logs_with_replica_lineage(&self, _: &str, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken,
        storage: &DatabaseStorage,
    ) -> Result<OpenedLogs> {
        self.open_selected_logs(configuration, access, log_cancellation, storage, true).await
    }
}

impl NativeResources {
    async fn open_selected_logs(&self, configuration: &DatabaseConfig, access: LogAccess, log_cancellation: CancellationToken,
        storage: &DatabaseStorage, bind_lineage: bool,
    ) -> Result<OpenedLogs> {
        let io = &storage.io;
        match &configuration.log {
            None | Some(database_config::Log::InMemoryLog(_)) => {
                let epoch = match &configuration.log { Some(database_config::Log::InMemoryLog(log)) => log.epoch.unwrap_or(0), _ => 0 };
                let source = match &self.memory_transaction_clock {
                    Some(clock) => MemoryLog::with_timestamp_source(self.maximum_log_message_bytes, Arc::new(MemoryLogTransactionTimestamps(Arc::clone(clock)))),
                    None => MemoryLog::new(self.maximum_log_message_bytes),
                };
                Ok(OpenedLogs { source: Arc::new(source), replica: Arc::new(MemoryLog::new(self.maximum_log_message_bytes)),
                    source_epoch: StorageEpoch(epoch), replica_epoch: StorageEpoch(epoch), replica_read_index: None,
                    placed_transfer: None, await_authority: crate::AwaitAuthority::SourcePosition, drivers: Vec::new() })
            }
            Some(database_config::Log::LocalLog(log)) => {
                let path = PathBuf::from(log.path.as_deref().ok_or_else(|| invalid("Local log has no path"))?);
                let epoch = StorageEpoch(log.epoch.unwrap_or(0));
                let run = |driver: LocalLogDriver| -> ResourceDriver {
                    let cancellation = log_cancellation.clone();
                    async move { driver.run(cancellation).await.map_err(Into::into) }.boxed()
                };
                if self.single_journal {
                    if access == LogAccess::SourceWriter {
                        return Err(invalid("A single local journal requires the local replica writer for submissions"));
                    }
                    let (replica, replica_driver) = self.local_log(
                        path.join("REPLICA_LOG"), false, access.replica_read_only(), Arc::clone(io), true,
                    )?;
                    // Each consumed source position needs a replica frame, whose byte offset advances by more than one.
                    // New intake therefore starts above all durable source positions without scanning the replica.
                    let start = replica.latest()?.0.checked_add(1).ok_or_else(|| invalid("The local journal has no remaining source positions"))?;
                    SourcePosition::from_epoch_offset(epoch, start)?;
                    let source = Arc::new(IntakeLog::for_local_replica(self.maximum_log_message_bytes, LogOffset(start)));
                    let replica_driver = replica_driver.map(run);
                    let trimming = {
                        let source = Arc::clone(&source);
                        async move {
                            loop {
                                tokio::select! {
                                    _ = log_cancellation.cancelled() => return Ok(()),
                                    _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => source.trim(),
                                }
                            }
                        }.boxed()
                    };
                    return Ok(OpenedLogs {
                        source, replica, source_epoch: epoch, replica_epoch: epoch, replica_read_index: None,
                        placed_transfer: None, await_authority: crate::AwaitAuthority::SourcePosition,
                        drivers: replica_driver.into_iter().chain([trimming]).collect(),
                    });
                }
                let (source, mut source_driver) = self.local_log(path.join("LOG"), true, access.source_read_only(), Arc::clone(io), storage.store.local_erasure_custody().is_some())?;
                let (replica, mut replica_driver) = self.local_log(path.join("REPLICA_LOG"), false, access.replica_read_only(), Arc::clone(io), bind_lineage)?;
                if let (Some(source), Some(replica)) = (&mut source_driver, &mut replica_driver) {
                    source.coordinate_full_sync(replica);
                }
                Ok(OpenedLogs { source, replica, source_epoch: epoch, replica_epoch: epoch, replica_read_index: None, placed_transfer: None, await_authority: crate::AwaitAuthority::SourcePosition,
                    drivers: source_driver.into_iter().chain(replica_driver).map(run).collect() })
            }
            Some(database_config::Log::OtherLog(log)) => {
                let factory = self.log_factories.get(type_name(log)?).ok_or_else(|| invalid("Native log factory is unavailable"))?;
                if let Some(custody) = storage.store.local_erasure_custody()
                    && let Some(owner) = custody.kafka_owner()
                {
                    let custody = Arc::clone(custody);
                    let topics = io.run_blocking(move || custody.bound_kafka_topics()).await?;
                    factory.open_for_default_erasure(log, access, log_cancellation, owner, topics).await
                } else {
                    factory.open(log, access, log_cancellation).await
                }
            }
        }
    }
}

#[cfg(feature = "kafka")]
fn kafka_log_epoch(configuration: &Any) -> Result<i32> {
    use prost::Message;
    let wire = rtdb_format::generated::xtdb::kafka::proto::KafkaLogConfig::decode(configuration.value.as_slice()).map_err(|error| invalid(error.to_string()))?;
    Ok(rtdb_kafka::KafkaLogConfig::from_proto(&wire).epoch)
}

#[cfg(not(feature = "kafka"))]
fn kafka_log_epoch(_: &Any) -> Result<i32> {
    Err(invalid("Default Kafka erasure requires the native Kafka provider"))
}

/// Cached objects belong to the store they came from, so the namespace is the store's identity, never the database's name.
/// A name re-attached to a different bucket, prefix or storage epoch must not be served the previous store's objects.
fn cache_namespace(provider_type: &str, store_identity: &[u8], epoch: StorageEpoch) -> Result<ObjectKey> {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in [provider_type.as_bytes(), store_identity, &epoch.0.to_be_bytes()] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    let digest: String = hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect();
    ObjectKey::new(format!("~rtdb-store-{digest}/0")).map_err(Into::into)
}

#[cfg(test)]
mod cache_namespace_tests {
    use super::*;

    #[test]
    fn the_cache_namespace_follows_the_store_not_the_database_name() {
        let key = |identity: &[u8], epoch| cache_namespace("type.googleapis.com/xtdb.aws.proto.S3ObjectStoreConfig", identity, StorageEpoch(epoch)).unwrap();
        assert_eq!(key(b"bucket-a", 0), key(b"bucket-a", 0));
        assert_ne!(key(b"bucket-a", 0), key(b"bucket-b", 0), "another bucket or prefix");
        assert_ne!(key(b"bucket-a", 0), key(b"bucket-a", 1), "another storage epoch");
    }
}

#[cfg(test)]
#[tokio::test]
async fn native_search_lineage_follows_the_journal_after_its_directory_moves() -> Result<()> {
    let files = tempfile::tempdir().unwrap();
    let original = files.path().join("original");
    let moved = files.path().join("moved");
    let native = NativeResources::default();
    let config = |path: &std::path::Path| DatabaseConfig {
        log: Some(database_config::Log::LocalLog(rtdb_format::database::proto::LocalLog {
            path: Some(path.to_str().unwrap().into()), epoch: None,
        })),
        ..Default::default()
    };
    let original_config = config(&original);
    let storage = native.open_storage("xtdb", &original_config).await?;
    let open = || native.open_logs_with_replica_lineage("xtdb", &original_config, LogAccess::ReadWrite, CancellationToken::new(), &storage);
    let journal = open().await?;
    let lineage = journal.replica.journal_lineage().unwrap();
    assert_eq!(journal.source.journal_lineage(), None);
    drop(journal);
    std::fs::rename(&original, &moved).unwrap();

    let moved_config = config(&moved);
    let moved_storage = native.open_storage("xtdb", &moved_config).await?;
    let moved_journal = native.open_logs("xtdb", &moved_config, LogAccess::ReadOnly, CancellationToken::new(), &moved_storage).await?;
    let new_journal = open().await?;
    assert_eq!(moved_journal.replica.journal_lineage(), Some(lineage));
    assert_ne!(new_journal.replica.journal_lineage().unwrap(), lineage);
    drop((moved_journal, new_journal));
    moved_storage.io.close_and_wait().await;
    storage.io.close_and_wait().await;
    native.close().await
}

#[cfg(test)]
#[tokio::test]
async fn single_local_journal_reopens_intake_after_its_committed_prefix() -> Result<()> {
    use bytes::Bytes;
    use rtdb_format::database::proto::{LocalLog as LocalLogConfig, LocalStorage};

    let files = tempfile::tempdir().unwrap();
    let logs = files.path().join("journal");
    let native = NativeResources::default().with_single_journal();
    let config = DatabaseConfig {
        log: Some(database_config::Log::LocalLog(LocalLogConfig {
            path: Some(logs.to_str().unwrap().to_owned()), epoch: Some(0),
        })),
        storage: Some(database_config::Storage::LocalStorage(LocalStorage {
            path: Some(files.path().join("objects").to_str().unwrap().to_owned()), epoch: Some(0),
        })),
        ..Default::default()
    };
    let storage = native.open_storage("xtdb", &config).await?;
    let stop = CancellationToken::new();
    let mut opened = native.open_logs("xtdb", &config, LogAccess::ReadWrite, stop.clone(), &storage).await?;
    let drivers = std::mem::take(&mut opened.drivers).into_iter().map(tokio::spawn).collect::<Vec<_>>();
    let original_source = opened.source.enqueue(Bytes::from_static(b"request"), Timestamp(0)).await?.durable().await?;
    opened.replica.enqueue(Bytes::from_static(b"term"), Timestamp(0)).await?.durable().await?;
    let terminal = opened.replica.enqueue(Bytes::from_static(b"decision"), Timestamp(0)).await?.durable().await?;
    let lineage = opened.replica.journal_lineage();
    assert_eq!(original_source.offset, LogOffset(0));
    assert_eq!(opened.source.latest()?, LogOffset(0));
    assert!(lineage.is_some());
    stop.cancel();
    for driver in drivers {
        driver.await.unwrap()?;
    }
    drop(opened);

    let reopened = native.open_logs("xtdb", &config, LogAccess::ReadWrite, CancellationToken::new(), &storage).await?;
    assert!(!logs.join("LOG").exists());
    assert_eq!(reopened.replica.journal_lineage(), lineage);
    assert_eq!(reopened.source.latest()?, LogOffset(-1));
    reopened.source.record_applied(original_source.offset);
    assert_eq!(reopened.source.latest()?, original_source.offset);
    let next = reopened.source.enqueue(Bytes::from_static(b"next"), Timestamp(0)).await?.durable().await?;
    assert_eq!(next.offset, LogOffset(terminal.offset.0 + 1));
    assert!(next.offset > original_source.offset);
    drop(reopened);
    storage.io.close_and_wait().await;
    native.close().await
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("xtdb.db-catalog/invalid-db-config", message) }
