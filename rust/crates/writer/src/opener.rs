//! The writer's opener of one storage domain's databases (SPEC §5.7–§5.9, Pass E "Construction").
//!
//! The units an opener is given are rooted at `data/<domain>/`. Every object key under them already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.
//! The domain's collection and erase passes are the cell's; an opener reaches them only through [`DomainReclaim`].

use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks;
use rtdb_log::{PoolLog, segment_log::SegmentLog};
use rtdb_maintenance::jobs::SuccessorSource;
use rtdb_store::register::{Cell, Db, RegisterStore};
use rtdb_typed::reservation::ChargingLimits;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_keys::{KeyService, StorageDomain, database_keys::DatabaseKeys}, rtdb_unit_store::crypt::lineage_secrets};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::pipeline::WriterCore;
use crate::reclaim::DomainReclaim;
use crate::{WriterOptions, WriterHandle};

/// What every database an opener opens shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DatabaseSettings {
    pub limits: rtdb_fold_persisted::catalog::Limits,
    pub fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
    pub flush_max_age: Duration,
    /// The catalog page cache shared by the domain's opens on this node.
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    /// Each database's `WriterOptions::erase_backlog`; [`crate::DEFAULT_ERASE_BACKLOG`] unless a deployment names one.
    pub erase_backlog: usize,
    /// Each database's `WriterOptions::erase_ledger_bytes`; [`crate::DEFAULT_ERASE_LEDGER_BYTES`] unless a deployment
    /// names one.
    pub erase_ledger_bytes: u64,
    pub hold_lease: std::time::Duration,
    /// Each database's `WriterOptions::adapter_receipt_retention`; [`crate::DEFAULT_ADAPTER_RECEIPT_RETENTION`] unless a
    /// deployment names one.
    pub adapter_receipt_retention: Duration,
    /// Each database's `WriterOptions::legal_erasure_bound`: `domainStorage.legalErasureBound`.
    pub legal_erasure_bound: Duration,
    /// Each database's `WriterOptions::erase_inflight`.
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
}

impl DatabaseSettings {
    /// A placed node's settings: its effects, memory, lineage secrets, erase bounds, with the engine's sizes.
    pub fn placed(
        monotonic: Arc<dyn rtdb_effects::Monotonic>, wall: Arc<dyn rtdb_effects::WallClock>,
        memory: Arc<rtdb_budget::memory::MemoryBudget>, lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
        erase_inflight: rtdb_fold_core::erasure::EraseInflight, legal_erasure_bound: Duration,
    ) -> Self {
        Self {
            monotonic,
            wall,
            limits: rtdb_fold_persisted::catalog::Limits { unpublished_bytes: 256 << 20, l0_files_per_table: 16 },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 64 << 20,
            memory,
            buffer_bytes: 256 << 20,
            lineage_secrets,
            erase_backlog: crate::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: crate::DEFAULT_ERASE_LEDGER_BYTES,
            hold_lease: rtdb_unit_store::crypt::lineage::hold_fence::HOLD_LEASE,
            adapter_receipt_retention: crate::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound,
            erase_inflight,
        }
    }
}

/// Narrow port for reading a database's monotone keeper-witnessed census read fence
/// (`ControlFamily::CensusFence`, owned by `rtdb-cell`).
#[async_trait::async_trait]
pub trait CensusFenceReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>>;
}

/// Reads the absolute stock policy assigned by the cell's control authority to one database.
#[async_trait::async_trait]
pub trait ReservationLimitsReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<ChargingLimits>>;
}

#[derive(Clone)]
pub enum ReservationPolicy {
    Fixed(Option<ChargingLimits>),
    Controlled(Arc<dyn ReservationLimitsReader>),
}

/// Resolves the pool of an owner database, including one left in a preceding home pool.
#[async_trait::async_trait]
pub trait OwnerPoolResolver: Send + Sync {
    async fn owner_pool(&self, db: Db, owner: Uuid) -> Result<PoolLog>;

    /// Records the node’s pool as the initial address before the first head is created.
    async fn bind_owner_birth(&self, db: Db, owner: Uuid) -> Result<PoolLog>;

    /// The authenticated pool in which this node can install a writer.
    fn seat_pool(&self) -> PoolLog;
}

/// A standalone database's owners all use its one pool.
#[async_trait::async_trait]
impl OwnerPoolResolver for PoolLog {
    async fn owner_pool(&self, _db: Db, _owner: Uuid) -> Result<PoolLog> { Ok(self.clone()) }

    async fn bind_owner_birth(&self, _db: Db, _owner: Uuid) -> Result<PoolLog> { Ok(self.clone()) }

    fn seat_pool(&self) -> PoolLog { self.clone() }
}

/// The pool's ports a database's writer reports through and reads from; a test opener may leave any of them out.
#[derive(Clone, Default)]
pub struct PoolPorts {
    pub head_extension: Option<&'static dyn rtdb_fold_persisted::HeadExtension>,
    pub frame_facts: Option<&'static dyn rtdb_history::frame_facts::FrameFacts>,
    pub record_facts: Option<&'static dyn rtdb_format::log_record::RecordFacts>,
    pub database_runtimes: crate::runtime::DatabaseRuntimes,
    /// The writer's sole upward call to report its whole `DueSet` and arm row deadlines (Pass C T16, Amendment 7).
    pub due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// Where each database's writer advances its masking mark, which its descendants read in place of its ledgers;
    /// without it they list the ledgers on every read.
    pub masking_marks: Option<MaskingMarks>,
    /// The census read fence the writers honour.
    pub census_fence_reader: Option<Arc<dyn CensusFenceReader>>,
    /// Control's live reservation charging limits, read when the writer admits a new grant.
    pub reservation_limits: Option<Arc<dyn ReservationLimitsReader>>,
    /// Where the writers stage Amendment 7 row-deadline index pages.
    pub row_deadline_store: Option<RegisterStore>,
    /// The cell authority used by rare, home-ordered tenure fence writes.
    pub fence_registers: Option<Arc<dyn crate::FenceRegisters>>,
    pub principal_revocations: Option<Arc<dyn crate::PrincipalRevocationReader>>,
    /// Where hosted owner databases live after a pool move.
    pub owner_pools: Option<Arc<dyn OwnerPoolResolver>>,
    /// The shard runtime the opener's writers start when a database runs more than one shard (SHARD-v2 §2): the node's, which
    /// carries its name, its peer front, its seat journal and the pool's live nodes. A test opener may leave it out, and its
    /// databases run one shard.
    pub plane: Option<Arc<dyn crate::pipeline::plane::Plane>>,
}

/// What an opener is built from: each field is the assembly's.
pub struct OpenerParts {
    pub domain: StorageDomain,
    /// The domain's units as stored, read through the node's disk cache when it has one.
    pub units: UnitStore,
    /// Holds each database's token keys.
    pub keys: Arc<dyn KeyService>,
    pub settings: DatabaseSettings,
    /// The domain's roots, which a node shares with the `RootFetch` it verifies history proofs with.
    pub parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    /// The node's reclaim incident counters.
    pub incidents: Arc<dyn rtdb_observe::IncidentSink>,
    /// The domain's collection and erase passes, and the successors its erase jobs recorded.
    pub reclaim: Arc<dyn DomainReclaim>,
    pub ports: PoolPorts,
}

/// Passive: opens the databases of one storage domain, as writers, readers and sealed readers, each over the domain's
/// units confined to its fork family.
#[derive(Clone)]
pub struct DatabaseOpener {
    domain: StorageDomain,
    units: UnitStore,
    /// The domain's units across every fork family, unconfined.
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    settings: DatabaseSettings,
    staging_stock_bytes: u64,
    reservation_limits: Option<rtdb_typed::reservation::ChargingLimits>,
    buffers: Arc<BufferPool>,
    page_cache: Arc<rtdb_fold_persisted::catalog::PageCache>,
    parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    reclaim: Arc<dyn DomainReclaim>,
    ports: PoolPorts,
}

impl DatabaseOpener {
    pub fn database_runtimes(&self) -> &crate::runtime::DatabaseRuntimes {
        &self.ports.database_runtimes
    }

    pub async fn runtime(&self, stream: Arc<WriterHandle>) -> Result<crate::runtime::RuntimeBundle> {
        let base = crate::runtime::BaseCapabilities::authenticated(stream).await?;
        self.ports.database_runtimes.open(base)
    }

    pub fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.ports.frame_facts.unwrap_or(&rtdb_history::frame_facts::AlignedFacts)
    }

    pub fn new(parts: OpenerParts) -> Self {
        let OpenerParts { domain, units, keys, settings, parent_roots, incidents, reclaim, ports } = parts;
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), settings.buffer_bytes, Arc::clone(&settings.monotonic)));
        let page_cache = crate::page_cache(settings.cache_bytes, &settings.memory);
        attach_root_objects(&parent_roots, Arc::clone(&store));
        Self { domain, units, store, keys, settings, staging_stock_bytes: 64 << 20, reservation_limits: None, buffers, page_cache, parent_roots, incidents, reclaim, ports }
    }

    /// Sets the durable staging stock of every database opened by this deployment.
    pub fn with_staging_stock(mut self, bytes: u64) -> Self {
        self.staging_stock_bytes = bytes;
        self
    }

    /// Sets the holder and tier stocks and attempt lease for each single-log database opened with this policy.
    pub fn with_reservation_limits(mut self, limits: rtdb_typed::reservation::ChargingLimits) -> Self {
        self.reservation_limits = Some(limits);
        self
    }

    /// The same opener, whose databases opened from here on take the settings `configure` leaves.
    pub fn reconfigured(&self, configure: impl FnOnce(&mut DatabaseSettings)) -> Self {
        let mut settings = self.settings.clone();
        configure(&mut settings);
        Self { settings, ..self.clone() }
    }

    /// The same opener, whose databases opened from here on use the pool ports `configure` leaves.
    pub fn reattached(&self, configure: impl FnOnce(&mut PoolPorts)) -> Self {
        let mut ports = self.ports.clone();
        configure(&mut ports);
        Self { ports, ..self.clone() }
    }

    pub fn head_codec(&self) -> &'static dyn rtdb_fold_persisted::HeadExtension {
        self.ports.head_extension.unwrap_or(&rtdb_fold_persisted::BaseHead)
    }

    pub fn read_schemas(&self) -> Result<rtdb_history::admission::SchemaInventory> {
        self.head_codec().inventory()
    }

    pub fn incidents(&self) -> &Arc<dyn rtdb_observe::IncidentSink> {
        &self.incidents
    }

    /// The domain's roots, as Logkeeper's `RootFetch` reads them: from the domain's units, and those its databases
    /// remembered.
    pub fn parent_roots(&self) -> Arc<rtdb_fold_persisted::durable_roots::ParentRoots> {
        Arc::clone(&self.parent_roots)
    }

    /// The domain's buffer pool, which reads every fork family's units, for collection, GC and the control plane's root
    /// objects; a database reads through its own pool, confined to its fork family, on the same budget.
    pub fn buffers(&self) -> Arc<BufferPool> {
        Arc::clone(&self.buffers)
    }

    /// A buffer pool of `bytes` over the domain's units that shares no cached page with [`Self::buffers`], for a
    /// reader that has to see each object as it is stored now.
    pub fn unshared_buffers(&self, bytes: usize) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), bytes, Arc::clone(&self.settings.monotonic)))
    }

    pub fn domain(&self) -> StorageDomain {
        self.domain.clone()
    }

    /// `domainStorage.legalErasureBound` as configured for this deployment: the bound every erase and every database
    /// drop this node admits is stamped with.
    pub fn legal_erasure_bound(&self) -> Duration {
        self.settings.legal_erasure_bound
    }

    pub fn domain_name(&self) -> &str {
        self.domain.as_str()
    }

    pub fn store(&self) -> &Arc<UnitStore> {
        &self.store
    }

    /// Reads the skew allowance in force and any larger allowance a member's lineage used.
    pub async fn member_read_skew(&self, member: Uuid) -> Result<Option<Duration>> {
        use rtdb_fold_persisted::ledger::retirement;
        use rtdb_unit_store::crypt::lineage;

        let mut skew = self.reclaim.erase_retirement_windows().map(|windows| windows.skew);
        let mut seen = std::collections::BTreeSet::from([member]);
        let mut ancestors = Vec::new();
        let mut next = lineage::lineage(&self.store, member).await?.parent();
        while let Some(ancestor) = next {
            if !seen.insert(ancestor) {
                return Err(Anomaly::from_code(rtdb_unit_store::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
            }
            ancestors.push(ancestor);
            next = lineage::lineage(&self.store, ancestor).await?.parent();
        }
        for issuer in rtdb_maintenance::jobs::lineage_chain(&self.store, member, ancestors).await? {
            if let Some((_, windows)) = retirement::frontier_with_windows(&self.store, self.domain.as_str(), issuer).await? {
                skew = Some(skew.map_or(windows.skew_ceil, |skew| skew.max(windows.skew_ceil)));
            }
        }
        Ok(skew)
    }

    pub fn keys(&self) -> &Arc<dyn KeyService> {
        &self.keys
    }

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn page_cache(&self) -> &Arc<rtdb_fold_persisted::catalog::PageCache> {
        &self.page_cache
    }

    pub fn settings(&self) -> &DatabaseSettings {
        &self.settings
    }

    pub fn masking_marks(&self) -> Option<&MaskingMarks> {
        self.ports.masking_marks.as_ref()
    }

    /// The key every iid of `db_id` is derived under, from its lineage secret.
    /// Where `db_id`'s family keeps its seal archives (R79 §3.2): the store, the domain and the family's units, confined as
    /// [`Self::open`] confines a writer's. A node that runs an owner of `db_id` away from its home feeds the owner's archive
    /// through it.
    pub async fn archive_source(&self, db_id: Uuid) -> Result<crate::cut_evidence::ArchiveSource> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        Ok(crate::cut_evidence::ArchiveSource {
            store: Arc::clone(&self.store), domain: self.domain.as_str().to_owned(),
            units: UnitStore::confined_to(self.units.clone(), rtdb_keys::names::LineageId(founder.into_bytes())),
        })
    }

    pub async fn lineage_keys(&self, db_id: Uuid) -> Result<rtdb_keys::lineage::LineageKeys> {
        rtdb_keys::lineage::LineageKeys::of(&*self.settings.lineage_secrets.of(*db_id.as_bytes())).await
    }

    /// The key `db_id`'s catalog top pages are named under, from its lineage secret.
    pub async fn object_names(&self, db_id: Uuid) -> Result<rtdb_keys::lineage::ObjectNameKey> {
        Ok(self.lineage_keys(db_id).await?.object_names().clone())
    }

    /// The log record keys of the domain's databases, over its units and keyrings.
    pub fn record_keys(&self) -> crate::DomainRecordKeys {
        crate::DomainRecordKeys::new(Arc::clone(&self.store), Arc::clone(self.units.keys()), Arc::clone(&self.incidents))
    }

    async fn open(&self, db_id: Uuid) -> Result<WriterCore> {
        rtdb_fold_persisted::ledger::retirement::check_erase_retirement(self.reclaim.retires_erase_ledger())?;
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let options = WriterOptions {
            head_extension: self.ports.head_extension,
            database: db_id,
            monotonic: Arc::clone(&self.settings.monotonic),
            wall: Arc::clone(&self.settings.wall),
            limits: self.settings.limits,
            staging_stock_bytes: self.staging_stock_bytes,
            reservation_policy: match &self.ports.reservation_limits {
                Some(reader) => ReservationPolicy::Controlled(Arc::clone(reader)),
                None => ReservationPolicy::Fixed(self.reservation_limits),
            },
            fold_meta_limits: self.settings.fold_meta_limits,
            flush_max_age: self.settings.flush_max_age,
            memory: Arc::clone(&self.settings.memory),
            buffer_budget: Arc::clone(self.buffers.budget()),
            units: self.units.clone().confined_to(rtdb_keys::names::LineageId(founder.into_bytes())),
            domain: self.domain.as_str().to_owned(),
            due_reporter: self.ports.due_reporter.clone(),
            page_cache: Arc::clone(&self.page_cache),
            successors: Arc::clone(&self.reclaim) as Arc<dyn SuccessorSource>,
            masking_marks: self.ports.masking_marks.clone(),
            census_fence_reader: self.ports.census_fence_reader.clone(),
            row_deadline_store: self.ports.row_deadline_store.clone(),
            fence_registers: self.ports.fence_registers.clone(),
            principal_revocations: self.ports.principal_revocations.clone(),
            owner_pools: self.ports.owner_pools.clone(),
            incidents: Arc::clone(&self.incidents),
            parent_roots: Arc::clone(&self.parent_roots),
            domain_objects: Arc::clone(&self.store),
            record_keys: self.record_keys(),
            reclaim: Arc::new(self.clone()),
            lineage_keys: self.lineage_keys(db_id).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, rtdb_fold_persisted::catalog::database_id(db_id)),
            erase_backlog: self.settings.erase_backlog,
            erase_ledger_bytes: self.settings.erase_ledger_bytes,
            hold_lease: self.settings.hold_lease,
            adapter_receipt_retention: self.settings.adapter_receipt_retention,
            legal_erasure_bound: self.settings.legal_erasure_bound,
            erase_inflight: self.settings.erase_inflight,
            shards: std::num::NonZeroU32::MIN,
            database_runtimes: self.ports.database_runtimes.clone(),
            plane: self.ports.plane.clone().unwrap_or_else(|| Arc::new(crate::pipeline::plane::NoPlane)),
        };
        let protection = options.record_keys.protection(db_id, founder);
        let db_log = SegmentLog::new(db_id).with_frame_facts(self.frame_facts())
            .with_record_facts(self.ports.record_facts.unwrap_or(&rtdb_format::log_record::AlignedRecordFacts));
        WriterCore::open(options, db_log, protection)
    }

    /// A database of `db_id` that writes once [`WriterHandle::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the writer capability in `Won` is the only way it appends.
    pub async fn writer_database(&self, db_id: Uuid) -> Result<WriterHandle> {
        self.writer_state(db_id).await.map(WriterHandle::new)
    }

    pub(crate) async fn writer_state(&self, db_id: Uuid) -> Result<WriterCore> {
        let database = self.open(db_id).await?;
        database.create_keys().await?;
        Ok(database)
    }

    #[cfg(feature = "test-support")]
    pub async fn fixture_writer(&self, db_id: Uuid) -> Result<WriterCore> {
        self.writer_state(db_id).await
    }

    /// The record protection `db_id`'s frames are sealed under, which the databases of its shards are sealed under as well.
    pub async fn record_protection(&self, db_id: Uuid) -> Result<crate::record_protection::LogRecordProtection> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        Ok(self.record_keys().protection(db_id, founder))
    }

    /// The durable census fence reader an independently seated owner uses before appending.
    pub fn census_fence_reader(&self) -> Option<&Arc<dyn CensusFenceReader>> { self.ports.census_fence_reader.as_ref() }

    /// Where the writers stage row-deadline index pages.
    pub fn row_deadline_store(&self) -> Option<&RegisterStore> { self.ports.row_deadline_store.as_ref() }

    /// The hosted resolver remote owner construction uses.
    pub fn owner_pool_resolver(&self) -> Option<&Arc<dyn OwnerPoolResolver>> { self.ports.owner_pools.as_ref() }

    /// The writer's upward call to report its due set.
    pub fn due_reporter(&self) -> Option<&Arc<dyn crate::due::DueReporter>> { self.ports.due_reporter.as_ref() }

    /// A reader of `db_id` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no segment to read from.
    pub async fn reader_database(&self, db_id: Uuid) -> Result<WriterHandle> {
        self.reader_state(db_id).await.map(WriterHandle::new)
    }

    pub async fn reader_state(&self, db_id: Uuid) -> Result<WriterCore> {
        self.open(db_id).await
    }

    /// Opens a database for reads from the supplied head, with an optional retained root for replay.
    pub async fn reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &UnitStore, opening: Option<rtdb_fold_persisted::durable_roots::ColdRoot>,
    ) -> Result<WriterHandle> {
        self.reader_state_at_head(log, head, root_store, opening).await.map(WriterHandle::new)
    }

    pub(crate) async fn reader_state_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &UnitStore, opening: Option<rtdb_fold_persisted::durable_roots::ColdRoot>,
    ) -> Result<WriterCore> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, root_store, opening, crate::pipeline::seat::ReadHead::Latest).await?;
        Ok(database)
    }

    #[cfg(feature = "test-support")]
    pub async fn fixture_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &UnitStore, opening: Option<rtdb_fold_persisted::durable_roots::ColdRoot>,
    ) -> Result<WriterCore> {
        self.reader_state_at_head(log, head, root_store, opening).await
    }

    /// Opens a read-only database at a head register's cut, including the fenced prefix of an awake head.
    pub async fn recorded_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterHandle> {
        self.recorded_reader_state_at_head(log, head).await.map(WriterHandle::new)
    }

    pub(crate) async fn recorded_reader_state_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterCore> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, self.store.as_ref(), None, crate::pipeline::seat::ReadHead::Recorded).await?;
        Ok(database)
    }

    /// Opens a read-only database at a checked terminal `Head::End` with a retained root, refreshing all lineage
    /// erase and custody revocation masks before returning.
    pub async fn sealed_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterHandle> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_sealed_reader(log, head).await?;
        Ok(WriterHandle::new(database))
    }

    /// Replays an ended member's checked final prefix into a read-only attachment.
    pub async fn ended_member_reader(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterHandle> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_ended_member_reader(log, head, self.store.as_ref()).await?;
        Ok(WriterHandle::new(database))
    }

    /// Whether `db_id` is disposed: a tombstone under `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        rtdb_unit_store::reclaim_ledger::CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await
    }

    /// The newest root object of `db` in this domain's units: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<rtdb_fold_persisted::durable_roots::ColdImage>> {
        rtdb_fold_persisted::durable_roots::newest_object(self.store.as_ref(), db).await
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`rtdb_unit_store::crypt::lineage::loss_links`].
    #[cfg(test)]
    pub(crate) async fn loss_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<rtdb_unit_store::crypt::lineage::LossLinks> {
        rtdb_unit_store::crypt::lineage::loss_links(self.store.as_ref(), seeds).await
    }
}

/// Each database the opener opens asks the domain's [`DomainReclaim`] through this port, passing the opener, through
/// which collection reads a parked database's floor.
#[async_trait::async_trait]
impl crate::reclaim::WriterReclaim for DatabaseOpener {
    fn erase_retirement_windows(&self) -> Option<rtdb_fold_persisted::ledger::retirement::Windows> {
        self.reclaim.erase_retirement_windows()
    }

    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.reclaim.collect(self, log, head).await
    }

    async fn collect_with_shard_evidence(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        evidence: &[crate::reclaim::ShardEvidence],
    ) -> Result<()> {
        self.reclaim.collect_with_shard_evidence(self, log, head, evidence).await
    }

    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        self.reclaim.run_erasures(self, time, issuer).await
    }

    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_fold_persisted::catalog::ErasureBehind> {
        self.reclaim.erasure_behind(database)
    }

    async fn dispose_ended(
        &self, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<crate::reclaim::DisposalProgress> {
        self.reclaim.dispose_ended(self, pool, ended).await
    }

    async fn repurge_inherited(&self, time: &rtdb_log::KeeperTime, inherited: &crate::reclaim::InheritedRoot) -> Result<()> {
        self.reclaim.repurge_inherited(self, time, inherited).await
    }
}

fn attach_root_objects(roots: &rtdb_fold_persisted::durable_roots::ParentRoots, store: Arc<UnitStore>) {
    roots.read_objects(Arc::clone(&store));
    roots.set_sync_fallback_if_absent(Arc::new(move |parent, digest| {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let (store, db, digest) = (Arc::clone(&store), parent.clone(), *digest);
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new().name("rtdb-root-fetch".into()).spawn(move || {
            let _ = sent.send(runtime.block_on(rtdb_fold_persisted::durable_roots::fetch_from_store(store.as_ref(), &db, &digest)));
        }).ok()?;
        match received.recv_timeout(rtdb_fold_persisted::durable_roots::STORE_BOUND) {
            Ok(rtdb_fold_persisted::durable_roots::RootFetchOutcome::Found(root)) => Some(root),
            _ => None,
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::test_support::{Cell as TestCell, DATABASE};
    use rtdb_fold_persisted::{
        catalog::{Successors, roots::FollowedSuccessors},
        ledger::retirement::{EnabledRetirement, Windows},
    };

    struct Retiring(EnabledRetirement);

    impl SuccessorSource for Retiring {
        fn followed_successors(&self, _: Arc<UnitStore>, _: UnitStore, _: Uuid) -> Arc<dyn FollowedSuccessors> {
            unreachable!()
        }

        fn successors_through(&self, _: Arc<UnitStore>, _: UnitStore, _: Uuid, _: &[Uuid]) -> Arc<dyn Successors> {
            unreachable!()
        }
    }

    #[async_trait::async_trait]
    impl DomainReclaim for Retiring {
        fn erase_retirement_windows(&self) -> Option<Windows> {
            Some(self.0.windows())
        }

        async fn collect(
            &self, _: &DatabaseOpener, _: &rtdb_log::DatabaseLog,
            _: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        ) -> Result<()> {
            unreachable!()
        }

        async fn run_erasures(&self, _: &DatabaseOpener, _: &rtdb_log::KeeperTime, _: Uuid) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn database_open_admits_authorized_erase_retirement() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let mut opener = cell.storage;
        let windows = Windows {
            witness: Duration::from_secs(30), decision: Duration::from_secs(5), skew: Duration::from_secs(1),
        };
        let producers = ["typed.family-subject-scan", "typed.unit-binding-adoption"].into_iter().map(str::to_owned).collect();
        opener.reclaim = Arc::new(Retiring(EnabledRetirement::authorize(windows, &producers).unwrap()));

        let reader = opener.reader_database(DATABASE).await.unwrap();
        assert_eq!(reader.database_id(), DATABASE.into_bytes());
        let writer = opener.writer_database(DATABASE).await.unwrap();
        assert_eq!(writer.database_id(), DATABASE.into_bytes());
    }
}
