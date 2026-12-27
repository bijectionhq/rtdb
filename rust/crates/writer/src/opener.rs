//! The writer's opener of one storage domain's databases (SPEC §5.7–§5.9, Pass E "Construction").
//!
//! The units an opener is given are rooted at `data/<domain>/`. Every object key under them already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.
//! The domain's collection and erase passes are the cell's; an opener reaches them only through [`DomainReclaim`].

use std::{sync::Arc, time::Duration};

use rtdb_erase_ledger::erase_ledger::MaskingMarks;
use rtdb_log::{PoolLog, segment_log::SegmentLog};
use rtdb_fold_persisted::{catalog::roots::SuccessorSource, domain_reclaim::{DisposalProgress, DomainFloor, DomainReclaim, PassResources}};
use rtdb_unit_store::cache::BufferPool;
use rtdb_keys::{KeyService, database_keys::DatabaseKeys};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_lineage::birth_records;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opener_step;

use rtdb_writer_retention::parked_floor::{ParkedFloor, ParkedFloorParts};
use crate::pipeline::{WriterCore, seat::TerminalRead};
use crate::{WriterOptions, WriterHandle};
pub use crate::policy::{CensusFenceReader, ReservationLimitsReader, ReservationPolicy};

/// What every database an opener opens shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DatabaseSettings {
    pub limits: rtdb_catalog::Limits,
    pub fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits,
    pub flush_max_age: Duration,
    pub staging_stock_bytes: u64,
    /// The catalog page cache shared by the domain's opens on this node.
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    pub wall: Arc<dyn logkeeper_effects::WallClock>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    /// Each database's `WriterOptions::erase_ledger_bytes`: `domainStorage.eraseLedgerBytes`, or
    /// [`crate::DEFAULT_ERASE_LEDGER_BYTES`].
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
        monotonic: Arc<dyn logkeeper_effects::Monotonic>, wall: Arc<dyn logkeeper_effects::WallClock>,
        memory: Arc<rtdb_budget::memory::MemoryBudget>, lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
        erase_inflight: rtdb_fold_core::erasure::EraseInflight, legal_erasure_bound: Duration,
    ) -> Self {
        let sizes = opener_step::placed_sizes();
        Self {
            monotonic,
            wall,
            limits: rtdb_catalog::Limits { unpublished_bytes: sizes.unpublished_bytes, l0_files_per_table: rtdb_catalog::LEVEL_ZERO_FILES },
            fold_meta_limits: rtdb_fold_persisted::meta::HeadLimits::default(),
            flush_max_age: Duration::from_secs(sizes.flush_max_age_secs),
            staging_stock_bytes: sizes.staging_stock_bytes,
            cache_bytes: rtdb_format::page_limit::SMALLEST_READ_BUDGET as u64,
            memory,
            buffer_bytes: sizes.buffer_bytes,
            lineage_secrets,
            erase_ledger_bytes: crate::DEFAULT_ERASE_LEDGER_BYTES,
            hold_lease: rtdb_lineage::lineage::fork_fence::FENCE_LEASE,
            adapter_receipt_retention: crate::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            legal_erasure_bound,
            erase_inflight,
        }
    }

    /// What the domain's collection and erase passes share with its writers.
    pub fn pass_resources(&self) -> PassResources {
        PassResources {
            cache_bytes: self.cache_bytes,
            memory: Arc::clone(&self.memory),
            buffer_bytes: self.buffer_bytes,
            monotonic: Arc::clone(&self.monotonic),
            wall: Arc::clone(&self.wall),
            lineage_secrets: Arc::clone(&self.lineage_secrets),
        }
    }
}

/// The pool's ports a database's writer reports through and reads from; a test opener may leave any of them out.
#[derive(Clone)]
pub struct PoolPorts {
    /// The writer's sole upward call to report its whole `DueSet` (Pass C T16, Amendment 7).
    pub due_reporter: Option<Arc<dyn rtdb_fold_persisted::obligations::DueReporter>>,
    /// Where each database's writer advances its masking mark, which its descendants read in place of its ledgers.
    /// Without it no erase commits, and a chain that ever erased is not read.
    pub masking_marks: Option<MaskingMarks>,
    /// The census read fence the writers honour.
    pub census_fence_reader: Option<Arc<dyn CensusFenceReader>>,
    /// Control's live reservation charging limits, read when the writer admits a new grant.
    pub reservation_policy: ReservationPolicy,
    /// The cell authority used by rare, home-ordered tenure fence writes.
    pub fence_registers: Option<Arc<dyn crate::FenceRegisters>>,
    pub principal_revocations: Option<Arc<dyn crate::PrincipalRevocationReader>>,
    /// Whether the roots that a write was admitted under still stand. A writer of no cell has none.
    pub admission_roots: Option<Arc<dyn crate::writer::admission_roots::AdmissionRoots>>,
    /// Where a writer records an equivocation, and the quarantine it causes, before it answers the refused writes.
    pub equivocations: Option<Arc<dyn crate::EquivocationRecorder>>,
    /// The operator's records of keeper stores that no longer exist.
    pub destroyed_stores: Arc<dyn rtdb_log::unread::DestroyedStores>,
}

impl PoolPorts {
    /// An isolated store has no cell readers and issues no reservation grants.
    pub fn isolated() -> Self {
        Self {
            due_reporter: None,
            masking_marks: None,
            census_fence_reader: None,
            reservation_policy: ReservationPolicy::Fixed(None),
            fence_registers: None,
            principal_revocations: None,
            admission_roots: None,
            equivocations: None,
            destroyed_stores: Arc::new(rtdb_log::unread::NoneDestroyed),
        }
    }
}

/// What an opener is built from: each field is the assembly's.
/// The interpreters chosen by the process that assembles the opener.
#[derive(Clone, Copy)]
pub struct OpenerInterpreters {
    pub head: &'static dyn rtdb_fold_persisted::HeadExtension,
    pub frames: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    pub records: &'static dyn rtdb_format::log_record::RecordFacts,
}

impl OpenerInterpreters {
    pub fn aligned() -> Self {
        Self {
            head: &rtdb_fold_persisted::BaseHead,
            frames: &rtdb_frame_evidence::frame_facts::AlignedFacts,
            records: &rtdb_format::log_record::AlignedRecordFacts,
        }
    }
}

pub struct OpenerParts {
    /// The pool verifier's profile, including before a reader has a seat.
    pub replication: logkeeper_contract::Replication,
    pub interpreters: OpenerInterpreters,
    pub domain: StorageDomain,
    /// The domain's units as stored, read through the node's disk cache when it has one.
    pub units: UnitStore,
    /// Holds each database's token keys.
    pub keys: Arc<dyn KeyService>,
    pub settings: DatabaseSettings,
    /// The domain's roots, which a node shares with every reader that proves a root by its object.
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
    reports: Arc<rtdb_tx::unexplained::Reports>,
    interpreters: OpenerInterpreters,
    domain: StorageDomain,
    units: UnitStore,
    /// The domain's units across every fork family, unconfined.
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    settings: DatabaseSettings,
    fair_memory: Arc<rtdb_budget::fair::FairMemoryPool>,
    buffers: Arc<BufferPool>,
    page_cache: Arc<rtdb_fold_persisted::catalog::PageCache>,
    parent_roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    incidents: Arc<dyn rtdb_observe::IncidentSink>,
    root_sizes: Arc<crate::root_sizes::RootSizes>,
    reclaim: Arc<dyn DomainReclaim>,
    ports: PoolPorts,
    replication: logkeeper_contract::Replication,
}

impl DatabaseOpener {
    pub fn reports(&self) -> &Arc<rtdb_tx::unexplained::Reports> { &self.reports }

    pub fn with_reports(mut self, reports: Arc<rtdb_tx::unexplained::Reports>) -> Self {
        self.reports = reports;
        self
    }

    pub async fn runtime(&self, stream: Arc<WriterHandle>) -> Result<crate::runtime::RuntimeBundle> {
        let base = crate::runtime::BaseCapabilities::authenticated(stream).await?;
        base.open()
    }

    pub fn frame_facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.interpreters.frames
    }

    pub fn new(parts: OpenerParts) -> Result<Self> {
        let OpenerParts { replication, interpreters, domain, units, keys, settings, parent_roots, incidents, reclaim, ports } = parts;
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), settings.buffer_bytes, Arc::clone(&settings.monotonic)));
        let page_cache = crate::page_cache(settings.cache_bytes, &settings.memory, &settings.monotonic);
        let fair_memory = rtdb_budget::fair::FairMemoryPool::new(Arc::clone(&settings.memory));
        parent_roots.read_objects(Arc::clone(&store))?;
        Ok(Self { reports: Arc::default(), interpreters, domain, units, store, keys, settings, fair_memory, buffers, page_cache, parent_roots, incidents, root_sizes: Arc::default(), reclaim, ports, replication })
    }

    /// The multi-tenant fair-share memory pool backing every database opened by this opener.
    pub fn fair_memory(&self) -> &Arc<rtdb_budget::fair::FairMemoryPool> {
        &self.fair_memory
    }

    /// Policy changes leave the domain, clocks, caches and memory budgets intact.
    /// Changing any cache input requires assembling a fresh opener.
    pub fn with_erase_inflight(mut self, policy: rtdb_fold_core::erasure::EraseInflight) -> Self {
        self.settings.erase_inflight = policy;
        self
    }

    pub fn with_flush_max_age(mut self, age: Duration) -> Self {
        self.settings.flush_max_age = age;
        self
    }

    /// The same opener, whose databases opened from here on use the pool ports `configure` leaves.
    pub fn reattached(&self, configure: impl FnOnce(&mut PoolPorts)) -> Self {
        let mut ports = self.ports.clone();
        configure(&mut ports);
        Self { ports, ..self.clone() }
    }

    /// The same opener, as a process of another build assembles it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_interpreters(mut self, interpreters: OpenerInterpreters) -> Self {
        self.interpreters = interpreters;
        self
    }

    pub fn head_codec(&self) -> &'static dyn rtdb_fold_persisted::HeadExtension {
        self.interpreters.head
    }

    pub fn read_schemas(&self) -> Result<rtdb_history::admission::SchemaInventory> {
        self.head_codec().inventory()
    }

    /// The operator's records of keeper stores that no longer exist.
    pub fn destroyed_stores(&self) -> &dyn rtdb_log::unread::DestroyedStores { self.ports.destroyed_stores.as_ref() }

    pub fn incidents(&self) -> &Arc<dyn rtdb_observe::IncidentSink> {
        &self.incidents
    }

    /// The sizes of the newest roots that the databases of this opener wrote.
    pub fn root_sizes(&self) -> &Arc<crate::root_sizes::RootSizes> { &self.root_sizes }

    /// The domain's roots, read back from the domain's units.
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
        use rtdb_erase_ledger::retirement;
        use rtdb_lineage::lineage;

        let mut skew = self.reclaim.erase_retirement_windows().map(|windows| windows.skew);
        let mut ancestors = Vec::new();
        let mut ancestry = lineage::Ancestry::of(&self.store, member);
        while let Some(inherited) = ancestry.parent().await? {
            ancestors.push(inherited.birth.database);
        }
        for issuer in rtdb_maintenance::jobs::lineage_chain(&self.store, member, lineage::Descent::unfolded(ancestors)).await? {
            if let Some(frontier) = retirement::admission_frontier(&self.store, self.domain.as_str(), issuer).await? {
                let ceiling = frontier.windows.skew_ceil;
                if opener_step::raises_skew(skew.map(|skew| skew.as_nanos()), ceiling.as_nanos()) { skew = Some(ceiling); }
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

    /// The founder of `db_id`'s fork family: the lineage its keys derive from, and the family a recovery bucket and
    /// family head of `db_id` are scoped to.
    pub async fn founder(&self, db_id: Uuid) -> Result<Uuid> {
        Ok(birth_records::lineage_of(self.store.as_ref(), db_id).await?)
    }

    /// The key every iid of `db_id` is derived under, from its lineage secret.
    /// Where `db_id`'s family keeps its seal archives (R79 §3.2): the store, the domain and the family's units, confined as
    /// [`Self::open`] confines a writer's. A node that runs an owner of `db_id` away from its home feeds the owner's archive
    /// through it.
    pub async fn archive_source(&self, db_id: Uuid) -> Result<crate::cut_evidence::ArchiveSource> {
        let founder = birth_records::lineage_of(self.store.as_ref(), db_id).await?;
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
        let founder = birth_records::lineage_of(self.store.as_ref(), db_id).await?;
        let options = WriterOptions {
            head_extension: self.head_codec(),
            database: db_id,
            reports: Arc::clone(&self.reports),
            monotonic: Arc::clone(&self.settings.monotonic),
            wall: Arc::clone(&self.settings.wall),
            limits: self.settings.limits,
            staging_stock_bytes: self.settings.staging_stock_bytes,
            reservation_policy: self.ports.reservation_policy.clone(),
            fold_meta_limits: self.settings.fold_meta_limits,
            flush_max_age: self.settings.flush_max_age,
            memory: self.fair_memory.tenant_budget(rtdb_value::coord::DatabaseId::from(db_id)),
            ledger_memory: Arc::clone(&self.settings.memory),
            buffer_budget: Arc::clone(self.buffers.budget()),
            units: self.units.clone().confined_to(rtdb_keys::names::LineageId(founder.into_bytes())),
            domain: self.domain.as_str().to_owned(),
            due_reporter: self.ports.due_reporter.clone(),
            page_cache: Arc::clone(&self.page_cache),
            successors: Arc::clone(&self.reclaim) as Arc<dyn SuccessorSource>,
            masking_marks: self.ports.masking_marks.clone(),
            census_fence_reader: self.ports.census_fence_reader.clone(),
            fence_registers: self.ports.fence_registers.clone(),
            principal_revocations: self.ports.principal_revocations.clone(),
            admission_roots: self.ports.admission_roots.clone(),
            equivocations: self.ports.equivocations.clone(),
            destroyed_stores: Arc::clone(&self.ports.destroyed_stores),
            incidents: Arc::clone(&self.incidents),
            root_sizes: Arc::new(self.root_sizes.enter()),
            parent_roots: Arc::clone(&self.parent_roots),
            domain_objects: Arc::clone(&self.store),
            record_keys: self.record_keys(),
            reclaim: Arc::new(self.clone()),
            lineage_keys: self.lineage_keys(db_id).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, rtdb_catalog::page_names::database_id(db_id)),
            erase_ledger_bytes: self.settings.erase_ledger_bytes,
            hold_lease: self.settings.hold_lease,
            adapter_receipt_retention: self.settings.adapter_receipt_retention,
            legal_erasure_bound: self.settings.legal_erasure_bound,
            erase_inflight: self.settings.erase_inflight,
        };
        let protection = options.record_keys.protection(db_id, founder);
        let db_log = SegmentLog::new(db_id, self.replication, self.frame_facts(), self.interpreters.records);
        WriterCore::open(options, db_log, protection)
    }

    /// A database of `db_id` that writes once [`WriterHandle::open_writer`] installs it on an open head this node's CAS
    /// won: the head's version is its fencing token, and the writer capability in `Won` is the only way it appends.
    pub async fn writer_database(&self, db_id: Uuid) -> Result<WriterHandle> {
        self.writer_state(db_id).await.map(WriterHandle::new)
    }

    pub(crate) async fn writer_state(&self, db_id: Uuid) -> Result<WriterCore> {
        birth_records::require_recovery_bucket(&self.units, db_id).await?;
        let database = self.open(db_id).await?;
        database.create_keys().await?;
        Ok(database)
    }

    /// Projects the certified recovery `image` into `replacement`'s own files and catalog, returning the `Imported` birth
    /// root on `RootBasis::Empty` its parked head is created with (RG-833).
    /// `replacement` must already have inherited the image's fork family, so its units seal under the source lineage.
    /// `realm` is the Cell the replacement is born in.
    pub async fn import_image(
        &self, replacement: Uuid, image: &rtdb_dr_recovery::family_head::recovery::image::CertifiedImage,
        binding: &rtdb_dr_recovery::family_head::recovery::image::ImageBinding, realm: &rtdb_domain::names::CellName,
    ) -> Result<rtdb_fold_persisted::durable_roots::ColdImage> {
        birth_records::require_recovery_bucket(&self.units, replacement).await?;
        self.open(replacement).await?.import_image(image, binding, realm).await
    }

    /// The record protection `db_id`'s frames are sealed under, which the databases of its shards are sealed under as well.
    pub async fn record_protection(&self, db_id: Uuid) -> Result<crate::record_protection::LogRecordProtection> {
        let founder = birth_records::lineage_of(self.store.as_ref(), db_id).await?;
        Ok(self.record_keys().protection(db_id, founder))
    }



    /// The writer's upward call to report its due set.
    pub fn due_reporter(&self) -> Option<&Arc<dyn rtdb_fold_persisted::obligations::DueReporter>> { self.ports.due_reporter.as_ref() }

    /// A reader of `db_id` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from parked images, and has no segment to read from.
    pub async fn reader_database(&self, db_id: Uuid) -> Result<WriterHandle> {
        self.reader_state(db_id).await.map(WriterHandle::new)
    }

    pub async fn reader_state(&self, db_id: Uuid) -> Result<WriterCore> {
        self.open(db_id).await
    }

    /// The reader has applied the round's position and refreshed its erasure ledgers before any lookup.
    pub async fn receipt_directory(&self, log: rtdb_log::DatabaseLog) -> Result<ReceiptDirectory> {
        let head = log.head().await.map_err(rtdb_log::log_anomaly)?;
        let mut reader = self.reader_state_at_head(log, head, self.units()).await?;
        let (position, current) = reader.seat_lifecycle().confirm_fresh_read().await?;
        Ok(ReceiptDirectory { reader, position: position.0, current, ended: false })
    }

    /// The receipts of a database whose log has ended, up to its last record, or `None` while its log can still grow.
    /// A database that is admitted for disposal, or whose last records cannot be read, is refused.
    pub async fn ended_receipt_directory(&self, log: rtdb_log::DatabaseLog) -> Result<Option<ReceiptDirectory>> {
        use logkeeper_contract::{EndCause, Head};
        use opener_step::{Ended, Standing};

        let head = log.head().await.map_err(rtdb_log::log_anomaly)?;
        let standing = match &head.value {
            Head::Ended { cut, cause: EndCause::Closed { held: None, .. } } => Standing::Whole(cut.through.0),
            Head::Ended { .. } => Standing::Cut,
            Head::Sealed { .. } | Head::Open { .. } => Standing::Open,
        };
        let position = match opener_step::ended_receipts(standing, log.holds_pool(&head)) {
            Ended::Through(end) => end,
            Ended::NotYet => return Ok(None),
            Ended::Refused => return Err(rtdb_log::no_writer()),
        };
        let reader = self.terminal_core(log, head, TerminalRead::EndedMember).await?;
        let current = reader.current_receipts().await?;
        Ok(Some(ReceiptDirectory { reader, position, current, ended: true }))
    }

    /// Opens a database for reads from the supplied head and its selected replay base.
    pub async fn reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &UnitStore,
    ) -> Result<WriterHandle> {
        self.reader_state_at_head(log, head, root_store).await.map(WriterHandle::new)
    }

    pub(crate) async fn reader_state_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &UnitStore,
    ) -> Result<WriterCore> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, root_store, crate::pipeline::seat::ReadHead::Latest).await?;
        Ok(database)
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
        database.seat_lifecycle().open_reader(log, head, self.store.as_ref(), crate::pipeline::seat::ReadHead::Recorded).await?;
        Ok(database)
    }

    /// Derives and publishes the writerless boundary root of the awake `head`, whose hot segment lost its quorum
    /// (Logkeeper SPEC §4 WB1–WB4): the checkpoint through the end of the segment a quorum sealed below it, built from
    /// that segment's live keepers alone and published under `epoch`, the writer epoch `head` was observed at. A
    /// declared loss then rests on it. Its files hold no version an erase the lineage chain acknowledged before its
    /// object was written hides, and the chain's erase jobs reach it for a later one. Refuses
    /// [`crate::errors::LOSS_BOUNDARY_AMBIGUOUS`], [`crate::errors::LOSS_BOUNDARY_PENDING`] and
    /// [`crate::errors::ROOT_OVERTAKEN`], the refusal of a store an owed erase's publication needs, or, when the open itself cannot
    /// read or verify the sealed segment, the reader's own refusal (`crate::errors::PREDECESSOR_UNSIGNED`,
    /// `GENESIS_MISSING` or the log's). A failed read of the register winner after publication leaves a
    /// retryable published point. Only a verified winner is returned.
    pub async fn writerless_boundary(
        &self, log: rtdb_log::DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<logkeeper_contract::Checkpoint> {
        let mut reader = self.recorded_reader_state_at_head(log.clone(), observed.head.clone()).await?;
        reader.writerless_boundary(&log, observed).await
    }

    /// Arms the erase job of every issuer of `child`'s lineage chain through `descent` that has erased anything, once
    /// `child`'s birth object names files of its own. A job that ran before that object was listed passed the child
    /// over, and the issuer's own timer does not know the child exists. A domain with no due reporter arms no erase
    /// job at all.
    ///
    /// `child` has no head and maybe no record yet, so its birth asks as `parent`, whose head this pool holds.
    pub async fn arm_birth_erasures(&self, child: Uuid, parent: Uuid, descent: rtdb_lineage::lineage::Descent) -> Result<()> {
        let Some(reporter) = self.due_reporter() else { return Ok(()) };
        for issuer in rtdb_maintenance::jobs::lineage_chain(self.store.as_ref(), child, descent).await? {
            let erased = rtdb_erase_ledger::erase_ledger::listed(self.store.as_ref(), self.domain_name(), issuer).await?;
            if opener_step::arms_erase(erased.len()) {
                reporter.arm_erase(issuer, parent).await?;
            }
        }
        Ok(())
    }

    /// Opens a read-only database at a checked `Head::Ended` with a retained root, refreshing all lineage
    /// erase and custody revocation masks before returning. Refuses databases already admitted for disposal (F13-9).
    pub async fn sealed_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterHandle> {
        self.terminal_reader(log, head, TerminalRead::RetainedOnly).await
    }

    /// Replays an ended member's checked final prefix into a read-only attachment. Refuses databases already
    /// admitted for disposal (F13-9).
    pub async fn ended_member_reader(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<WriterHandle> {
        self.terminal_reader(log, head, TerminalRead::EndedMember).await
    }

    /// Replays an ended log to its checked End and publishes the erase it still owes its fork family. It publishes nothing
    /// once the database's masking mark is closed.
    pub async fn finish_ended_erasure(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        let epoch = rtdb_log::AppendAuthority::succeeding(&head).ok_or_else(rtdb_log::no_writer)?;
        let mut database = self.terminal_core(log.clone(), head, TerminalRead::EndedMember).await?;
        database.erasure_work().finish_ended_erasure(&log, epoch).await
    }

    async fn terminal_reader(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        read: TerminalRead,
    ) -> Result<WriterHandle> {
        self.terminal_core(log, head, read).await.map(WriterHandle::new)
    }

    async fn terminal_core(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        read: TerminalRead,
    ) -> Result<WriterCore> {
        rtdb_log::checked_head(&log, &head.value)?;
        if rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).disposal_admitted(log.database()).await? {
            return Err(Anomaly::gone("The database has been admitted for disposal"));
        }
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_terminal_reader(log, head, read).await?;
        Ok(database)
    }

    /// Whether `db_id` is disposed: a tombstone under `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await
    }

    /// Whether `db_id` was ever admitted for disposal. Unlike [`Self::disposed`] it stays true once the disposal has
    /// finished and removed its tombstone, so a birth asks this one: a spent id is never born again.
    pub async fn disposal_admitted(&self, db_id: Uuid) -> Result<bool> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).disposal_admitted(db_id).await
    }

    /// Builds a standalone parked-floor reader backed by this opener's domain stores and settings,
    /// decoupled from writer construction.
    pub fn parked_floor(&self) -> ParkedFloor {
        ParkedFloor::new(ParkedFloorParts {
            domain: self.domain.clone(),
            units: self.units.clone(),
            store: Arc::clone(&self.store),
            keys: Arc::clone(&self.keys),
            incidents: Arc::clone(&self.incidents),
            reports: Arc::clone(&self.reports),
            monotonic: Arc::clone(&self.settings.monotonic),
            wall: Arc::clone(&self.settings.wall),
            memory: Arc::clone(&self.settings.memory),
            cache_bytes: self.settings.cache_bytes,
            buffer_bytes: self.settings.buffer_bytes,
            buffer_budget: Arc::clone(self.buffers.budget()),
            page_cache: Arc::clone(&self.page_cache),
            lineage_secrets: Arc::clone(&self.settings.lineage_secrets),
            fold_meta_limits: self.settings.fold_meta_limits,
            adapter_receipt_retention: self.settings.adapter_receipt_retention,
            successors: Arc::clone(&self.reclaim) as Arc<dyn SuccessorSource>,
            masking_marks: self.ports.masking_marks.clone(),
            due_reporter: self.ports.due_reporter.clone(),
            frame_facts: self.frame_facts(),
            head_codec: self.head_codec(),
        })
    }

    /// [`Self::parked_floor`], as the domain's passes take it.
    pub fn domain_floor(&self) -> Arc<dyn DomainFloor> { Arc::new(self.parked_floor()) }

    /// The newest root object of `db` in this domain's units: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<rtdb_fold_persisted::durable_roots::ColdImage>> {
        rtdb_fold_persisted::durable_roots::newest_object(self.store.as_ref(), db).await
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`rtdb_lineage::lineage::loss_links`].
    #[cfg(test)]
    pub(crate) async fn loss_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<rtdb_lineage::lineage::LossLinks> {
        rtdb_lineage::lineage::loss_links(self.store.as_ref(), seeds).await
    }
}

/// Each database the opener opens asks the domain's [`DomainReclaim`] through this port, supplying a standalone
/// [`DomainFloor`] so collection inspects parked floors independently of the opener.
#[async_trait::async_trait]
impl rtdb_writer_retention::reclaim::WriterReclaim for DatabaseOpener {
    async fn admit_pending(&self, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.reclaim.admit_pending(&self.domain_floor(), db, through, digest).await
    }

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> {
        self.reclaim.erase_retirement_windows()
    }

    async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.reclaim.collect(&self.domain_floor(), log, head).await
    }


    async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        self.reclaim.run_erasures(&self.domain_floor(), time, issuer).await
    }

    async fn owe_root(&self, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>) -> Result<()> {
        self.reclaim.owe_root(&self.domain_floor(), issuer, database, root, masked).await
    }

    async fn page_kept_suspension(
        &self, time: &rtdb_log::KeeperTime, database: Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp,
    ) {
        self.reclaim.page_kept_suspension(&self.domain_floor(), time, database, end, erase_by).await;
    }

    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> {
        self.reclaim.erasure_behind(database)
    }

    async fn dispose_ended(
        &self, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded,
    ) -> Result<DisposalProgress> {
        self.reclaim.dispose_ended(&self.domain_floor(), pool, ended).await
    }

}

/// An immutable original-birth directory at a quorum-confirmed position.
pub struct ReceiptDirectory {
    reader: WriterCore,
    position: u64,
    current: crate::pipeline::receipt_evidence::ReceiptsNow,
    ended: bool,
}

impl ReceiptDirectory {
    pub fn position(&self) -> u64 { self.position }

    /// Whether the log had ended when this directory was opened, so that it holds every receipt that there will ever be.
    pub fn ended(&self) -> bool { self.ended }

    pub fn anchor(&self, anchor: Option<&rtdb_tx_contract::transaction_api::request::Anchor>) -> Result<rtdb_value::id::Place> {
        let Some(anchor) = anchor else { return Ok(rtdb_value::id::Place::Home) };
        let head = self.reader.applied_head()?;
        Ok(rtdb_value::id::Place::At(head.snapshot().lineage_keys().place(&anchor.group, &anchor.locality)))
    }

    pub async fn lookup(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_value::id::Place,
        labels: Option<&rtdb_domain::scope::ScopeGrant>,
    ) -> Result<Option<rtdb_tx_contract::receipt::Receipt>> {
        if !opener_step::answers_receipts(self.reader.applied_head()?.meta.placed()) {
            return Err(rtdb_log::no_writer());
        }
        self.reader.write_view().original_receipt(&self.current, key, namespace, anchor, labels).await
    }

    /// The receipt of a database that was lost, read from the successor this directory opened. `None` says that the
    /// surviving history has no receipt for the key. It says nothing about the part that was lost.
    pub async fn inherited(
        &self, chain: &rtdb_log::lost_end::LossChain, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32],
        anchor: rtdb_value::id::Place, labels: Option<&rtdb_domain::scope::ScopeGrant>,
    ) -> Result<Option<rtdb_tx_contract::receipt::Receipt>> {
        if !opener_step::answers_receipts(self.reader.applied_head()?.meta.placed()) {
            return Err(rtdb_log::no_writer());
        }
        self.reader.write_view().inherited_receipt(&self.current, chain, key, namespace, anchor, labels).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::test_support::{Cell as TestCell, DATABASE};
    use rtdb_erase_ledger::retirement::{EnabledRetirement, Windows};
    use rtdb_catalog::Successors;
    use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;

    struct Retiring(EnabledRetirement);

    impl SuccessorSource for Retiring {
        fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid) -> Arc<dyn FollowedSuccessors> {
            rtdb_erasure::ByReachability::without_retirement().followed_successors(store, units, db)
        }

        fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, db: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
            rtdb_erasure::ByReachability::without_retirement().successors_through(store, units, db, chain)
        }
    }

    #[async_trait::async_trait]
    impl DomainReclaim for Retiring {
        async fn admit_pending(&self, _: &Arc<dyn DomainFloor>, _: Uuid, _: u64, _: [u8; 32]) -> Result<()> {
            unreachable!()
        }

        fn erase_retirement_windows(&self) -> Option<Windows> {
            Some(self.0.windows())
        }

        async fn collect(
            &self, _: &Arc<dyn DomainFloor>, _: &rtdb_log::DatabaseLog,
            _: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        ) -> Result<()> {
            unreachable!()
        }

        async fn run_erasures(&self, _: &Arc<dyn DomainFloor>, _: &rtdb_log::KeeperTime, _: Uuid) -> Result<()> {
            unreachable!()
        }

        async fn owe_root(&self, _: &Arc<dyn DomainFloor>, _: Uuid, _: Uuid, _: (u64, [u8; 32]), _: Option<u64>) -> Result<()> {
            unreachable!()
        }

        async fn page_kept_suspension(
            &self, _: &Arc<dyn DomainFloor>, _: &rtdb_log::KeeperTime, _: Uuid, _: u64, _: rtdb_value::timestamp::Timestamp,
        ) {
            unreachable!()
        }
        fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }
        async fn dispose_ended(
            &self, _: &Arc<dyn DomainFloor>, _: &rtdb_log::PoolLog, _: rtdb_log::ended::LogEnded,
        ) -> Result<DisposalProgress> {
            Ok(DisposalProgress::Pending)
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
        opener.reclaim = Arc::new(Retiring(EnabledRetirement::for_test(windows)));

        let reader = opener.reader_database(DATABASE).await.unwrap();
        assert_eq!(reader.database_id(), DATABASE.into_bytes());
        let writer = opener.writer_database(DATABASE).await.unwrap();
        assert_eq!(writer.database_id(), DATABASE.into_bytes());
    }

    #[tokio::test]
    async fn cold_reader_and_replacement_keep_the_installed_profile_and_cache_owners() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let base = cell.storage;
        let profile = logkeeper_contract::Replication::LocalSingleKeeper;
        let opener = DatabaseOpener::new(OpenerParts {
            replication: profile,
            interpreters: base.interpreters,
            domain: base.domain.clone(),
            units: base.units.clone(),
            keys: base.keys.clone(),
            settings: DatabaseSettings { staging_stock_bytes: 12345, ..base.settings.clone() },
            parent_roots: Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()),
            incidents: base.incidents.clone(),
            reclaim: base.reclaim.clone(),
            ports: base.ports.clone(),
        }).unwrap();
        assert!(!Arc::ptr_eq(base.page_cache(), opener.page_cache()));
        assert!(!Arc::ptr_eq(&base.buffers(), &opener.buffers()));
        let cold = opener.reader_state(DATABASE).await.unwrap();
        assert_eq!(cold.segment_log().replication(), profile);
        drop(cold);
        let replacement = opener.clone().with_flush_max_age(Duration::from_secs(7));
        assert!(Arc::ptr_eq(opener.page_cache(), replacement.page_cache()));
        assert!(Arc::ptr_eq(&opener.buffers(), &replacement.buffers()));
        assert!(Arc::ptr_eq(opener.fair_memory(), replacement.fair_memory()));
        let writer = replacement.writer_state(DATABASE).await.unwrap();
        assert_eq!(writer.segment_log().replication(), profile);
        assert_eq!(writer.options().staging_stock_bytes, 12345);
        assert_eq!(writer.options().flush_max_age, Duration::from_secs(7));
        assert_eq!(base.reader_state(DATABASE).await.unwrap().segment_log().replication(),
            logkeeper_contract::Replication::Standard);
    }

    #[tokio::test]
    async fn opener_allocates_per_db_fair_share_memory_handles_and_deregisters_on_drop() {
        let cell = TestCell::new();
        let db_a = Uuid::from_u128(0xA1);
        let db_b = Uuid::from_u128(0xB2);
        cell.create(db_a).await;
        cell.create(db_b).await;
        let opener = cell.storage.clone();
        assert_eq!(opener.fair_memory().active_tenants(), 0);

        let a = opener.reader_state(db_a).await.unwrap();
        assert_eq!(opener.fair_memory().active_tenants(), 1);
        let b = opener.reader_state(db_b).await.unwrap();
        assert_eq!(opener.fair_memory().active_tenants(), 2);
        assert_eq!(
            opener.fair_memory().fair_share_bytes(),
            opener.settings().memory.limit_bytes() / 2,
        );

        drop(b);
        assert_eq!(opener.fair_memory().active_tenants(), 1);
        drop(a);
        assert_eq!(opener.fair_memory().active_tenants(), 0);
    }
}

/// Owns the private read seat for the duration of a durable log scan.
pub struct ReplayReader(WriterCore);

impl AsRef<SegmentLog> for ReplayReader {
    fn as_ref(&self) -> &SegmentLog { self.0.segment_log() }
}

#[async_trait::async_trait]
impl rtdb_tx::replay::source::ReplaySource for DatabaseOpener {
    type Reader = ReplayReader;

    fn storage(&self) -> rtdb_tx::replay::source::ReplayStorage<'_> {
        rtdb_tx::replay::source::ReplayStorage {
            store: self.store(),
            domain: self.domain_name(),
            page_cache: self.page_cache(),
            head_codec: self.head_codec(),
            memory: &self.settings().memory,
            masking_marks: self.masking_marks(),
            erase_ledger_bytes: self.settings().erase_ledger_bytes,
        }
    }

    fn check_replay_base(&self, log: &rtdb_log::DatabaseLog, image: &rtdb_fold_persisted::durable_roots::ColdImage) -> Result<()> {
        crate::recovery::check_replay_base(log, image)
    }

    async fn open_reader(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<ReplayReader> {
        self.reader_state_at_head(log, head, self.store()).await.map(ReplayReader)
    }

    async fn object_names(&self, database: Uuid) -> Result<rtdb_keys::lineage::ObjectNameKey> {
        DatabaseOpener::object_names(self, database).await
    }
}
