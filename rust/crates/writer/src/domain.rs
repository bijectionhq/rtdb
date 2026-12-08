//! One storage domain's objects and keys, and the databases opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.


use rtdb_store::ObjectStore as _;
use std::{sync::Arc, time::Duration};

use rtdb_unit_store::crypt::{KeyService, database_keys::DatabaseKeys};
use rtdb_store::{register::{Cell, Db, RegisterStore}, directory::Registers};
use rtdb_unit_store::cache::BufferPool;
use rtdb_unit_store::unit_store::{PlaintextTier, UnitStore, read_tiers_for};
use rtdb_unit_store::keyrings::{LeaseClock, UnitKeyrings};
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_log::segment_log::SegmentLog;

use crate::multi::WriterCore;
use crate::{MultiOptions, WriterHandle};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
use rtdb_unit_store::crypt::lineage::{self, LossLinks};
use rtdb_unit_store::crypt::lineage_secrets::{self, KeyHomeLineageSecrets};

use rtdb_fold_persisted::ledger::erase_ledger;
use rtdb_maintenance::jobs::{DomainJobs, SuccessorSource};

pub use rtdb_unit_store::crypt::StorageDomain as DomainId;

/// What every database of the domain shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DomainOptions {
    pub limits: rtdb_fold_persisted::catalog::Limits,
    pub fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits,
    pub flush_max_age: Duration,
    /// The catalog page cache shared by the domain's opens and job reads on this node.
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    /// How long a control plane waits before another pass over a disposal still in progress.
    pub disposal_pace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub derived_kinds: rtdb_fold_persisted::derived::DerivedKinds,
    /// The node's or worker's disk cache, which the domain's units are read through as stored, and through which the
    /// zone's peers it consults; `None` reads every object from the provider.
    pub read_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
    /// The node's plaintext tier (DEC-E6, Pass L §3.3), bound at `UnitStore::open`.
    pub plaintext_tier: PlaintextTier,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    /// Each database's `MultiOptions::erase_backlog`; [`crate::DEFAULT_ERASE_BACKLOG`] unless a deployment names one.
    pub erase_backlog: usize,
    /// Each database's `MultiOptions::erase_ledger_bytes`, and the bound on what one job reads of a chain's ledgers;
    /// [`crate::DEFAULT_ERASE_LEDGER_BYTES`] unless a deployment names one.
    pub erase_ledger_bytes: u64,
    /// The data and search-run pages one erase job pass reads for its audit; an audit that would read more resumes at
    /// the next pass. [`crate::DEFAULT_ERASE_AUDIT_PAGES`] unless a deployment names one.
    pub erase_audit_pages: usize,
    /// Each database's `MultiOptions::adapter_receipt_retention`; [`crate::DEFAULT_ADAPTER_RECEIPT_RETENTION`] unless a
    /// deployment names one.
    pub adapter_receipt_retention: Duration,
    /// Each database's `MultiOptions::erase_inflight`.
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
}

pub struct PlacedDomainInputs {
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub disposal_pace: Duration,
    pub derived_kinds: rtdb_fold_persisted::derived::DerivedKinds,
    pub read_cache: Option<Arc<rtdb_read_tiers::DiskCache>>,
    pub plaintext_tier: PlaintextTier,
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    pub erase_inflight: rtdb_fold_core::erasure::EraseInflight,
}

impl DomainOptions {
    pub fn placed(inputs: PlacedDomainInputs) -> Self {
        Self {
            monotonic: inputs.monotonic,
            wall: inputs.wall,
            limits: rtdb_fold_persisted::catalog::Limits { unpublished_bytes: 256 << 20, l0_files_per_table: 16 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 64 << 20,
            memory: inputs.memory,
            buffer_bytes: 256 << 20,
            disposal_pace: inputs.disposal_pace,
            derived_kinds: inputs.derived_kinds,
            read_cache: inputs.read_cache,
            plaintext_tier: inputs.plaintext_tier,
            lineage_secrets: inputs.lineage_secrets,
            erase_backlog: crate::DEFAULT_ERASE_BACKLOG,
            erase_ledger_bytes: crate::DEFAULT_ERASE_LEDGER_BYTES,
            erase_audit_pages: crate::DEFAULT_ERASE_AUDIT_PAGES,
            adapter_receipt_retention: crate::DEFAULT_ADAPTER_RECEIPT_RETENTION,
            erase_inflight: inputs.erase_inflight,
        }
    }
}

/// Passive: the domain's collaborators, shared by every database it opens.
#[derive(Clone)]
pub struct DomainStorage {
    domain: DomainId,
    store: Arc<dyn ObjectStore>,
    /// Holds each database's token keys.
    keys: Arc<dyn KeyService>,
    options: DomainOptions,
    /// Each database's fork family, through the birth records the raw store holds, for its custody group keys.
    families: KeyHomeLineageSecrets,
    units: UnitStore,
    buffers: Arc<BufferPool>,
    page_cache: Arc<rtdb_fold_persisted::catalog::PageCache>,
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// Where each database's writer advances its masking mark, which its descendants read in place of its ledgers;
    /// without it they list the ledgers on every read.
    masking_marks: Option<erase_ledger::MaskingMarks>,
    row_deadline_store: Option<RegisterStore>,
    census_fence_reader: Option<Arc<dyn CensusFenceReader>>,
    terminal_retention_reader: Option<Arc<dyn TerminalRetentionReader>>,
    reclaim_registers: Registers,
    /// The clock this node's keyrings are leased on, which bounds how long it holds an ancestor's masking mark.
    lease_clock: Arc<dyn LeaseClock>,
    /// The domain's root objects, read from its store and remembered as fork children open, for Logkeeper's `RootFetch`.
    parent_roots: Arc<rtdb_fold_persisted::placed_roots::ParentRoots>,
    collection: Arc<dyn Collection>,
    /// The domain's job planning and building (`rtdb_maintenance::jobs`), over its units as stored.
    jobs: Arc<DomainJobs>,
    incidents: Arc<rtdb_observe::reclaim::ReclaimIncidents>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisposalStep {
    Gone,
    Deferred,
    Remaining { until: Timestamp },
}

/// Narrow port for reading a database's monotone keeper-witnessed census read fence
/// (`ControlFamily::CensusFence`, owned by `rtdb-cell`).
#[async_trait::async_trait]
pub trait CensusFenceReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>>;
}

/// Passive port answering whether a database's terminal decision retains its root through `through`.
#[async_trait::async_trait]
pub trait TerminalRetentionReader: Send + Sync {
    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool>;
}

/// The domain's collection and erase passes, as its writers and timers ask for them, and the successors its erase jobs
/// recorded, which every database's heads and jobs read its files through.
#[async_trait::async_trait]
pub trait Collection: SuccessorSource {
    async fn dispose(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep>;

    async fn collect_parked(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()>;
    async fn close_fork_edge(&self, storage: &DomainStorage, parent: &rtdb_log::DatabaseLog, child: Uuid) -> Result<()>;
    async fn audit(&self, storage: &DomainStorage, time: &rtdb_log::KeeperTime, db: Uuid) -> Result<()>;
    async fn page_unfinished_drop(&self, storage: &DomainStorage, time: &rtdb_log::KeeperTime, db: Uuid, deadline: Option<Timestamp>);
    async fn page_unread_suspension(&self, storage: &DomainStorage, time: &rtdb_log::KeeperTime, db: Uuid, end: u64, erase_by: Timestamp);

    /// Deletes what `db`'s roots retired that nothing current in its lineage still reaches.
    async fn collect(
        &self, storage: &DomainStorage, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes.
    async fn run_erasures(&self, storage: &DomainStorage, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()>;
}

impl DomainStorage {
    /// `keys` holds the domain's token keys; `keyrings` holds the publication keyrings its units are sealed under, and the
    /// lineage keys its custody group keys are sealed under.
    pub fn new(
        domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, keyrings: Arc<UnitKeyrings>, options: DomainOptions,
        collection: Arc<dyn Collection>,
    ) -> Result<Self> {
        let registers = Arc::clone(&store) as Arc<dyn rtdb_store::ObjectStore>;
        let units = UnitStore::open(store, keyrings, options.plaintext_tier.clone())?;
        Self::from_units(domain, units, registers, keys, options, collection)
    }

    /// Builds a [`DomainStorage`] directly from an opened [`UnitStore`] (such as one opened from a
    /// provider leaf via [`UnitStore::open_provider`], Pass L §3.3). `registers` holds the domain's reclaim registers
    /// and fork staging: a provider's `RegisterSpace` (`rtdb_store::register_space::RegisterSpaceStore`), never its
    /// unit store, which refuses a key outside its families.
    pub fn from_units(
        domain: DomainId, units: UnitStore, registers: Arc<dyn rtdb_store::ObjectStore>, keys: Arc<dyn KeyService>,
        options: DomainOptions, collection: Arc<dyn Collection>,
    ) -> Result<Self> {
        let keyrings = Arc::clone(units.keys());
        let lease_clock = Arc::clone(keyrings.clock());
        let units = match &options.read_cache {
            Some(cache) => {
                let namespace = ObjectKey::new(format!("domain/{}", domain.as_str()))?;
                units.with_disk_cache(Arc::clone(cache), namespace)
            }
            None => units,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(units.clone());
        let reclaim_registers = Registers::new(registers);
        let families = KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages()));
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), options.buffer_bytes, Arc::clone(&options.monotonic)));
        let page_cache = crate::page_cache(options.cache_bytes, &options.memory);
        let parent_roots = Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached());
        attach_root_objects(&parent_roots, Arc::clone(&store));
        let jobs = Arc::new(DomainJobs::new(
            domain.clone(), units.clone(), Arc::clone(&page_cache), Arc::clone(&options.lineage_secrets),
            Arc::clone(&collection) as Arc<dyn SuccessorSource>, options.derived_kinds.clone(), Arc::clone(&options.memory),
            options.erase_ledger_bytes,
        ));
        Ok(Self {
            domain, store, keys, options, families, units, buffers, page_cache, due_reporter: None, masking_marks: None, lease_clock,
            row_deadline_store: None, census_fence_reader: None, terminal_retention_reader: None, parent_roots, collection, jobs,
            reclaim_registers, incidents: Arc::default(),
        })
    }

    pub fn incidents(&self) -> &Arc<rtdb_observe::reclaim::ReclaimIncidents> {
        &self.incidents
    }

    pub fn with_incidents(self, incidents: Arc<rtdb_observe::reclaim::ReclaimIncidents>) -> Self {
        Self { incidents, ..self }
    }

    /// The same domain, whose databases opened from here on record `erase_inflight` on each erase: a changed cell bound,
    /// which an erase recorded before it keeps its own.
    pub fn with_erase_inflight(self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        Self { options: DomainOptions { erase_inflight, ..self.options.clone() }, ..self }
    }


    /// The same domain, whose writers report whole `DueSet`s and row deadlines through `reporter` (Pass C T16, Amendment 7).
    pub fn with_due_reporter(self, reporter: Arc<dyn crate::due::DueReporter>) -> Self {
        Self { due_reporter: Some(reporter), ..self }
    }

    /// The same domain, whose databases' masking marks live in `registers`.
    pub fn with_masking_marks(self, registers: Registers) -> Self {
        let marks = erase_ledger::MaskingMarks::new(registers, self.domain.as_str().to_owned(), Arc::clone(&self.lease_clock));
        Self { masking_marks: Some(marks), ..self }
    }

    pub fn with_reclaim_registers(self, reclaim_registers: Registers) -> Self {
        Self { reclaim_registers, ..self }
    }

    pub fn fork_staging(&self, database: rtdb_store::register::Db) -> Result<rtdb_store::fork_upload::staging::ForkStaging> {
        rtdb_store::fork_upload::staging::ForkStaging::new(self.reclaim_registers.objects(), self.domain.as_str(), database)
    }

    pub(crate) fn masking_marks(&self) -> Option<erase_ledger::MaskingMarks> {
        self.masking_marks.clone()
    }

    /// The same domain, staging Amendment 7 row-deadline index pages in `objects`.
    pub fn with_row_deadline_store(self, objects: RegisterStore) -> Self {
        Self { row_deadline_store: Some(objects), ..self }
    }

    pub(crate) fn row_deadline_store(&self) -> Option<&RegisterStore> {
        self.row_deadline_store.as_ref()
    }

    pub fn reclaim_registers(&self) -> &Registers {
        &self.reclaim_registers
    }

    /// The same domain, whose writers honor the census read fence served by `reader`.
    pub fn with_census_fence_reader(self, reader: Arc<dyn CensusFenceReader>) -> Self {
        Self { census_fence_reader: Some(reader), ..self }
    }

    pub(crate) fn census_fence_reader(&self) -> Option<&Arc<dyn CensusFenceReader>> {
        self.census_fence_reader.as_ref()
    }

    /// The same domain, querying terminal root retention through `reader`.
    pub fn with_terminal_retention_reader(self, reader: Arc<dyn TerminalRetentionReader>) -> Self {
        Self { terminal_retention_reader: Some(reader), ..self }
    }

    pub async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        let Some(reader) = self.terminal_retention_reader.as_ref() else { return Ok(false) };
        reader.retains_terminal_root(database, through).await
    }

    /// The same domain, remembering fork parents' roots in `roots`, which a node shares with the `RootFetch` it
    /// verifies history proofs with, and which reads root objects from this domain's store from now on.
    pub fn with_parent_roots(self, roots: Arc<rtdb_fold_persisted::placed_roots::ParentRoots>) -> Self {
        attach_root_objects(&roots, Arc::clone(&self.store));
        Self { parent_roots: roots, ..self }
    }

    /// The domain's roots, as Logkeeper's `RootFetch` reads them: from the domain's store, and those its databases
    /// remembered.
    pub fn parent_roots(&self) -> Arc<rtdb_fold_persisted::placed_roots::ParentRoots> {
        Arc::clone(&self.parent_roots)
    }

    /// The domain's buffer pool, which reads every fork family's units, for collection, GC and the control plane's root
    /// objects; a database reads through its own pool, confined to its fork family, on the same budget.
    pub fn buffers(&self) -> Arc<rtdb_unit_store::cache::BufferPool> {
        Arc::clone(&self.buffers)
    }

    /// A buffer pool of `bytes` over the domain's units that shares no cached page with [`Self::buffers`], for a
    /// reader that has to see each object as it is stored now.
    pub fn unshared_buffers(&self, bytes: usize) -> Arc<rtdb_unit_store::cache::BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), bytes, Arc::clone(&self.options.monotonic)))
    }

    pub fn domain(&self) -> DomainId {
        self.domain.clone()
    }


    pub fn domain_name(&self) -> &str {
        self.domain.as_str()
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn keys(&self) -> &Arc<dyn KeyService> {
        &self.keys
    }

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn page_cache(&self) -> &Arc<rtdb_fold_persisted::catalog::PageCache> { &self.page_cache }

    pub fn options(&self) -> &DomainOptions {
        &self.options
    }

    pub fn collection_masking_marks(&self) -> Option<&erase_ledger::MaskingMarks> {
        self.masking_marks.as_ref()
    }

    /// The key every iid of `db_id` is derived under, from its lineage secret.
    pub async fn lineage_keys(&self, db_id: Uuid) -> Result<rtdb_keys::lineage::LineageKeys> {
        rtdb_keys::lineage::LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await
    }

    /// The key `db_id`'s catalog top pages are named under, from its lineage secret.
    pub async fn object_names(&self, db_id: Uuid) -> Result<rtdb_keys::lineage::ObjectNameKey> {
        Ok(rtdb_keys::lineage::LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await?.object_names().clone())
    }

    pub fn families(&self) -> &KeyHomeLineageSecrets { &self.families }

    async fn open(&self, db_id: Uuid) -> Result<WriterCore> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let options = MultiOptions {
            database: db_id,
            monotonic: Arc::clone(&self.options.monotonic),
            wall: Arc::clone(&self.options.wall),
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            memory: Arc::clone(&self.options.memory),
            buffer_budget: Arc::clone(self.buffers.budget()),
            units: self.units.clone().confined_to(rtdb_budget::kernel::LineageId(founder.into_bytes())),
            domain: self.domain.as_str().to_owned(),
            due_reporter: self.due_reporter.clone(),
            domain_storage: self.clone(),
            lineage_keys: self.lineage_keys(db_id).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, rtdb_fold_persisted::catalog::database_id(db_id)),
            erase_backlog: self.options.erase_backlog,
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            erase_inflight: self.options.erase_inflight,
            shards: std::num::NonZeroU32::MIN,
        };
        let db_log = SegmentLog::new(db_id).with_record_protection(Arc::new(crate::record_protection::LogRecordProtection {
            keys: self.log_record_keys(db_id, founder),
            incidents: Arc::clone(&self.incidents),
        }));
        WriterCore::open(options, db_log)
    }

    fn log_record_keys(&self, db: Uuid, founder: Uuid) -> rtdb_unit_store::record_payload::RecordKeys {
        rtdb_unit_store::record_payload::RecordKeys::new(Arc::clone(self.units.keys()), rtdb_budget::kernel::LineageId(founder.into_bytes()), db)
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

    /// A reader of `db_id` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no segment to read from.
    pub async fn reader_database(&self, db_id: Uuid) -> Result<WriterHandle> {
        self.reader_state(db_id).await.map(WriterHandle::new)
    }

    pub(crate) async fn reader_state(&self, db_id: Uuid) -> Result<WriterCore> {
        self.open(db_id).await
    }

    pub(crate) async fn stage_fork_filter(
        &self, database: Uuid, parent: Uuid, at: logkeeper_contract::Lsn, filter: &rtdb_history::lineage::ForkFilter,
    ) -> Result<([u8; 32], bytes::Bytes)> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), parent).await?;
        self.log_record_keys(database, founder).stage_fork_filter(rtdb_log::frame_header::FrameAddress::birth(at), filter).await
    }

    pub async fn open_staged_fork_filter(
        &self, database: Uuid, fork: &rtdb_fold_persisted::placed_roots::ForkRoot,
    ) -> Result<Option<rtdb_history::lineage::ForkFilterOpening>> {

        let Some(image) = fork.filtered_child(fork.parent, database) else { return Ok(None); };
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let at = rtdb_log::segment_log::next(logkeeper_contract::Lsn(fork.at))?;
        let opening = self.log_record_keys(database, founder).open_staged_fork_filter(rtdb_log::frame_header::FrameAddress::birth(at), &image.sealed_filter).await?;
        let Some(opening) = opening else { return Ok(None); };
        if !opening.verifies(image.filter_digest.into())? {
            return Err(rtdb_log::seal_pack::malformed());
        }
        Ok(Some(opening))
    }

    pub async fn open_fork_filter(&self, log: &rtdb_log::DatabaseLog) -> Result<Option<rtdb_history::lineage::ForkFilterOpening>> {
        let Some((birth, ciphertext)) = log.fork_birth_ciphertext().await? else { return Ok(None); };
        let database = log.database();
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let protection = crate::record_protection::LogRecordProtection {
            keys: self.log_record_keys(database, founder),
            incidents: Arc::clone(&self.incidents),
        };
        let at = birth.witness.genesis.base;
        let frame = &birth.frame.opening;
        let Some((_, rtdb_tx::log_entry::OpenedBody::Forked { opening, .. }, _)) =
            protection.open_payload(at, frame, &frame.commitment()?, &ciphertext).await?
        else { return Ok(None); };
        Ok(opening)
    }

    /// Opens a database for reads from the supplied head, with an optional retained root for replay.
    pub async fn reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &dyn ObjectStore, opening: Option<rtdb_fold_persisted::placed_roots::ColdRoot>,
    ) -> Result<WriterHandle> {
        self.reader_state_at_head(log, head, root_store, opening).await.map(WriterHandle::new)
    }

    pub(crate) async fn reader_state_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &dyn ObjectStore, opening: Option<rtdb_fold_persisted::placed_roots::ColdRoot>,
    ) -> Result<WriterCore> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_state(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, root_store, opening, crate::multi::seat::ReadHead::Latest).await?;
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
        database.seat_lifecycle().open_reader(log, head, self.store.as_ref(), None, crate::multi::seat::ReadHead::Recorded).await?;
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

    /// Whether `db_id` is disposed: a tombstone under `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        rtdb_unit_store::collection::CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await
    }

    /// The newest root object of `db` in this domain's store: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<rtdb_fold_persisted::placed_roots::ColdImage>> {
        rtdb_fold_persisted::placed_roots::newest_object(self.store.as_ref(), db).await
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`loss_links`].
    #[cfg(test)]
    pub(crate) async fn loss_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
        lineage::loss_links(self.store.as_ref(), seeds).await
    }

    /// The domain's job planning and building, which a writer's job loop dispatches and a worker serves.
    pub fn jobs(&self) -> &Arc<DomainJobs> {
        &self.jobs
    }

    /// `db_id` followed by its lineage chain through `ancestors`, nearest first, losses included.
    pub(crate) async fn chain_of(&self, db_id: Uuid, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> {
        rtdb_maintenance::jobs::lineage_chain(self.store.as_ref(), db_id, ancestors).await
    }

    /// Whether some erase ledger of `db_id`'s lineage chain through `ancestors` holds an entry newer than `planned`, so
    /// that a job planned against `planned` may carry versions that entry erases into a new object.
    pub(crate) async fn ledger_overtaken(
        &self, db_id: Uuid, ancestors: Vec<Uuid>, planned: &rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<bool> {
        let chain = self.chain_of(db_id, ancestors).await?;
        rtdb_fold_persisted::ledger::erase_ledger::overtaken(self.store.as_ref(), self.domain.as_str(), &chain, planned).await
    }

    /// Serves the domain's workers' side of the job protocol (`rtdb_maintenance::jobs`) on `listener` until `cancel`.
    /// `tls` requires and verifies each peer's certificate; every connection is a writer of this domain's databases.
    pub async fn serve_jobs(
        &self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken,
    ) -> Result<()> {
        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
        let worker: &dyn rtdb_maintenance::jobs::JobBuilder = self.jobs.as_ref();
        let mut connections = futures::stream::FuturesUnordered::new();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                Some(()) = futures::StreamExt::next(&mut connections), if !connections.is_empty() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let (acceptor, worker, cancel) = (acceptor.clone(), worker, &cancel);
                        connections.push(async move {
                            let served = match acceptor.accept(stream).await {
                                Ok(mut stream) => rtdb_maintenance::jobs::serve_connection(&mut stream, worker, cancel).await,
                                Err(error) => Err(rtdb_value::error::Anomaly::incorrect("rtdb.jobs/handshake", error.to_string())),
                            };
                            if let Err(error) = served {
                                tracing::warn!(%peer, code = %error.code, "A job connection ended in error");
                            }
                        });
                    }
                    Err(error) => tracing::warn!(%error, "A job connection could not be accepted"),
                },
            }
        }
    }
}

impl DomainStorage {
    pub async fn dispose(&self, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep> {
        self.collection.dispose(self, pool, ended).await
    }

    pub async fn collect_parked(&self, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()> {
        self.collection.collect_parked(self, pool, db).await
    }

    pub async fn close_fork_edge(&self, parent: &rtdb_log::DatabaseLog, child: Uuid) -> Result<()> {
        self.collection.close_fork_edge(self, parent, child).await
    }

    pub async fn audit_collection(&self, time: &rtdb_log::KeeperTime, db: Uuid) -> Result<()> {
        self.collection.audit(self, time, db).await
    }

    pub async fn page_unfinished_drop(&self, time: &rtdb_log::KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        self.collection.page_unfinished_drop(self, time, db, deadline).await
    }

    pub async fn page_unread_suspension(&self, time: &rtdb_log::KeeperTime, db: Uuid, end: u64, erase_by: Timestamp) {
        self.collection.page_unread_suspension(self, time, db, end, erase_by).await
    }

    /// Asks the domain's [`Collection`] to collect the database of `log`.
    pub(crate) async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.collection.collect(self, log, head).await
    }

    /// Asks the domain's [`Collection`] to run the erase jobs `issuer`'s erase ledger owes.
    pub async fn run_erasures(&self, time: &rtdb_log::KeeperTime, issuer: Uuid) -> Result<()> {
        self.collection.run_erasures(self, time, issuer).await
    }

    /// Asks the domain's [`Collection`] for the successors `database`'s heads read its files through.
    pub(crate) fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        SuccessorSource::followed_successors(self.collection.as_ref(), store, units, database)
    }
}

fn attach_root_objects(roots: &rtdb_fold_persisted::placed_roots::ParentRoots, store: Arc<dyn ObjectStore>) {
    roots.read_objects(Arc::clone(&store));
    roots.set_sync_fallback_if_absent(Arc::new(move |parent, digest| {
        let runtime = tokio::runtime::Handle::try_current().ok()?;
        let (store, db, digest) = (Arc::clone(&store), parent.clone(), *digest);
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new().name("rtdb-root-fetch".into()).spawn(move || {
            let _ = sent.send(runtime.block_on(rtdb_fold_persisted::placed_roots::fetch_from_store(store.as_ref(), &db, &digest)));
        }).ok()?;
        match received.recv_timeout(rtdb_fold_persisted::placed_roots::STORE_BOUND) {
            Ok(rtdb_fold_persisted::placed_roots::RootFetchOutcome::Found(root)) => Some(root),
            _ => None,
        }
    }));
}
