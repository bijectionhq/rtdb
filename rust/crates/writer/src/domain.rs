//! One storage domain's objects and keys, and the databases opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.


use rtdb_fold_persisted::PartitionValue;
use rtdb_store::ObjectStore as _;
use std::{sync::Arc, time::Duration};

use rtdb_unit_store::crypt::{KeyService, database_keys::DatabaseKeys};
use rtdb_store::directory::{Cell, Db, Registers};
use rtdb_unit_store::{read_tiers::ReadTiers, cache::BufferPool};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_unit_store::keyrings::{LeaseClock, UnitKeyrings};
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_log::segment_log::SegmentLog;

use crate::{MultiDatabase, MultiOptions};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
use rtdb_unit_store::crypt::lineage::{self, LossLinks};
use rtdb_unit_store::crypt::lineage_secrets::{self, KeyHomeLineageSecrets};
use rtdb_fold_persisted::pages::Successors;

use rtdb_unit_store::custody_due;
mod dispatch;
use rtdb_fold_persisted::ledger::erase_ledger;
mod jobs;

pub(crate) use jobs::DomainJobs;
pub use dispatch::{JobDispatcher, JobPacing, WorkerDirectory};

pub use rtdb_unit_store::crypt::StorageDomain as DomainId;

/// What every database of the domain shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DomainOptions {
    /// Each database's `MultiOptions::drift_micros`: an ordering hint for the Store ordering clock only.
    /// Visibility, expiry, deletion and admission take keeper-witnessed time (`Log::witness`), never this bound.
    pub drift_micros: i64,
    pub limits: rtdb_fold_persisted::table_catalog::Limits,
    pub fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits,
    pub flush_max_age: Duration,
    /// The catalog page cache shared by the domain's opens and job reads on this node.
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    pub runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
    /// How long a control plane waits before another pass over a disposal still in progress.
    pub disposal_pace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub artefact_kinds: Vec<Arc<dyn rtdb_fold_persisted::artefact_contracts::ArtefactKind<PartitionValue>>>,
    pub search_audit: Arc<dyn rtdb_fold_persisted::io::SearchAudit>,
    /// The node's or worker's disk cache, which the domain's units are read through as stored, and through which the
    /// zone's peers it consults; `None` reads every object from the provider.
    pub read_cache: Option<Arc<rtdb_unit_store::disk_cache::DiskCache>>,
    /// The node's plaintext cache (DEC-E6), which the domain's units are kept in once opened; `None` opens every read.
    pub plaintext_cache: Option<Arc<rtdb_unit_store::plaintext_cache::PlaintextCache>>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    /// Each database's `MultiOptions::erase_backlog`; [`crate::DEFAULT_ERASE_BACKLOG`] unless a deployment names one.
    pub erase_backlog: usize,
    pub adapter_erasure: Arc<dyn AdapterErasure>,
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
    pub erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight,
}

pub struct PlacedDomainInputs {
    pub runtime_clock: &'static dyn rtdb_budget::runtime::HostClock,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    pub disposal_pace: Duration,
    pub artefact_kinds: Vec<Arc<dyn rtdb_fold_persisted::artefact_contracts::ArtefactKind<PartitionValue>>>,
    pub search_audit: Arc<dyn rtdb_fold_persisted::io::SearchAudit>,
    pub read_cache: Option<Arc<rtdb_unit_store::disk_cache::DiskCache>>,
    pub plaintext_cache: Option<Arc<rtdb_unit_store::plaintext_cache::PlaintextCache>>,
    pub lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets>,
    pub adapter_erasure: Arc<dyn AdapterErasure>,
    pub erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight,
}

impl DomainOptions {
    pub fn placed(inputs: PlacedDomainInputs) -> Self {
        Self {
            runtime_clock: inputs.runtime_clock,
            drift_micros: 250_000,
            limits: rtdb_fold_persisted::table_catalog::Limits { unpublished_bytes: 256 << 20, l0_files_per_table: 16 },
            fold_meta_limits: rtdb_fold_persisted::meta::FoldMetaLimits::default(),
            flush_max_age: Duration::from_secs(60),
            cache_bytes: 64 << 20,
            memory: inputs.memory,
            buffer_bytes: 256 << 20,
            clock: inputs.clock,
            disposal_pace: inputs.disposal_pace,
            artefact_kinds: inputs.artefact_kinds,
            search_audit: inputs.search_audit,
            read_cache: inputs.read_cache,
            plaintext_cache: inputs.plaintext_cache,
            lineage_secrets: inputs.lineage_secrets,
            adapter_erasure: inputs.adapter_erasure,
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
    page_cache: Arc<rtdb_fold_persisted::pages::PageCache>,
    obligation_sink: Option<Arc<dyn rtdb_store::directory::obligations::ObligationSink>>,
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    /// Where each database's writer advances its masking mark, which its descendants read in place of its ledgers;
    /// without it they list the ledgers on every read.
    masking_marks: Option<erase_ledger::MaskingMarks>,
    directory_registers: Option<Registers>,
    terminal_cell: Option<Cell>,
    reclaim_registers: Registers,
    /// The clock this node's keyrings are leased on, which bounds how long it holds an ancestor's masking mark.
    lease_clock: Arc<dyn LeaseClock>,
    format_gate: Option<Arc<dyn crate::FormatGate>>,
    /// Replaces each database's keeper-witnessed interval as the time timed and funded writes are decided on.
    time_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The keepers' time collection judges pin expiry on, from a witness round of the node's own; `time_witnesses`
    /// judges it where this is not given.
    collection_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The domain's root objects, read from its store and remembered as fork children open, for Logkeeper's `RootFetch`.
    parent_roots: Arc<crate::parent_roots::ParentRoots>,
    collection: Arc<dyn Collection>,
    reclaim_observer: Option<Arc<dyn rtdb_observe::ReclaimObserver>>,
}

/// Whether an adapter erase key already settled before any wake or head check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EraseRecall {
    /// No prior attempt has claimed this key.
    Fresh,
    /// A matching attempt already claimed this key but has not recorded a settled reply yet.
    InFlight,
    /// A matching attempt already settled with this outcome.
    Settled(rtdb_tx::adapter_erase::ErasedRows),
}

/// Orders an adapter erase on the database's writer.
#[async_trait::async_trait]
pub trait AdapterErasure: Send + Sync {
    async fn erase(&self, database: &mut crate::MultiDatabase, request: rtdb_tx::adapter_erase::EraseRows) -> Result<rtdb_tx::adapter_erase::ErasedRows>;

    async fn recall_settled(
        &self, storage: &DomainStorage, database: Uuid, request: &rtdb_tx::adapter_erase::EraseRows,
    ) -> Result<EraseRecall> {
        let _ = (storage, database, request);
        Ok(EraseRecall::Fresh)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisposalStep {
    Gone,
    Deferred,
    Remaining { until: Timestamp },
}

/// The domain's collection and erase passes, as its writers and timers ask for them.
#[async_trait::async_trait]
pub trait Collection: Send + Sync {
    async fn dispose(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep>;

    async fn collect_parked(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()>;
    async fn close_fork_edge(&self, storage: &DomainStorage, parent: &rtdb_log::DatabaseLog, child: Uuid) -> Result<()>;
    async fn audit(&self, storage: &DomainStorage, db: Uuid) -> Result<()>;
    async fn page_unfinished_drop(&self, storage: &DomainStorage, db: Uuid, deadline: Option<Timestamp>);
    async fn page_unread_suspension(&self, storage: &DomainStorage, db: Uuid, end: u64, erase_by: Timestamp);

    /// Deletes what `db`'s roots retired that nothing current in its lineage still reaches.
    async fn collect(
        &self, storage: &DomainStorage, log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes.
    async fn run_erasures(&self, storage: &DomainStorage, issuer: Uuid) -> Result<()>;

    /// Executes every custody key destroy `db`'s fork family owes, and returns the groups of those whose key `db` created.
    async fn discharge_custody_destroys(&self, storage: &DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>>;

    /// The successors the erase jobs recorded that `database`'s heads read its files through, whichever fold metadata
    /// they are at.
    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors>;

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors>;
}

impl DomainStorage {
    /// `keys` holds the domain's token keys; `keyrings` holds the publication keyrings its units are sealed under, and the
    /// lineage keys its custody group keys are sealed under.
    pub fn new(
        domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, keyrings: Arc<UnitKeyrings>, options: DomainOptions,
        collection: Arc<dyn Collection>,
    ) -> Result<Self> {
        let lease_clock = Arc::clone(keyrings.clock());
        let reclaim_registers = Registers::new(Arc::clone(&store) as Arc<dyn rtdb_store::ObjectStore>);
        let families = KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages()));
        let units = UnitStore::new(Arc::clone(&store), keyrings);
        let units = match &options.read_cache {
            Some(cache) => {
                let namespace = ObjectKey::new(format!("domain/{}", domain.as_str()))?;
                units.with_read_tiers(Arc::new(ReadTiers::new(Arc::clone(cache), namespace, store)?))
            }
            None => units,
        };
        let units = match &options.plaintext_cache {
            Some(cache) => units.with_plaintext_cache(Arc::clone(cache)),
            None => units,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(units.clone());
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), options.buffer_bytes, options.runtime_clock));
        let page_cache = crate::page_cache(options.cache_bytes, &options.memory);
        let parent_roots = Arc::new(crate::parent_roots::ParentRoots::cached());
        parent_roots.read_objects(Arc::clone(&store));
        Ok(Self {
            domain, store, keys, options, families, units, buffers, page_cache, obligation_sink: None, due_reporter: None, masking_marks: None, lease_clock, format_gate: None,
            directory_registers: None, terminal_cell: None, time_witnesses: None, collection_witnesses: None, parent_roots, collection,
            reclaim_observer: None, reclaim_registers,
        })
    }

    pub fn with_reclaim_observer(self, observer: Arc<dyn rtdb_observe::ReclaimObserver>) -> Self {
        Self { reclaim_observer: Some(observer), ..self }
    }

    pub fn observe_reclaim_bytes_held_unknown(&self, database: Uuid, bytes: u64) {
        if let Some(observer) = &self.reclaim_observer {
            observer.record_bytes_held_unknown(&database.to_string(), bytes);
        }
    }

    /// Decides timed and funded writes on `witnesses` in place of each database's keeper-witnessed interval: for a
    /// simulation that drives time itself.
    pub fn with_witnesses(self, time_witnesses: Arc<dyn rtdb_log::WitnessSource>) -> Self {
        Self { time_witnesses: Some(time_witnesses), ..self }
    }

    /// The same domain, whose databases opened from here on record `erase_inflight` on each erase: a changed cell bound,
    /// which an erase recorded before it keeps its own.
    pub fn with_erase_inflight(self, erase_inflight: rtdb_fold_persisted::meta::erase_inflight::EraseInflight) -> Self {
        Self { options: DomainOptions { erase_inflight, ..self.options.clone() }, ..self }
    }

    /// The same domain, whose collection judges each database's history pins on a fresh witness from `witnesses`
    /// ([`rtdb_log::KeeperWitness`] over the node's log), so a parked database's expired pin lets its roots go unwoken.
    pub fn with_collection_witnesses(self, witnesses: Arc<dyn rtdb_log::WitnessSource>) -> Self {
        Self { collection_witnesses: Some(witnesses), ..self }
    }


    /// The same domain, whose writers arm `sink` with their obligations before acknowledging a commit that changes them.
    pub fn with_obligation_sink(self, sink: Arc<dyn rtdb_store::directory::obligations::ObligationSink>) -> Self {
        Self { obligation_sink: Some(sink), ..self }
    }

    /// The same domain, whose writers report whole `DueSet`s through `reporter` at commit and seat open (Pass C T16).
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

    pub fn placed_reclaim(&self, database: Uuid) -> Result<rtdb_reclaim::collection::placed::PlacedReclaim<'_>> {
        rtdb_reclaim::collection::placed::PlacedReclaim::open(&self.reclaim_registers, self.keys.as_ref(), self.domain.as_str(), database)
    }

    pub fn fork_staging(&self, database: rtdb_store::directory::Db) -> Result<rtdb_store::directory::registers::fork_staging::ForkStaging> {
        rtdb_store::directory::registers::fork_staging::ForkStaging::new(self.reclaim_registers.objects(), self.domain.as_str(), database)
    }

    pub(crate) fn masking_marks(&self) -> Option<erase_ledger::MaskingMarks> {
        self.masking_marks.clone()
    }

    pub fn with_directory_registers(self, registers: Registers) -> Self {
        Self { directory_registers: Some(registers), ..self }
    }

    pub(crate) fn directory_registers(&self) -> Option<&Registers> {
        self.directory_registers.as_ref()
    }

    pub fn with_terminal_cell(self, cell: Cell) -> Self {
        Self { terminal_cell: Some(cell), ..self }
    }

    pub async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        let Some((registers, cell)) = self.directory_registers().zip(self.terminal_cell.as_ref()) else { return Ok(false) };
        Ok(registers.terminals().terminal(cell, Db(database)).await?
            .is_some_and(|kept| kept.value.retain_until.is_some()
                && kept.value.record.replay().is_some_and(|decision| decision.expected.position == through)))
    }

    pub async fn require_clear_quarantine(&self, log: &rtdb_log::DatabaseLog) -> Result<()> {
        if let Some(registers) = self.directory_registers() {
            registers.quarantines().require_clear(
                &rtdb_store::directory::Cell::new(log.db.cell.as_str()), rtdb_store::directory::Db(log.database()),
            ).await?;
        }
        Ok(())
    }

    /// The same domain, whose writers raise a log's format floor only once `gate` admits it.
    pub fn with_format_gate(self, gate: Arc<dyn crate::FormatGate>) -> Self {
        Self { format_gate: Some(gate), ..self }
    }

    /// The same domain, remembering fork parents' roots in `roots`, which a node shares with the `RootFetch` it
    /// verifies history proofs with, and which reads root objects from this domain's store from now on.
    pub fn with_parent_roots(self, roots: Arc<crate::parent_roots::ParentRoots>) -> Self {
        roots.read_objects(Arc::clone(&self.store));
        Self { parent_roots: roots, ..self }
    }

    /// The domain's roots, as Logkeeper's `RootFetch` reads them: from the domain's store, and those its databases
    /// remembered.
    pub fn parent_roots(&self) -> Arc<crate::parent_roots::ParentRoots> {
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
        Arc::new(BufferPool::new(Arc::clone(&self.store), bytes, self.options.runtime_clock))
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

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn page_cache(&self) -> &Arc<rtdb_fold_persisted::pages::PageCache> { &self.page_cache }

    pub fn options(&self) -> &DomainOptions {
        &self.options
    }

    pub fn collection_clock(&self) -> Option<&Arc<dyn rtdb_log::WitnessSource>> {
        self.collection_witnesses.as_ref().or(self.time_witnesses.as_ref())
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

    /// Destroys the key `owed` names, for every member of its family, once `masked` shows its origin's masking mark
    /// names the revocation that owes it; refuses before that, since a reader meeting the missing key would find nothing
    /// explaining it. Repeatable.
    pub async fn destroy_custody(&self, owed: &custody_due::Owed, masked: &erase_ledger::MaskedThrough) -> Result<()> {
        let destroy = owed.destroy;
        if !masked.covers(destroy.origin, owed.revocation) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/custody-destroy-unmasked", format!(
                "The revocation at {} by {} is not yet named by its masking mark; its key's destroy waits", owed.revocation, destroy.origin)));
        }
        self.families.revoke_custody(destroy.lineage, destroy.origin, destroy.group).await
    }

    async fn open(&self, db_id: Uuid) -> Result<MultiDatabase> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let options = MultiOptions {
            database: db_id,
            runtime_clock: self.options.runtime_clock,
            drift_micros: self.options.drift_micros,
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            memory: Arc::clone(&self.options.memory),
            buffer_budget: Arc::clone(self.buffers.budget()),
            time_witnesses: self.time_witnesses.clone(),
            units: self.units.clone().confined_to(rtdb_budget::kernel::LineageId(founder.into_bytes())),
            domain: self.domain.as_str().to_owned(),
            obligation_sink: self.obligation_sink.clone(),
            due_reporter: self.due_reporter.clone(),
            format_gate: self.format_gate.clone(),
            domain_storage: self.clone(),
            lineage_keys: self.lineage_keys(db_id).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, rtdb_fold_persisted::pages::database_id(db_id)),
            custody_keys: self.families.custody_keys(db_id),
            erase_backlog: self.options.erase_backlog,
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            erase_inflight: self.options.erase_inflight,
            shards: std::num::NonZeroU32::MIN,
        };
        let db_log = SegmentLog::new(db_id).with_record_protection(Arc::new(crate::record_protection::LogRecordProtection {
            keys: self.log_record_keys(db_id, founder), registers: self.directory_registers.clone(),
        }));
        MultiDatabase::open(options, db_log, Arc::clone(&self.options.clock))
    }

    fn log_record_keys(&self, db: Uuid, founder: Uuid) -> rtdb_unit_store::record_payload::RecordKeys {
        rtdb_unit_store::record_payload::RecordKeys::new(Arc::clone(self.units.keys()), rtdb_budget::kernel::LineageId(founder.into_bytes()), db)
    }

    /// A database of `db_id` that writes once [`crate::SeatLifecycle::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the writer capability in `Won` is the only way it appends.
    pub async fn writer_database(&self, db_id: Uuid) -> Result<MultiDatabase> {
        let database = self.open(db_id).await?;
        database.create_keys().await?;
        Ok(database)
    }

    /// A reader of `db_id` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no segment to read from.
    pub async fn reader_database(&self, db_id: Uuid) -> Result<MultiDatabase> {
        self.open(db_id).await
    }

    pub(crate) async fn stage_fork_filter(
        &self, database: Uuid, parent: Uuid, at: logkeeper_contract::Lsn, filter: &rtdb_value::lineage::ForkFilter,
    ) -> Result<([u8; 32], bytes::Bytes)> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), parent).await?;
        self.log_record_keys(database, founder).stage_fork_filter(rtdb_log::frame_header::FrameAddress::birth(at), filter).await
    }

    pub async fn open_staged_fork_filter(
        &self, database: Uuid, fork: &rtdb_fold_persisted::placed_roots::ForkRoot,
    ) -> Result<Option<rtdb_value::lineage::ForkFilter>> {
        use rtdb_log::frame_header::fork_filter_digest;

        let Some(image) = fork.filtered_child(fork.parent, database) else { return Ok(None); };
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let at = rtdb_log::segment_log::next(logkeeper_contract::Lsn(fork.at))?;
        let opening = self.log_record_keys(database, founder).open_staged_fork_filter(rtdb_log::frame_header::FrameAddress::birth(at), &image.sealed_filter).await?;
        let Some(opening) = opening else { return Ok(None); };
        if fork_filter_digest(&opening.salt, &opening.filter)? != image.filter_digest {
            return Err(rtdb_log::seal_pack::malformed());
        }
        Ok(Some(opening.filter))
    }

    pub async fn open_fork_filter(&self, log: &rtdb_log::DatabaseLog) -> Result<Option<rtdb_log::frame_header::ForkFilterOpening>> {
        let Some((birth, ciphertext)) = log.fork_birth_ciphertext().await? else { return Ok(None); };
        let database = log.database();
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), database).await?;
        let protection = crate::record_protection::LogRecordProtection {
            keys: self.log_record_keys(database, founder), registers: self.directory_registers.clone(),
        };
        let at = birth.witness.genesis.base;
        let frame = &birth.frame.opening;
        let Some((payload, rtdb_format::log_record::Record::Forked { filter: Some(filter), .. }, _)) =
            protection.open_payload(at, frame, &frame.commitment()?, &ciphertext).await?
        else { return Ok(None); };
        let header = frame.header.birth.as_ref().and_then(rtdb_log::frame_header::FrameBirth::forked)
            .ok_or_else(rtdb_log::seal_pack::malformed)?;
        payload.fork_filter_opening(filter, header).map(Some)
    }

    /// Opens a database for reads from the supplied head, with an optional retained root for replay.
    pub async fn reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &dyn ObjectStore, opening: Option<rtdb_fold_persisted::placed_roots::ColdRoot>,
    ) -> Result<MultiDatabase> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_database(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, root_store, opening, crate::multi::seat::ReadHead::Latest).await?;
        Ok(database)
    }

    /// Opens a read-only database at a head register's cut, including the fenced prefix of an awake head.
    pub async fn recorded_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<MultiDatabase> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_database(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, self.store.as_ref(), None, crate::multi::seat::ReadHead::Recorded).await?;
        Ok(database)
    }

    /// Opens a read-only database at a checked terminal `Head::End` with a retained root, refreshing all lineage
    /// erase and custody revocation masks before returning.
    pub async fn sealed_reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<MultiDatabase> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_database(log.database()).await?;
        database.seat_lifecycle().open_sealed_reader(log, head).await?;
        Ok(database)
    }

    /// Records the destroy of the key of `group`, which `origin` created and revoked at position `revocation`, as owed by
    /// `db_id`'s fork family by `deadline`; repeatable. Collection executes it whatever becomes of `db_id` or `origin`.
    pub(crate) async fn owe_custody_destroy(
        &self, db_id: Uuid, origin: Uuid, group: [u8; 16], revocation: u64, deadline: Timestamp,
    ) -> Result<()> {
        let lineage = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let destroy = custody_due::OwedDestroy { lineage, origin, group };
        custody_due::owe(self.store.as_ref(), custody_due::Owed { destroy, revocation, deadline }).await
    }

    /// Whether `db_id` is disposed: a tombstone under `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        rtdb_unit_store::disposal::disposed(self.store.as_ref(), db_id).await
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

    /// A declared-loss successor can wake only once the checked `End` of the database it succeeds
    /// ([`rtdb_fold_persisted::placed_roots::ColdRoot::lost`]) names `database` as its successor.
    pub fn admits_cold_root(&self, database: Uuid, root: &rtdb_fold_persisted::placed_roots::ColdRoot, lost_end: Option<Uuid>) -> bool {
        root.lost().is_none() || lost_end == Some(database)
    }

    pub fn job_builder(&self) -> impl rtdb_maintenance::jobs::JobBuilder + '_ {
        DomainJobs(self)
    }

    /// Serves the domain's workers' side of the job protocol (`rtdb_maintenance::jobs`) on `listener` until `cancel`.
    /// `tls` requires and verifies each peer's certificate; every connection is a writer of this domain's databases.
    pub async fn serve_jobs(
        &self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken,
    ) -> Result<()> {
        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
        let worker = self.job_builder();
        let mut connections = futures::stream::FuturesUnordered::new();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                Some(()) = futures::StreamExt::next(&mut connections), if !connections.is_empty() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let (acceptor, worker, cancel) = (acceptor.clone(), &worker, &cancel);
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

    pub async fn audit_collection(&self, db: Uuid) -> Result<()> {
        self.collection.audit(self, db).await
    }

    pub async fn page_unfinished_drop(&self, db: Uuid, deadline: Option<Timestamp>) {
        self.collection.page_unfinished_drop(self, db, deadline).await
    }

    pub async fn page_unread_suspension(&self, db: Uuid, end: u64, erase_by: Timestamp) {
        self.collection.page_unread_suspension(self, db, end, erase_by).await
    }

    /// Asks the domain's [`Collection`] to collect the database of `log`.
    pub(crate) async fn collect(
        &self, log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> Result<()> {
        self.collection.collect(self, log, head).await
    }

    /// Asks the domain's [`Collection`] to run the erase jobs `issuer`'s erase ledger owes.
    pub async fn run_erasures(&self, issuer: Uuid) -> Result<()> {
        self.collection.run_erasures(self, issuer).await
    }

    /// Recalls a settled adapter erase outcome under `request`'s key and exact retry digest without waking `db`.
    pub async fn recall_settled_erase(&self, db: Uuid, request: &rtdb_tx::adapter_erase::EraseRows) -> Result<EraseRecall> {
        self.options.adapter_erasure.recall_settled(self, db, request).await
    }

    /// Asks the domain's [`Collection`] to execute the custody key destroys `db`'s fork family owes; returns the groups of
    /// those whose key `db` created.
    pub(crate) async fn discharge_custody_destroys(&self, db: Uuid) -> Result<Vec<[u8; 16]>> {
        self.collection.discharge_custody_destroys(self, db).await
    }

    /// Asks the domain's [`Collection`] for the successors `database`'s heads read its files through.
    pub(crate) fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.collection.followed_successors(store, units, database)
    }
}
