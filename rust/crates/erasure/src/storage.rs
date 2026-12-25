//! Passive storage context consumed by the erasure, collection, and disposal executors.
//!
//! `rtdb-erasure` depends only on storage, index, maintenance, and `rtdb-reclaim`, never on
//! `rtdb-writer` or `rtdb-tx` (Pass D §1.2, §3.1, §3.2).

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Head, Versioned};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{BaseHead, HeadExtension, catalog::{BoundedCatalog, PageCache}, history::DbHead};
use rtdb_erase_ledger::{erase_ledger::{self, ActiveErases, MaskingMarks}, failed_read::FailedRead, settled::NamedDeadlines};
use rtdb_keys::lineage::{ErasedPlaces, ErasedRows, LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_log::{DatabaseLog, deadline::{CopyBasis, EndedCopies, ReviewedCopies}, restorable_floor::RestorableFloor};
use rtdb_observe::IncidentSink;
use rtdb_log::terminal_register::Registers;
use rtdb_store::{register::Db, fork_upload::staging::ForkStaging};
use rtdb_keys::{KeyService, StorageDomain};
use rtdb_unit_store::{cache::BufferPool, retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};
use rtdb_lineage::{lineage, lineage_secrets::KeyHomeLineageSecrets};
use rtdb_value::{error::Result, lapse::WitnessedLower, timestamp::Timestamp};
use uuid::Uuid;

use crate::{passes::erasure::ErasureIncident, pending_retirements::PendingRetirements};

/// What one disposal step reported to the cell's due runner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisposalStep {
    Gone,
    Deferred,
    Remaining { until: Timestamp },
}

/// Narrow port for host-owned parked-floor and terminal-retention queries during collection and erasure.
#[async_trait::async_trait]
pub trait ParkedFloorReader: Send + Sync {
    async fn retention_floor(
        &self,
        log: &DatabaseLog,
        head: &Versioned<Head>,
        witnessed: WitnessedLower,
    ) -> Result<RestorableFloor>;

    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool>;
}

/// Domain options consumed by the erasure, collection, and disposal executors.
#[derive(Clone)]
pub struct ErasureOptions {
    pub cache_bytes: u64,
    pub memory: Arc<MemoryBudget>,
    pub buffer_bytes: usize,
    pub monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    pub wall: Arc<dyn logkeeper_contract::effects::WallClock>,
    pub disposal_pace: Duration,
    pub lineage_secrets: Arc<dyn LineageSecrets>,
    pub erase_audit_pages: usize,
}

/// Passive storage handle for collection, disposal, and physical erasure passes.
#[derive(Clone)]
pub struct ErasureStorage {
    frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    head_codec: &'static dyn HeadExtension,
    domain: StorageDomain,
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    options: ErasureOptions,
    families: KeyHomeLineageSecrets,
    units: UnitStore,
    reclaim_registers: Registers,
    masking_marks: Option<MaskingMarks>,
    retirement_windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>,
    pending_retirements: Arc<PendingRetirements>,
    incidents: Arc<dyn IncidentSink>,
    parked_floor: Arc<dyn ParkedFloorReader>,
    object_retirement: ObjectRetirement,
    deadline_copies: Option<Arc<dyn DeadlineCopies>>,
}

/// The stored copies of a database's row deadlines outside its pages: timer payloads, fired entries and superseded index
/// pages. Each holds its row's key.
#[async_trait::async_trait]
pub trait DeadlineCopies: Send + Sync {
    /// Clears every copy whose deadline ended and answers what is left. `basis` is the history `database` still
    /// answers from with the places of the rows its erase ended, or the record that nothing reads it again.
    async fn clear_ended(
        &self, cell: &str, database: Uuid, log: Option<&DatabaseLog>, basis: CopyBasis<&ErasedPlaces>,
    ) -> Result<ReviewedCopies>;

    /// Whether the database of `log` has a deadline of a row that `erased` names. One without a head is not known.
    async fn holds_deadline_of(&self, cell: &str, log: &DatabaseLog, erased: &ErasedRows) -> Result<NamedDeadlines>;
}

impl ErasureStorage {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        domain: StorageDomain,
        store: Arc<UnitStore>,
        keys: Arc<dyn KeyService>,
        options: ErasureOptions,
        families: KeyHomeLineageSecrets,
        units: UnitStore,
        reclaim_registers: Registers,
        incidents: Arc<dyn IncidentSink>,
        parked_floor: Arc<dyn ParkedFloorReader>,
        object_retirement: ObjectRetirement,
    ) -> Self {
        let pending_retirements = Arc::new(PendingRetirements::new(Arc::clone(&options.wall)));
        Self {
            frame_facts: &rtdb_history::frame_facts::AlignedFacts,
            head_codec: &BaseHead,
            domain,
            store,
            keys,
            options,
            families,
            units,
            reclaim_registers,
            masking_marks: None,
            retirement_windows: None,
            pending_retirements,
            incidents,
            parked_floor,
            object_retirement,
            deadline_copies: None,
        }
    }

    /// The same passes over a store that ships to `copies`, as a node with a recovery region opens it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn shipping_to(mut self, copies: impl rtdb_unit_store::unit_store::RecoveryCopies + Clone + 'static) -> Self {
        self.store = Arc::new(self.store.as_ref().clone().with_recovery_history(copies.clone()));
        self.units = self.units.with_recovery_history(copies);
        self
    }

    pub fn with_frame_facts(mut self, facts: &'static dyn rtdb_history::frame_facts::FrameFacts) -> Self {
        self.frame_facts = facts;
        self
    }

    pub fn with_head_codec(mut self, codec: &'static dyn HeadExtension) -> Self {
        self.head_codec = codec;
        self
    }

    pub(crate) fn head_codec(&self) -> &'static dyn HeadExtension { self.head_codec }

    pub(crate) fn open_head(&self, catalog: &BoundedCatalog) -> Result<Option<DbHead>> {
        catalog.head_image_with(self.head_codec, &self.head_codec.inventory()?)
    }

    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.frame_facts
    }

    /// The deployment's row-deadline copies. Without them no erase or disposal waits for one, so a deployment that keeps
    /// timers names them.
    pub fn with_deadline_copies(mut self, copies: Option<Arc<dyn DeadlineCopies>>) -> Self {
        self.deadline_copies = copies;
        self
    }

    pub(crate) fn keeps_deadline_copies(&self) -> bool { self.deadline_copies.is_some() }

    /// Clears the row keys `database`'s ended deadlines left outside its pages ([`DeadlineCopies`]), and tells an operator of
    /// each root of the deadline index that has to go and does not open.
    pub(crate) async fn clear_ended_deadlines(
        &self, cell: &str, database: Uuid, log: Option<&DatabaseLog>, basis: CopyBasis<&ErasedPlaces>,
    ) -> Result<EndedCopies> {
        let Some(copies) = &self.deadline_copies else { return Ok(EndedCopies::Cleared) };
        let ReviewedCopies { left, damaged } = copies.clear_ended(cell, database, log, basis).await?;
        for root in damaged {
            ErasureIncident::ObjectUnsettled { database, object: rtdb_blob::key::ObjectKey::new(root)? }.raise(self.incidents.as_ref());
        }
        Ok(left)
    }

    /// [`DeadlineCopies::holds_deadline_of`]. A deployment without row deadlines has none.
    pub(crate) async fn holds_deadline_of(&self, cell: &str, log: &DatabaseLog, erased: &ErasedRows) -> Result<NamedDeadlines> {
        let Some(copies) = &self.deadline_copies else { return Ok(NamedDeadlines::Free) };
        copies.holds_deadline_of(cell, log, erased).await
    }

    pub fn with_masking_marks(mut self, marks: Option<MaskingMarks>) -> Self {
        self.masking_marks = marks;
        self
    }

    pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>) -> Self {
        self.retirement_windows = windows;
        self
    }

    pub(crate) fn retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::EnabledRetirement> {
        self.retirement_windows
    }

    /// Where the node's metrics read which erases wait for their retirement. Without it each storage counts for itself.
    pub fn with_pending_retirements(mut self, pending: Arc<PendingRetirements>) -> Self {
        self.pending_retirements = pending;
        self
    }

    pub(crate) fn pending_retirements(&self) -> &PendingRetirements { &self.pending_retirements }

    pub(crate) fn masking_marks(&self) -> Option<&MaskingMarks> {
        self.masking_marks.as_ref()
    }

    pub(crate) fn purge_archive(&self) -> Option<rtdb_erase_ledger::purge_archive::PurgeArchive<'_>> {
        self.masking_marks.as_ref().map(|marks| marks.purge_archive(self.store.as_ref()))
    }

    pub(crate) async fn purge_positions(&self, issuer: Uuid) -> Result<(Vec<u64>, bool)> {
        if let Some(marks) = &self.masking_marks {
            return marks.purge_positions(self.store.as_ref(), issuer).await;
        }
        Ok((erase_ledger::unmarked_positions(self.store.as_ref(), self.domain_name(), issuer).await?, false))
    }

    /// The active erases of `issuer`, for a decision that takes an erase the ledger does not name as finished. A disposal
    /// deletes the entries under a mark that stays, so an entry may be missing once its sweep may have begun. Any other
    /// missing entry is raised as [`ErasureIncident::LedgerShort`] each time it is met, and the caller has to hold.
    ///
    /// The ledger is listed first: a sweep that deleted an entry before the listing began before these reads, and what they
    /// show of it lasts.
    pub(crate) async fn active_erases(&self, issuer: Uuid) -> Result<ActiveErases> {
        let read = erase_ledger::active_erases(self.store.as_ref(), self.domain_name(), self.masking_marks(), issuer).await;
        let mut active = self.told_of_ledger(issuer, read)?;
        if active.short.is_some() && ledger_sweep_begun(self.store.as_ref(), issuer).await? { active.short = None; }
        if let Some(refused) = &active.short {
            ErasureIncident::LedgerShort {
                issuer, code: refused.code.name.to_owned(), refusal: refused.message.clone().unwrap_or_default(),
            }.raise(self.incidents());
        }
        Ok(active)
    }

    /// Whether the masking mark of the ended `issuer` is gone, and raises [`ErasureIncident::LedgerShort`] where it is. Its ledger
    /// can be gone with it, so [`Self::active_erases`] finds nothing that tells of an erase.
    ///
    /// An end closes the mark before its disposal is admitted, also where no erase was ever written, and nothing removes a closed
    /// mark. So once a disposal is admitted, a missing mark was lost. Before that it may never have been written, and `false` is
    /// all that can be said. A child that was never born has none.
    pub(crate) async fn lost_closed_mark(&self, issuer: Uuid) -> Result<bool> {
        let Some(marks) = self.masking_marks() else { return Ok(false) };
        let store = self.store.as_ref();
        let ending = CollectionRecords::new(store).stored_ending(issuer).await?.map(|ended| ended.ending());
        if ending.is_none_or(|ending| ending == DisposalEnd::Unborn)
            || marks.is_registered(issuer).await?
            || ledger_sweep_begun(store, issuer).await?
        {
            return Ok(false);
        }
        ErasureIncident::LedgerShort {
            issuer, code: rtdb_erase_ledger::errors::MASKING_MARK_MISSING.name.to_owned(),
            refusal: "The database ended, and the masking mark that its end closed is gone. Nobody can say which erases it issued".to_owned(),
        }.raise(self.incidents());
        Ok(true)
    }

    /// Answers a `read` of the ledger of `issuer`, and raises [`ErasureIncident::LedgerShort`] where it met damage or an object
    /// that this build does not understand. No retry of this build ends either, and the work that asked waits for it.
    pub(crate) fn told_of_ledger<T>(&self, issuer: Uuid, read: Result<T>) -> Result<T> {
        read.inspect_err(|error| {
            if error.code != rtdb_erase_ledger::errors::ERASE_LEDGER && FailedRead::of(error) != FailedRead::Lost { return; }
            ErasureIncident::LedgerShort {
                issuer, code: error.code.name.to_owned(), refusal: error.message.clone().unwrap_or_default(),
            }.raise(self.incidents());
        })
    }

    /// Raises [`ErasureIncident::LedgerSilent`] while the loss that a writer of `issuer` stored over a ledger that read as
    /// empty is not settled, and answers whether it did. An erase that is entered later does not settle it: the descendants
    /// still miss the older one. The writer that finds the entry again does, and so does a person who removes the record.
    pub(crate) async fn raise_silent_ledger(&self, issuer: Uuid) -> Result<bool> {
        let lost = lineage::lost_mark::LostMark::of(self.store.as_ref(), issuer).await?;
        let Some(position) = lost.and_then(|lost| lost.unsettled_silence()) else { return Ok(false) };
        // Neither a sweep nor descendants that cannot be read hide the loss. The largest family has the most readers at risk.
        if ledger_sweep_begun(self.store.as_ref(), issuer).await.unwrap_or(false) { return Ok(false); }
        let descendants = CollectionRecords::new(self.store.as_ref()).living_descendants(issuer).await.map_err(|error| error.to_string());
        ErasureIncident::LedgerSilent { issuer, position, descendants }.raise(self.incidents());
        Ok(true)
    }

    pub fn object_retirement(&self) -> &ObjectRetirement {
        &self.object_retirement
    }

    pub fn domain(&self) -> StorageDomain {
        self.domain.clone()
    }

    pub fn domain_name(&self) -> &str {
        self.domain.as_str()
    }

    pub fn store(&self) -> &Arc<UnitStore> {
        &self.store
    }

    pub fn keys(&self) -> &Arc<dyn KeyService> {
        &self.keys
    }

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn options(&self) -> &ErasureOptions {
        &self.options
    }

    pub fn families(&self) -> &KeyHomeLineageSecrets {
        &self.families
    }

    pub fn incidents(&self) -> &dyn IncidentSink {
        self.incidents.as_ref()
    }

    pub fn unshared_buffers(&self, bytes: usize) -> Arc<BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), bytes, Arc::clone(&self.options.monotonic)))
    }

    pub async fn lineage_keys(&self, db_id: Uuid) -> Result<LineageKeys> {
        LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await
    }

    pub async fn object_names(&self, db_id: Uuid) -> Result<ObjectNameKey> {
        Ok(self.lineage_keys(db_id).await?.object_names().clone())
    }

    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        CollectionRecords::new(self.store.as_ref()).is_disposed(db_id).await
    }

    pub fn fork_staging(&self, database: Db) -> Result<ForkStaging> {
        ForkStaging::new(self.reclaim_registers.objects(), self.domain.as_str(), database)
    }

    pub async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        self.parked_floor.retains_terminal_root(database, through).await
    }

    pub(crate) async fn parked_retention_floor(
        &self,
        log: &DatabaseLog,
        head: &Versioned<Head>,
        witnessed: WitnessedLower,
    ) -> Result<RestorableFloor> {
        self.parked_floor.retention_floor(log, head, witnessed).await
    }
}

/// A catalog page cache of one pass, charged to its memory. A pass over a large domain runs long, so its pages age too.
pub(crate) fn page_cache(options: &ErasureOptions) -> Arc<PageCache> {
    let limit = usize::try_from(options.cache_bytes).unwrap_or(usize::MAX);
    PageCache::funding_reads_from(options.memory.scope_with_limit(limit), Arc::clone(&options.memory))
        .ageing(Arc::clone(&options.monotonic))
}

/// Whether a disposal of `issuer` may have deleted entries of its ledger. The sweep follows both a recorded admission and
/// [`lineage::close_to_children`], and neither is taken back, so a sweep that stopped halfway answers the same. The
/// closed register alone does not say it: `lineage::close_to_readers` closes it while relatives still read the ledger.
/// The admission is read first: a disposal removes its last record of it only after the id is spent.
/// `RTDB.Erase.LedgerCount.a_finished_erase_is_owed_to_nobody` proves that both together are enough.
pub(crate) async fn ledger_sweep_begun(store: &UnitStore, issuer: Uuid) -> Result<bool> {
    let admitted = CollectionRecords::new(store).disposal_admitted(issuer).await?;
    let lineage = lineage::lineage(store, issuer).await?;
    Ok(lineage.is_spent() || (admitted && lineage.is_closed_and_free()))
}
