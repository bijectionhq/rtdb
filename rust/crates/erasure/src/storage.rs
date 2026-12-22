//! Passive storage context consumed by the erasure, collection, and disposal executors.
//!
//! `rtdb-erasure` depends only on storage, index, maintenance, and `rtdb-reclaim`, never on
//! `rtdb-writer` or `rtdb-tx` (Pass D §1.2, §3.1, §3.2).

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Head, Versioned};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{BaseHead, HeadExtension, catalog::{BoundedCatalog, PageCache}, history::DbHead};
use rtdb_erase_ledger::erase_ledger::{self, MaskingMarks};
use rtdb_keys::lineage::{ErasedPlaces, LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_log::{DatabaseLog, deadline::{EndedCopies, KeptHistory}, restorable_floor::RestorableFloor};
use rtdb_observe::IncidentSink;
use rtdb_log::terminal_register::Registers;
use rtdb_store::{register::Db, fork_upload::staging::ForkStaging};
use rtdb_keys::{KeyService, StorageDomain};
use rtdb_unit_store::{cache::BufferPool, retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_lineage::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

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
        witnessed: Timestamp,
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
    pub erase_ledger_bytes: u64,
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
    incidents: Arc<dyn IncidentSink>,
    parked_floor: Arc<dyn ParkedFloorReader>,
    object_retirement: ObjectRetirement,
    deadline_copies: Option<Arc<dyn DeadlineCopies>>,
}

/// The stored copies of a database's row deadlines outside its pages: timer payloads, fired entries and superseded index
/// pages. Each holds its row's key.
#[async_trait::async_trait]
pub trait DeadlineCopies: Send + Sync {
    /// Clears every copy whose deadline ended and answers what is left. `kept` is the history `database` still answers
    /// from and the places of the rows its erase ended, `None` once nothing reads it again.
    async fn clear_ended(
        &self, database: Uuid, log: Option<&DatabaseLog>, kept: Option<(KeptHistory, &ErasedPlaces)>,
    ) -> Result<EndedCopies>;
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
            incidents,
            parked_floor,
            object_retirement,
            deadline_copies: None,
        }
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

    /// Clears the row keys `database`'s ended deadlines left outside its pages ([`DeadlineCopies`]).
    pub(crate) async fn clear_ended_deadlines(
        &self, database: Uuid, log: Option<&DatabaseLog>, kept: Option<(KeptHistory, &ErasedPlaces)>,
    ) -> Result<EndedCopies> {
        match &self.deadline_copies {
            Some(copies) => copies.clear_ended(database, log, kept).await,
            None => Ok(EndedCopies::Cleared),
        }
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
        witnessed: Timestamp,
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
