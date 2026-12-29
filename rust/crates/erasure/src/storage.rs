//! Passive storage context consumed by the erasure, collection, and disposal executors.
//!
//! `rtdb-erasure` depends only on storage, index and `rtdb-reclaim`, never on `rtdb-maintenance`,
//! `rtdb-writer` or `rtdb-tx` (Pass D §1.2, §3.1, §3.2).

#[path = "storage_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod storage_step;

use std::{sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{BaseHead, HeadExtension, catalog::{BoundedCatalog, PageCache}, domain_reclaim::PassResources, history::DbHead};
use rtdb_erase_ledger::erase_ledger::{self, MaskingMarks};
use rtdb_keys::lineage::{LineageKeys, LineageSecrets, ObjectNameKey};
use rtdb_fold_persisted::restorable_floor::RestorableFloor;
use rtdb_log::{DurableRoot, RtdbLog};
use rtdb_writer_retention::standing::Standings;
use rtdb_observe::IncidentSink;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_keys::KeyService;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_unit_store::{cache::BufferPool, lineage, retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_unit_store::birth_records::StorageKeys;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_domain::lapse::WitnessedLower};
use uuid::Uuid;

use crate::pending_retirements::PendingRetirements;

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
        log: &dyn RtdbLog,
        database: Uuid,
        root: &DurableRoot,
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
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub wall: Arc<dyn bijection_effects::WallClock>,
    pub disposal_pace: Duration,
    pub lineage_secrets: Arc<dyn LineageSecrets>,
    pub erase_audit_pages: usize,
}

impl ErasureOptions {
    /// The settings of a domain whose passes share `resources` with its writers.
    pub fn new(resources: PassResources, disposal_pace: Duration, erase_audit_pages: usize) -> Self {
        let PassResources { cache_bytes, memory, buffer_bytes, monotonic, wall, lineage_secrets } = resources;
        Self { cache_bytes, memory, buffer_bytes, monotonic, wall, disposal_pace, lineage_secrets, erase_audit_pages }
    }
}

/// Passive storage handle for collection, disposal, and physical erasure passes.
#[derive(Clone)]
pub struct ErasureStorage {
    frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    head_codec: &'static dyn HeadExtension,
    domain: StorageDomain,
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    options: ErasureOptions,
    families: StorageKeys,
    units: UnitStore,
    reclaim_registers: rtdb_store::register::RegisterStore,
    masking_marks: Option<MaskingMarks>,
    retirement_windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>,
    pending_retirements: Arc<PendingRetirements>,
    incidents: Arc<dyn IncidentSink>,
    parked_floor: Arc<dyn ParkedFloorReader>,
    object_retirement: ObjectRetirement,
    standings: Arc<dyn Standings>,
}

impl ErasureStorage {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        domain: StorageDomain,
        store: Arc<UnitStore>,
        keys: Arc<dyn KeyService>,
        options: ErasureOptions,
        families: StorageKeys,
        units: UnitStore,
        reclaim_registers: rtdb_store::register::RegisterStore,
        incidents: Arc<dyn IncidentSink>,
        parked_floor: Arc<dyn ParkedFloorReader>,
        object_retirement: ObjectRetirement,
        standings: Arc<dyn Standings>,
    ) -> Self {
        let pending_retirements = Arc::new(PendingRetirements::new(Arc::clone(&options.wall)));
        Self {
            frame_facts: &rtdb_frame_evidence::frame_facts::AlignedFacts,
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
            standings,
        }
    }

    /// The same passes over a store that ships to `copies`, as a node with a recovery region opens it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn shipping_to(mut self, copies: impl rtdb_unit_store::unit_store::RecoveryCopies + Clone + 'static) -> Self {
        self.store = Arc::new(self.store.as_ref().clone().with_recovery_history(copies.clone()));
        self.units = self.units.with_recovery_history(copies);
        self
    }

    pub fn with_frame_facts(mut self, facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts) -> Self {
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

    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.frame_facts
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
        storage_step::archive_inputs(self.masking_marks(), self.store.as_ref()).map(|(marks, store)| marks.purge_archive(store))
    }

    pub(crate) async fn purge_positions(&self, issuer: Uuid) -> Result<(Vec<u64>, bool)> {
        match storage_step::purge_source(self.masking_marks(), self.domain_name()) {
            Ok(marks) => marks.purge_positions(self.store.as_ref(), issuer).await,
            Err(domain) => erase_ledger::unmarked_positions(self.store.as_ref(), domain, issuer).await.map(storage_step::unmarked),
        }
    }

    /// What the cell records of each database of the domain.
    pub(crate) fn standings(&self) -> &dyn Standings { self.standings.as_ref() }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_standings(&self, standings: Arc<dyn Standings>) -> Self {
        Self { standings, ..self.clone() }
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

    pub fn families(&self) -> &StorageKeys {
        &self.families
    }

    pub fn incidents(&self) -> &dyn IncidentSink {
        self.incidents.as_ref()
    }

    /// [`Self::incidents`] for work on another thread.
    pub(crate) fn shared_incidents(&self) -> Arc<dyn IncidentSink> {
        Arc::clone(&self.incidents)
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

    pub async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        self.parked_floor.retains_terminal_root(database, through).await
    }

    pub(crate) async fn parked_retention_floor(
        &self,
        log: &dyn RtdbLog,
        database: Uuid,
        root: &DurableRoot,
        witnessed: WitnessedLower,
    ) -> Result<RestorableFloor> {
        self.parked_floor.retention_floor(log, database, root, witnessed).await
    }
}

/// A catalog page cache of one pass, charged to its memory. A pass over a large domain runs long, so its pages age too.
pub(crate) fn page_cache(options: &ErasureOptions) -> Arc<PageCache> {
    let limit = usize::try_from(options.cache_bytes).unwrap_or(usize::MAX);
    let cache = PageCache::funding_reads_from(options.memory.scope_with_limit(limit), Arc::clone(&options.memory));
    drop(rtdb_effects::task::spawn(cache.ageing(Arc::clone(&options.monotonic))));
    cache
}

/// Whether a disposal of `issuer` may have deleted entries of its ledger. The sweep follows both a recorded admission and
/// [`lineage::close_to_children`], and neither is taken back, so a sweep that stopped halfway answers the same. The
/// closed register alone does not say it: `lineage::close_to_readers` closes it while relatives still read the ledger.
/// The admission is read first: a disposal removes its last record of it only after the id is spent.
/// `RTDB.Erase.LedgerCount.a_finished_erase_is_owed_to_nobody` proves that both together are enough.
pub(crate) async fn ledger_sweep_begun(store: &UnitStore, issuer: Uuid) -> Result<bool> {
    let admitted = CollectionRecords::new(store).disposal_admitted(issuer).await?;
    let lineage = lineage::lineage(store, issuer).await?;
    Ok(crate::overlooked::sweep_begun(lineage.is_spent(), admitted, lineage.is_closed_and_free()))
}

#[cfg(test)]
mod page_cache_tests {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    use bijection_effects::{Monotonic, Pause, Tick};
    use rtdb_fold_persisted::catalog::PAGE_AGE;

    use super::*;

    /// Every wait on this clock is over at once, and the time that it asked for has passed.
    struct Hurried {
        origin: Tick,
        millis: AtomicU64,
    }

    impl Hurried {
        fn elapsed(&self) -> Duration { Duration::from_millis(self.millis.load(SeqCst)) }
    }

    impl Monotonic for Hurried {
        fn now(&self) -> Tick { self.origin.saturating_add(self.elapsed()) }
        fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
            let asked = deadline.saturating_duration_since(self.now());
            self.millis.fetch_add(u64::try_from(asked.as_millis()).unwrap(), SeqCst);
            Box::pin(tokio::task::yield_now())
        }
        fn yield_now(&self) -> Pause<'_> { Box::pin(tokio::task::yield_now()) }
        fn cooperate(&self) -> Pause<'_> { self.yield_now() }
    }

    #[tokio::test]
    async fn the_page_cache_of_a_pass_ages_until_the_pass_drops_it() {
        let hurried = Arc::new(Hurried { origin: rtdb_effects::system::monotonic().now(), millis: AtomicU64::new(0) });
        let clock: Arc<dyn Monotonic> = hurried.clone();
        let options = ErasureOptions {
            cache_bytes: 1 << 20,
            memory: MemoryBudget::new(64 << 20),
            buffer_bytes: 1 << 20,
            monotonic: clock,
            wall: rtdb_effects::system::wall(),
            disposal_pace: Duration::from_secs(60),
            lineage_secrets: Arc::new(rtdb_keys::memory::FixedLineageSecret),
            erase_audit_pages: 1024,
        };
        let cache = page_cache(&options);
        for _ in 0..8 { tokio::task::yield_now().await; }
        assert!(hurried.elapsed() >= 2 * PAGE_AGE, "the cache ages for as long as somebody holds it");
        drop(cache);
        for _ in 0..4 { tokio::task::yield_now().await; }
        let ended = hurried.elapsed();
        for _ in 0..4 { tokio::task::yield_now().await; }
        assert_eq!(hurried.elapsed(), ended, "nothing ages a cache that is gone");
        assert_eq!(Arc::strong_count(&hurried), 2);
    }
}
