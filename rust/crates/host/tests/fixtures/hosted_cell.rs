//! Host probes and maintenance controls over the shared in-memory cell.

use std::sync::Arc;

use rtdb_cell::{
    maintenance::due_store::DueStore,
    test_support::{cell_logs::CellLogs, hosted_cell::{HostedCell as TestCell, HostedCellSetup}, keepers::CellKeepers},
};
use rtdb_keys::{keyrings::UnitKeyrings, memory::ManualLeaseClock};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::DatabaseSettings;
use uuid::Uuid;
use rtdb_budget::memory::MemoryBudget;

pub const DEFAULT_MEMORY_BYTES: usize = 64 << 20;

/// How far [`HostedCell::witness_before`] stays below the time that it is given. The clocks go on while a test runs.
const BEFORE: i64 = 1_000_000;

pub struct HostedCell {
    cell: TestCell,
    registers: DueStore,
}

impl std::ops::Deref for HostedCell {
    type Target = TestCell;

    fn deref(&self) -> &TestCell { &self.cell }
}

impl HostedCell {
    /// A cell whose writers stamp transactions with `clock`.
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>) -> Self {
        Self::with_memory(clock, DEFAULT_MEMORY_BYTES)
    }

    pub fn with_memory(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, memory_bytes: usize) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, memory_bytes, None)
    }

    pub fn with_merge_config(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        memory_bytes: usize,
        merge_config: rtdb_maintenance::MergeConfig,
    ) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, memory_bytes, Some(merge_config))
    }

    /// A cell every node of which counts the time of `effects`. Its keepers count that of the runtime.
    pub fn simulated(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        effects: &rtdb_effects::Effects,
        memory_bytes: usize,
        merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings_on(lease.clone(), rtdb_keys::keyrings::key_runtime(effects)).expect("a key home in memory opens");
        Self::configured(clock, effects, lease, keyrings, memory_bytes, merge_config)
    }

    pub fn with_keyrings(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
        lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>,
    ) -> Self {
        Self::configured(clock, &rtdb_effects::system::effects(), lease, keyrings, DEFAULT_MEMORY_BYTES, None)
    }

    fn configured(
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, effects: &rtdb_effects::Effects, lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>, memory_bytes: usize, merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        // A sparse page and its aggregate can retain several Arrow sections at once.
        let settings = TestCell::settings(clock, effects, memory_bytes, 32 << 20);
        let keepers = CellLogs::keepers_at_least(effects, settings.wall.now().as_micros());
        Self::from_settings(settings, keepers, effects, lease, keyrings, merge_config)
    }

    /// A cell under the settings of a placed node, whose keepers' clocks start at the time of `clock`.
    pub fn placed(clock: Arc<dyn bijection_effects::WallClock>) -> Self {
        let effects = rtdb_effects::system::effects();
        let keepers = CellKeepers::new(&CellLogs::scope(), clock.now().as_micros(), effects.clone());
        let lease = Arc::new(ManualLeaseClock::default());
        let keyrings = rtdb_keys::memory::memory_keyrings(lease.clone()).expect("a key home in memory opens");
        let settings = DatabaseSettings::placed(
            Arc::clone(effects.monotonic()), clock, MemoryBudget::new(rtdb_budget::memory::DEFAULT_EXECUTION_MEMORY_BYTES),
            Arc::new(rtdb_keys::memory::FixedLineageSecret), rtdb_fold_core::erasure::EraseInflight::DEFAULT,
            rtdb_writer::DEFAULT_LEGAL_ERASURE_BOUND,
        );
        Self::from_settings(settings, keepers, &effects, lease, keyrings, None)
    }

    fn from_settings(
        settings: DatabaseSettings, keepers: CellKeepers, effects: &rtdb_effects::Effects, lease: Arc<ManualLeaseClock>,
        keyrings: Arc<UnitKeyrings>, merge_config: Option<rtdb_maintenance::MergeConfig>,
    ) -> Self {
        let setup = HostedCellSetup {
            settings, keepers, lease, keyrings,
            merge_config: merge_config.unwrap_or_else(|| rtdb_maintenance::MergeConfig::new(std::env::temp_dir())),
            derived: rtdb_maintenance::derived_kinds::DerivedKinds::typed(),
        };
        let (cell, registers) = TestCell::reporting(setup, effects);
        Self { cell, registers }
    }

    pub fn with_erase_inflight(&self, erase_inflight: rtdb_fold_core::erasure::EraseInflight) -> Self {
        Self { cell: self.cell.with_erase_inflight(erase_inflight), registers: self.registers.clone() }
    }

    /// The domain's job planning and building, which the cell's writers' job loops dispatch.
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        self.logs().jobs()
    }

    /// The row units (`~objects/…`) the leaf holds, by the keys the domain names them with.
    pub async fn stored_units(&self) -> std::collections::BTreeSet<rtdb_unit_contract::ObjectKey> {
        let space = rtdb_unit_contract::ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap();
        let prefix = space.join(&rtdb_unit_contract::ObjectKey::new("~objects").unwrap()).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        let listed = rtdb_blob::list_all(self.leaf().as_ref(), Some(&prefix), rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await.unwrap();
        listed.into_iter().map(|meta| meta.key.strip_prefix(&space).unwrap()).collect()
    }

    /// The objects of the leaf that still give `needle` to whoever can read the domain: by their stored bytes, or by a page
    /// that still opens under its keyring. A page whose key is gone gives nothing. The writer compresses no page, so the
    /// opened bytes hold every value as it was written. Keeper logs lie outside the leaf.
    pub async fn objects_holding(&self, needle: &[u8]) -> std::collections::BTreeSet<String> {
        use rtdb_blob::BlobStore as _;
        let holds = |bytes: &[u8]| bytes.windows(needle.len()).any(|window| window == needle);
        let ctx = rtdb_blob::ReadContext::foreground();
        let mut found = std::collections::BTreeSet::new();
        for meta in rtdb_blob::list_all(self.leaf().as_ref(), None, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await.unwrap() {
            if holds(&self.leaf().read(&meta.key, None, &ctx).await.unwrap()) { found.insert(meta.key.to_string()); }
        }
        for unit in self.stored_units().await {
            let header = self.store().header_of(&unit).await.unwrap();
            let reader = self.store().unit_reader(&unit).await.unwrap();
            // A value can cross a page boundary, so each page is searched with the end of the page before it.
            let mut tail = Vec::new();
            for page in 0..header.page_count() {
                let Ok(opened) = reader.read(header.page_range(page).unwrap()).await else { tail.clear(); continue; };
                tail.extend_from_slice(&opened);
                if holds(&tail) { found.insert(unit.to_string()); }
                tail.drain(..tail.len().saturating_sub(needle.len() - 1));
            }
        }
        found
    }

    /// Deletes each of `units` from the leaf past the domain's retirement: objects lost under the cell's readers.
    pub async fn lose_units(&self, units: &std::collections::BTreeSet<rtdb_unit_contract::ObjectKey>) {
        use rtdb_blob::BlobStore as _;
        let space = rtdb_unit_contract::ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        for unit in units {
            let key = space.join(unit).unwrap();
            let meta = self.leaf().head(&key, &ctx).await.unwrap();
            assert!(self.leaf().delete_tagged(&key, &meta.tag).await.unwrap().is_deleted(), "{unit} is lost");
        }
    }

    /// Reads the raw sealed bytes of `unit` directly from the underlying provider leaf.
    pub async fn read_unit_leaf_bytes(&self, unit: &rtdb_unit_contract::ObjectKey) -> bytes::Bytes {
        use rtdb_blob::BlobStore as _;
        let key = rtdb_unit_contract::ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(unit).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        self.leaf().read(&key, None, &ctx).await.unwrap()
    }

    /// Overwrites the raw sealed bytes of `unit` directly in the underlying provider leaf and
    /// invalidates any cached decoded views for `unit` so subsequent reads observe the mutated bytes.
    pub async fn overwrite_unit_leaf_bytes(&self, unit: &rtdb_unit_contract::ObjectKey, bytes: bytes::Bytes) {
        use rtdb_blob::{BlobStore as _, ReplaceOutcome};
        let key = rtdb_unit_contract::ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(unit).unwrap();
        let ctx = rtdb_blob::ReadContext::foreground();
        let meta = self.leaf().head(&key, &ctx).await.unwrap();
        assert!(
            matches!(self.leaf().replace(&key, &meta.tag, bytes).await.unwrap(), ReplaceOutcome::Replaced(_)),
            "failed to overwrite leaf bytes for {unit}"
        );
        self.buffers.invalidate(unit).await.unwrap();
    }

    /// Moves the clock of every keeper on to `micros`, where it does not read more already. It goes on from there.
    pub fn reach_time(&self, micros: i64) { reach_time(self.keepers(), micros); }

    /// Moves the clocks so far that the keepers witness a time less than [`BEFORE`] below `at`, and nothing of `at` itself.
    pub async fn witness_before(&self, at: Timestamp) { self.witness_upper(at.0 - BEFORE).await; }

    /// Moves the clocks so far that `at` lies in the time that the keepers witness, above its lower bound.
    pub async fn witness_reaches(&self, at: Timestamp) { self.witness_upper(at.0).await; }

    async fn witness_upper(&self, upper: i64) {
        let ahead = self.observer_log().time_window().await.unwrap().upper().0 - self.keepers().now();
        self.keepers().set_time(upper - ahead);
    }

    /// Moves the clocks so far that all the time that the keepers witness lies past `at`.
    pub async fn witness_past(&self, at: Timestamp) {
        let window = self.observer_log().time_window().await.unwrap();
        self.reach_time(at.0 + (window.upper().0 - window.lower().timestamp().0));
    }

    /// The registers of the cell, which hold the standing of every database.
    pub fn registers(&self) -> &DueStore { &self.registers }

    /// Run the same held-answer traversal with the domain collector's authority.
    pub async fn purge_held_answers(&self, db: Uuid, reaches: impl Fn(&[u8]) -> Result<bool>) -> Result<()> {
        let storage = self.collection().erasure_for(&self.storage().domain_floor());
        rtdb_reclaim_ledger::held_answers::HeldAnswers::new(self.store().ephemeral_custody(), db, storage.object_names(db).await?)
            .purge_matching(self.store(), storage.object_retirement(), |_, body| reaches(body)).await
    }

    /// The domain's collection audit of `db_id`, read at once: it never deletes or starts a pass.
    pub async fn audit(&self, db_id: Uuid) -> Result<rtdb_erasure::Audit> {
        let storage = self.collection().erasure_for(&self.storage().domain_floor());
        rtdb_erasure::Reclamation::over(&storage, self.observer_log()).audit_for_test(db_id).await
    }

    /// One collection pass of `db_id` over the cell's domain ([`rtdb_erasure::Reclamation::collect_db`]), read through the
    /// observer's log: what the reclamation liveness oracle runs to quiescence.
    pub async fn collect(&self, db_id: Uuid) -> Result<rtdb_erasure::Collected> {
        let storage = self.collection().erasure_for(&self.storage().domain_floor());
        self.collection().reclamation(&storage, self.observer_log()).collect_db(db_id).await
    }

    /// Runs what a cell runs after the erase at `position` of `db_id`, which has no fork, until the frames and the images from
    /// before the erase are gone. It takes `db_id` over and leaves it parked.
    pub async fn settle_erase(&self, db_id: Uuid, position: u64) {
        use rtdb_erasure::Standing;

        let mut held = String::new();
        for _ in 0..10 {
            self.collector().run_erasures(db_id).await.unwrap();
            let writer = self.writer(db_id, 1).await;
            writer.retained_root(None).await.unwrap();
            self.park(db_id, &writer).await;
            drop(writer);
            // Longer than every lease. All rounds together stay inside the history window.
            let now = self.observer_log().time_window().await.unwrap().upper().0;
            self.reach_time(now + 100_000_000_000);
            self.past_lease();
            self.collect(db_id).await.unwrap();
            let (collector, log) = (self.collector(), self.observer_log());
            let frames = collector.review_frames(log.as_ref(), db_id, db_id, position).await.unwrap();
            let images = collector.review_images(db_id, db_id, position).await.unwrap();
            if matches!((&frames, &images), (Standing::Settled, Standing::Settled)) { return; }
            held = format!("frames {frames:?}, images {images:?}");
        }
        panic!("the erase at {position} of {db_id} is still held: {held}");
    }

    /// Parks `db_id`, whose writer a seat has: node `node` takes the log over and parks it.
    pub async fn take_over_and_park(&self, db_id: Uuid, node: u8) {
        let writer = self.writer(db_id, node).await;
        self.park(db_id, &writer).await;
    }
}

/// Moves the clock of every keeper on to `micros`, where it does not read more already. It goes on from there.
pub fn reach_time(keepers: &CellKeepers, micros: i64) { keepers.set_time(micros.max(keepers.now())); }
