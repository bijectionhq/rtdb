//! The storage domain's collection side: `rtdb-erasure`'s writer-independent [`ByReachability`] executor over the
//! domain's units and reclaim registers, serving `rtdb-writer`'s [`DomainReclaim`] port and the cell's disposal,
//! parked collection, fork-edge closing and erase timers.

use std::sync::Arc;

use logkeeper_contract::{Head, Versioned};
use rtdb_erasure::{ByReachability, Collected, DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};
use rtdb_catalog::Successors;
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, restorable_floor::RestorableFloor};
use rtdb_maintenance::jobs::SuccessorSource;
use rtdb_observe::IncidentSink;
use rtdb_log::{ended::LogEnded, terminal_register::Registers};
use rtdb_store::{fork_upload::staging::ForkStaging, register::Db};
use rtdb_keys::{KeyService, StorageDomain};
use rtdb_lineage::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_writer::{DatabaseOpener, DatabaseSettings, ParkedFloor, reclaim::DomainReclaim};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_bridge_step;

/// Passive port answering whether a database's terminal decision retains its root through `through`.
#[async_trait::async_trait]
pub trait TerminalRetentionReader: Send + Sync {
    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool>;
}

/// What a domain's collection is built from: each field is the assembly's.
pub struct CollectionParts {
    pub domain: StorageDomain,
    /// The domain's units as stored, the same the domain's opener reads.
    pub units: UnitStore,
    /// The domain's key service, whose series disposal destroys through the executor's retirement.
    pub keys: Arc<dyn KeyService>,
    pub options: ErasureOptions,
    /// The domain's reclaim registers and fork staging, in the provider's register space.
    pub registers: Registers,
    /// The incident sink shared with the domain's writers.
    pub incidents: Arc<dyn IncidentSink>,
    /// Whether a terminal decision retains a database's root; `None` retains none.
    pub terminals: Option<Arc<dyn TerminalRetentionReader>>,
    /// The provider's retirement handle, through which collection alone deletes the domain's objects (Pass L §3.1).
    pub objects: ObjectRetirement,
}

/// Passive: the storage domain's collection and erase passes, as the cell's timers and agents ask for them and as the
/// domain's writers ask through [`DomainReclaim`].
pub struct DomainCollection {
    #[cfg(feature = "test-support")]
    last_live: std::sync::Mutex<Option<(Uuid, logkeeper_contract::SegmentId)>>,
    reach: ByReachability,
    domain: StorageDomain,
    units: UnitStore,
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    options: ErasureOptions,
    /// Each database's fork family, through the birth records the units hold, for its custody group keys.
    families: KeyHomeLineageSecrets,
    registers: Registers,
    incidents: Arc<dyn IncidentSink>,
    terminals: Option<Arc<dyn TerminalRetentionReader>>,
    objects: ObjectRetirement,
    retirement_windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>,
    pending_retirements: Arc<rtdb_erasure::PendingRetirements>,
}

/// The erase and collection settings of a domain whose databases are opened with `settings`.
pub fn erasure_options(
    settings: &DatabaseSettings, disposal_pace: std::time::Duration, erase_audit_pages: usize,
) -> ErasureOptions {
    ErasureOptions {
        cache_bytes: settings.cache_bytes,
        memory: Arc::clone(&settings.memory),
        buffer_bytes: settings.buffer_bytes,
        monotonic: Arc::clone(&settings.monotonic),
        wall: Arc::clone(&settings.wall),
        disposal_pace,
        lineage_secrets: Arc::clone(&settings.lineage_secrets),
        erase_audit_pages,
    }
}

impl DomainCollection {
    pub fn new(reach: ByReachability, parts: CollectionParts) -> Self {
        let CollectionParts { domain, units, keys, options, registers, incidents, terminals, objects } = parts;
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let families = KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(units.keys().lineages()));
        let pending_retirements = Arc::new(rtdb_erasure::PendingRetirements::new(Arc::clone(&options.wall)));
        Self {
            #[cfg(feature = "test-support")]
            last_live: Default::default(),
            reach, domain, units, store, keys, options, families, registers, incidents, terminals, objects, retirement_windows: None,
            pending_retirements,
        }
    }

    pub fn with_retirement_windows(mut self, windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>) -> Self {
        self.retirement_windows = windows;
        self
    }

    /// The erases that this node's collection passes found waiting for their retirement.
    pub fn pending_retirements(&self) -> &Arc<rtdb_erasure::PendingRetirements> { &self.pending_retirements }

    /// The domain's passes as `rtdb-erasure` runs them, reading a parked database's floor through `opener`.
    pub fn erasure(&self, opener: &DatabaseOpener) -> ErasureStorage {
        self.erasure_for(&opener.parked_floor())
    }

    /// The domain's passes as `rtdb-erasure` runs them, reading a parked database's floor through `floor`.
    pub fn erasure_for(&self, floor: &ParkedFloor) -> ErasureStorage {
        ErasureStorage::new(
            self.domain.clone(),
            Arc::clone(&self.store),
            Arc::clone(&self.keys),
            self.options.clone(),
            self.families.clone(),
            self.units.clone(),
            self.registers.clone(),
            Arc::clone(&self.incidents),
            Arc::new(OpenedParkedFloor { floor: floor.clone(), terminals: self.terminals.clone() }),
            self.objects.clone(),
        ).with_deadline_copies(floor.due_reporter().map(|reporter| -> Arc<dyn rtdb_erasure::DeadlineCopies> {
            Arc::new(PoolDeadlineCopies { reporter: Arc::clone(reporter), memory: Arc::clone(&self.options.memory) })
        })).with_masking_marks(floor.masking_marks().cloned()).with_retirement_windows(self.retirement_windows)
            .with_pending_retirements(Arc::clone(&self.pending_retirements))
            .with_frame_facts(floor.frame_facts())
            .with_head_codec(floor.head_codec())
    }

    /// The collection passes that a test runs by hand over `erasure`, with the capability of the domain.
    #[cfg(feature = "test-support")]
    pub fn reclamation<'a>(&'a self, erasure: &'a ErasureStorage, time: KeeperTime) -> rtdb_erasure::Reclamation<'a> {
        self.reach.reclamation(erasure, time)
    }

    /// The incident sink shared with the domain's writers.
    pub fn incidents(&self) -> &Arc<dyn IncidentSink> { &self.incidents }

    /// The standing of every database's physical removal: the registry the domain's removal job writes and its writers' admission
    /// reads (SHARD-v2 §5.1 K11).
    pub fn erasure_behind_registry(&self) -> &Arc<rtdb_catalog::ErasureBehindRegistry> {
        self.reach.behind()
    }

    pub(crate) fn erase_collector(&self, floor: &ParkedFloor, time: &KeeperTime) -> rtdb_erasure::Collector {
        let collector = rtdb_erasure::Collector::over(&self.erasure_for(floor), time.clone());
        match floor.due_reporter() {
            Some(reporter) => collector.with_follow_ups(Arc::new(FollowUpDues {
                reporter: Arc::clone(reporter), cell: time.cell().as_str().to_owned(),
            })),
            None => collector,
        }
    }

    pub fn options(&self) -> &ErasureOptions {
        &self.options
    }

    pub fn fork_staging(&self, database: Db) -> Result<ForkStaging> {
        ForkStaging::new(self.registers.objects(), self.domain.as_str(), database)
    }

    pub async fn dispose(
        &self, opener: &DatabaseOpener, pool: &PoolLog, ended: LogEnded, order: rtdb_erasure::DropOrder<'_>,
    ) -> Result<DisposalStep> {
        self.reach.dispose_ordered(&self.erasure(opener), pool, ended, order).await
    }

    pub async fn collect_parked(
        &self, opener: &DatabaseOpener, pool: &PoolLog, db: Uuid, destroyed: &dyn rtdb_log::unread::DestroyedStores,
    ) -> Result<Collected> {
        self.reach.collect_parked(&self.erasure(opener), pool, db, destroyed).await
    }

    pub async fn history_writer_needed(&self, opener: &DatabaseOpener, log: &DatabaseLog, head: &Versioned<Head>) -> Result<rtdb_erasure::HistoryWriter> {
        self.reach.history_writer_needed(&self.erasure(opener), log, head, opener.destroyed_stores()).await
    }

    pub async fn damaged_members(&self, opener: &DatabaseOpener, db: Uuid) -> Result<Vec<Uuid>> {
        self.reach.damaged_members(&self.erasure(opener), db).await
    }

    pub async fn close_fork_edge(&self, opener: &DatabaseOpener, parent: &DatabaseLog, child: Uuid) -> Result<bool> {
        self.reach.close_fork_edge(&self.erasure(opener), parent, child).await
    }

    pub async fn close_fork_edge_attempt(
        &self, opener: &DatabaseOpener, parent: &DatabaseLog, child: Uuid, attempt: Uuid, lower: rtdb_value::lapse::WitnessedLower,
    ) -> Result<bool> {
        self.reach.close_fork_edge_attempt(&self.erasure(opener), parent, child, attempt, lower).await
    }

    /// Takes back what a birth attempt of the disposed `db` wrote after the sweep
    /// ([`rtdb_reclaim_ledger::collection::CollectionRecords::withdraw_late_birth`]).
    pub async fn withdraw_late_birth(&self, db: Uuid) -> Result<bool> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).withdraw_late_birth(db, &self.objects).await
    }

    pub async fn page_unfinished_drop(&self, opener: &DatabaseOpener, time: &KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        self.reach.page_unfinished_drop(&self.erasure(opener), time, db, deadline).await;
    }

    pub async fn clear_late_writes(
        &self, opener: &DatabaseOpener, time: &KeeperTime, db: Uuid, settled: &rtdb_reclaim_ledger::collection::DisposalSettled,
    ) -> Result<bool> {
        self.reach.clear_late_writes(&self.erasure(opener), time, db, settled).await
    }
}

#[async_trait::async_trait]
impl DomainReclaim for DomainCollection {
    async fn admit_pending(&self, floor: &ParkedFloor, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.reach.admit_pending(&self.erasure_for(floor), db, through, digest).await
    }

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> {
        self.retirement_windows.map(rtdb_erase_ledger::retirement::EnabledRetirement::windows)
    }

    async fn collect(&self, floor: &ParkedFloor, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> {
        self.reach.collect(&self.erasure_for(floor), log, head).await
    }


    async fn run_erasures(&self, floor: &ParkedFloor, time: &KeeperTime, issuer: Uuid) -> Result<()> {
        self.erase_collector(floor, time).run_erasures(issuer).await.map(drop)
    }

    async fn owe_root(
        &self, floor: &ParkedFloor, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()> {
        self.erasure_for(floor).owe_root(issuer, database, root, masked).await
    }

    async fn page_kept_suspension(&self, floor: &ParkedFloor, time: &KeeperTime, database: Uuid, end: u64, erase_by: Timestamp) {
        self.reach.page_kept_suspension(&self.erasure_for(floor), time, database, end, erase_by).await;
    }

    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> {
        self.reach.behind().of(database)
    }

    async fn dispose_ended(&self, floor: &ParkedFloor, pool: &PoolLog, ended: LogEnded) -> Result<rtdb_writer::reclaim::DisposalProgress> {
        use rtdb_writer::reclaim::DisposalProgress;
        Ok(match self.reach.dispose(&self.erasure_for(floor), pool, ended).await? {
            DisposalStep::Gone => DisposalProgress::Gone,
            DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Pending,
        })
    }
}

/// The row-deadline copies the pool's timers keep, cleared through the reporter that arms them.
struct PoolDeadlineCopies {
    reporter: Arc<dyn rtdb_writer::due::DueReporter>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
}

#[async_trait::async_trait]
impl rtdb_erasure::DeadlineCopies for PoolDeadlineCopies {
    async fn clear_ended(
        &self, cell: &str, database: Uuid, log: Option<&DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&rtdb_row_deadlines::ErasedPlaces>,
    ) -> Result<rtdb_log::deadline::ReviewedCopies> {
        self.reporter.clear_ended_row_deadlines(cell, database, log, basis, &self.memory).await
    }

    async fn holds_deadline_of(&self, cell: &str, log: &DatabaseLog, erased: &rtdb_row_deadlines::ErasedRows) -> Result<rtdb_erase_ledger::settled::NamedDeadlines> {
        self.reporter.holds_deadline_of(cell, log, erased, &self.memory).await
    }
}

/// Arms what the erase job of an issuer leaves to do. The job runs in the pool that holds the issuer, so it asks as it.
struct FollowUpDues {
    reporter: Arc<dyn rtdb_writer::due::DueReporter>,
    cell: String,
}

#[async_trait::async_trait]
impl rtdb_erasure::EraseFollowUpDues for FollowUpDues {
    async fn arm_rewrite(&self, work: rtdb_erasure::RewriteCondemned) -> Result<()> {
        let due = rtdb_writer::due::AfterErase::rewrite_condemned(work.issuer, work.position, work.reader, self.cell.clone(), work.due);
        self.reporter.arm_after_erase(work.issuer, due, work.issuer).await
    }

    async fn arm_frames(&self, work: rtdb_erasure::DestroyFrames) -> Result<()> {
        let due = rtdb_writer::due::AfterErase::destroy_frames(work.issuer, work.position, work.member, work.due);
        self.reporter.arm_after_erase(work.issuer, due, work.issuer).await
    }
}

impl SuccessorSource for DomainCollection {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, database)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, database, chain)
    }
}

/// The reclaim of a process that reads a storage domain and never deletes from it, a read follower: it follows a
/// database's successors as every reader does, and refuses to collect or erase, which only the writing node does.
pub struct ReadOnlyReclaim {
    reach: ByReachability,
}

impl ReadOnlyReclaim {
    pub fn new() -> Self {
        Self { reach: ByReachability::without_retirement() }
    }
}

impl Default for ReadOnlyReclaim {
    fn default() -> Self { Self::new() }
}

#[async_trait::async_trait]
impl DomainReclaim for ReadOnlyReclaim {
    async fn admit_pending(&self, _: &ParkedFloor, _: Uuid, _: u64, _: [u8; 32]) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::READ_ONLY_DOMAIN, "A read follower cannot publish roots"))
    }

    async fn collect(&self, _: &ParkedFloor, _: &DatabaseLog, _: &Versioned<Head>) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::READ_ONLY_DOMAIN, "A read follower never collects its storage domain"))
    }

    async fn run_erasures(&self, _: &ParkedFloor, _: &KeeperTime, _: Uuid) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::READ_ONLY_DOMAIN, "A read follower never runs erase jobs"))
    }

    async fn owe_root(&self, _: &ParkedFloor, _: Uuid, _: Uuid, _: (u64, [u8; 32]), _: Option<u64>) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::READ_ONLY_DOMAIN, "A read follower cannot publish roots"))
    }

    /// A read follower holds no writer seat, so it keeps no segment.
    async fn page_kept_suspension(&self, _: &ParkedFloor, _: &KeeperTime, _: Uuid, _: u64, _: Timestamp) {}

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> { None }

    /// The standing only throttles writes, and a read follower admits none.
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }

    async fn dispose_ended(&self, _: &ParkedFloor, _: &PoolLog, _: LogEnded) -> Result<rtdb_writer::reclaim::DisposalProgress> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::READ_ONLY_DOMAIN, "A read follower disposes of no database"))
    }
}

impl SuccessorSource for ReadOnlyReclaim {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, database)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, database, chain)
    }
}

/// A parked database's floor, read independently of the writer opener through [`ParkedFloor`].
struct OpenedParkedFloor {
    floor: ParkedFloor,
    terminals: Option<Arc<dyn TerminalRetentionReader>>,
}

#[async_trait::async_trait]
impl ParkedFloorReader for OpenedParkedFloor {
    async fn retention_floor(
        &self, log: &DatabaseLog, head: &Versioned<Head>, witnessed: rtdb_value::lapse::WitnessedLower,
    ) -> Result<RestorableFloor> {
        self.floor.retention_floor(log, head, witnessed).await
    }

    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        let answer = match &self.terminals {
            Some(terminals) => Some(terminals.retains_terminal_root(database, through).await?),
            None => None,
        };
        Ok(erasure_bridge_step::retains_root(answer))
    }
}

#[cfg(feature = "test-support")]
impl DomainCollection {
    pub(crate) fn observed_live_registration(&self, db: Uuid, id: logkeeper_contract::SegmentId) {
        *self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some((db, id));
    }

    pub(crate) fn simulated_live_registration(&self, db: Uuid) -> Option<logkeeper_contract::SegmentId> {
        self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref().filter(|(database, _)| *database == db).map(|(_, id)| *id)
    }

    pub(crate) fn simulated_records(&self) -> rtdb_reclaim_ledger::collection::CollectionRecords<'_> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.units)
    }

    pub(crate) async fn purge_simulated_answers(&self, database: Uuid) -> Result<()> {
        use rtdb_keys::lineage::{LineageKeys, LineageSecrets as _};

        let keys = LineageKeys::of(&*self.options.lineage_secrets.of(*database.as_bytes())).await?;
        let answers = rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
            self.units.ephemeral_custody(), database, keys.object_names().clone(),
        );
        answers.purge_matching(&self.units, &self.objects, |_, _| Ok(true)).await
    }
}
