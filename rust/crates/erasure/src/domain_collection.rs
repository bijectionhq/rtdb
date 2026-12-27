//! The collection side of a storage domain: the [`ByReachability`] executor over the domain's units and reclaim registers. It
//! answers the [`DomainReclaim`] port of the domain's writers, and serves whoever keeps the domain's duties: a cell's disposal,
//! parked collection, fork-edge closing and erase timers, or a process with one database.

use std::sync::Arc;

use rtdb_catalog::Successors;
use rtdb_fold_persisted::{catalog::roots::{FollowedSuccessors, SuccessorSource}, domain_reclaim::{DisposalProgress, DomainFloor, DomainReclaim}};
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, physical::{Head, Versioned}, restorable_floor::RestorableFloor};
use rtdb_observe::IncidentSink;
use rtdb_log::ended::LogEnded;
use rtdb_fork_staging::staging::ForkStaging;
use rtdb_store::register::Db;
use rtdb_keys::KeyService;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::family_secrets::KeyHomeLineageSecrets;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::UnitStore};
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{ByReachability, Collected, DisposalStep, ErasureOptions, ErasureStorage, ParkedFloorReader};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_step;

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
    pub registers: rtdb_store::register::RegisterStore,
    /// The incident sink shared with the domain's writers.
    pub incidents: Arc<dyn IncidentSink>,
    /// Whether a terminal decision retains a database's root; `None` retains none.
    pub terminals: Option<Arc<dyn TerminalRetentionReader>>,
    /// The provider's retirement handle, through which collection alone deletes the domain's objects (Pass L §3.1).
    pub objects: ObjectRetirement,
}

/// Passive: the storage domain's collection and erase passes, as the keeper of the domain's duties asks for them and as the
/// domain's writers ask through [`DomainReclaim`].
pub struct DomainCollection {
    #[cfg(feature = "test-support")]
    last_live: std::sync::Mutex<Option<(Uuid, rtdb_log::physical::SegmentId)>>,
    reach: ByReachability,
    domain: StorageDomain,
    units: UnitStore,
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    options: ErasureOptions,
    /// Each database's fork family, through the birth records the units hold, for its custody group keys.
    families: KeyHomeLineageSecrets,
    registers: rtdb_store::register::RegisterStore,
    incidents: Arc<dyn IncidentSink>,
    terminals: Option<Arc<dyn TerminalRetentionReader>>,
    objects: ObjectRetirement,
    retirement_windows: Option<rtdb_erase_ledger::retirement::EnabledRetirement>,
    pending_retirements: Arc<crate::PendingRetirements>,
}

impl DomainCollection {
    pub fn new(reach: ByReachability, parts: CollectionParts) -> Self {
        let CollectionParts { domain, units, keys, options, registers, incidents, terminals, objects } = parts;
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let families = rtdb_lineage::birth_records::family_secrets(Arc::clone(&store), Arc::clone(units.keys().lineages()));
        let pending_retirements = Arc::new(crate::PendingRetirements::new(Arc::clone(&options.wall)));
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
    pub fn pending_retirements(&self) -> &Arc<crate::PendingRetirements> { &self.pending_retirements }

    /// The storage that the domain's passes run over, reading a parked database's floor through `floor`.
    pub fn erasure_for(&self, floor: &Arc<dyn DomainFloor>) -> ErasureStorage {
        ErasureStorage::new(
            self.domain.clone(),
            Arc::clone(&self.store),
            Arc::clone(&self.keys),
            self.options.clone(),
            self.families.clone(),
            self.units.clone(),
            self.registers.clone(),
            Arc::clone(&self.incidents),
            Arc::new(OpenedParkedFloor { floor: Arc::clone(floor), terminals: self.terminals.clone() }),
            self.objects.clone(),
        ).with_deadline_copies(floor.due_reporter().map(|reporter| -> Arc<dyn crate::DeadlineCopies> {
            Arc::new(PoolDeadlineCopies { reporter: Arc::clone(reporter), memory: Arc::clone(&self.options.memory) })
        })).with_masking_marks(floor.masking_marks().cloned()).with_retirement_windows(self.retirement_windows)
            .with_pending_retirements(Arc::clone(&self.pending_retirements))
            .with_frame_facts(floor.frame_facts())
            .with_head_codec(floor.head_codec())
    }

    /// The collection passes that a test runs by hand over `erasure`, with the capability of the domain.
    #[cfg(feature = "test-support")]
    pub fn reclamation<'a>(&'a self, erasure: &'a ErasureStorage, time: KeeperTime) -> crate::Reclamation<'a> {
        self.reach.reclamation(erasure, time)
    }

    /// The incident sink shared with the domain's writers.
    pub fn incidents(&self) -> &Arc<dyn IncidentSink> { &self.incidents }

    /// The standing of every database's physical removal: the registry the domain's removal job writes and its writers' admission
    /// reads (SHARD-v2 §5.1 K11).
    pub fn erasure_behind_registry(&self) -> &Arc<rtdb_catalog::ErasureBehindRegistry> {
        self.reach.behind()
    }

    /// The collector of the erases that this process issued. What it leaves to do is armed through the reporter of `floor`.
    pub fn erase_collector(&self, floor: &Arc<dyn DomainFloor>, time: &KeeperTime) -> crate::Collector {
        let collector = crate::Collector::over(&self.erasure_for(floor), time.clone());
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
        ForkStaging::new(&self.registers, self.domain.as_str(), database)
    }

    pub async fn dispose(
        &self, floor: &Arc<dyn DomainFloor>, pool: &PoolLog, ended: LogEnded, order: crate::DropOrder<'_>,
    ) -> Result<DisposalStep> {
        self.reach.dispose_ordered(&self.erasure_for(floor), pool, ended, order).await
    }

    pub async fn collect_parked(
        &self, floor: &Arc<dyn DomainFloor>, pool: &PoolLog, db: Uuid,
    ) -> Result<Collected> {
        self.reach.collect_parked(&self.erasure_for(floor), pool, db).await
    }

    pub async fn history_writer_needed(
        &self, floor: &Arc<dyn DomainFloor>, log: &DatabaseLog, head: &Versioned<Head>, destroyed: &dyn rtdb_log::unread::DestroyedStores,
    ) -> Result<crate::HistoryWriter> {
        self.reach.history_writer_needed(&self.erasure_for(floor), log, head, destroyed).await
    }

    pub async fn damaged_members(&self, floor: &Arc<dyn DomainFloor>, db: Uuid) -> Result<Vec<Uuid>> {
        self.reach.damaged_members(&self.erasure_for(floor), db).await
    }

    pub async fn close_fork_edge(&self, floor: &Arc<dyn DomainFloor>, parent: &DatabaseLog, child: Uuid) -> Result<bool> {
        self.reach.close_fork_edge(&self.erasure_for(floor), parent, child).await
    }

    pub async fn close_fork_edge_attempt(
        &self, floor: &Arc<dyn DomainFloor>, parent: &DatabaseLog, child: Uuid, attempt: Uuid, lower: rtdb_domain::lapse::WitnessedLower,
    ) -> Result<bool> {
        self.reach.close_fork_edge_attempt(&self.erasure_for(floor), parent, child, attempt, lower).await
    }

    /// Takes back what a birth attempt of the disposed `db` wrote after the sweep
    /// ([`rtdb_reclaim_ledger::collection::CollectionRecords::withdraw_late_birth`]).
    pub async fn withdraw_late_birth(&self, db: Uuid) -> Result<bool> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref()).withdraw_late_birth(db, &self.objects).await
    }

    pub async fn page_unfinished_drop(&self, floor: &Arc<dyn DomainFloor>, time: &KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        self.reach.page_unfinished_drop(&self.erasure_for(floor), time, db, deadline).await;
    }

    pub async fn clear_late_writes(
        &self, floor: &Arc<dyn DomainFloor>, time: &KeeperTime, db: Uuid, settled: &rtdb_reclaim_ledger::collection::DisposalSettled,
    ) -> Result<bool> {
        self.reach.clear_late_writes(&self.erasure_for(floor), time, db, settled).await
    }
}

#[async_trait::async_trait]
impl DomainReclaim for DomainCollection {
    async fn admit_pending(&self, floor: &Arc<dyn DomainFloor>, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        self.reach.admit_pending(&self.erasure_for(floor), db, through, digest).await
    }

    fn erase_retirement_windows(&self) -> Option<rtdb_erase_ledger::retirement::Windows> {
        self.retirement_windows.map(rtdb_erase_ledger::retirement::EnabledRetirement::windows)
    }

    async fn collect(&self, floor: &Arc<dyn DomainFloor>, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> {
        self.reach.collect(&self.erasure_for(floor), log, head).await
    }

    async fn run_erasures(&self, floor: &Arc<dyn DomainFloor>, time: &KeeperTime, issuer: Uuid) -> Result<()> {
        self.erase_collector(floor, time).run_erasures(issuer).await.map(drop)
    }

    async fn owe_root(
        &self, floor: &Arc<dyn DomainFloor>, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()> {
        self.erasure_for(floor).owe_root(issuer, database, root, masked).await
    }

    async fn page_kept_suspension(&self, floor: &Arc<dyn DomainFloor>, time: &KeeperTime, database: Uuid, end: u64, erase_by: Timestamp) {
        self.reach.page_kept_suspension(&self.erasure_for(floor), time, database, end, erase_by).await;
    }

    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind> {
        self.reach.behind().of(database)
    }

    async fn dispose_ended(&self, floor: &Arc<dyn DomainFloor>, pool: &PoolLog, ended: LogEnded) -> Result<DisposalProgress> {
        Ok(match self.reach.dispose(&self.erasure_for(floor), pool, ended).await? {
            DisposalStep::Gone => DisposalProgress::Gone,
            DisposalStep::Deferred | DisposalStep::Remaining { .. } => DisposalProgress::Pending,
        })
    }
}

/// The row-deadline copies the pool's timers keep, cleared through the reporter that arms them.
struct PoolDeadlineCopies {
    reporter: Arc<dyn rtdb_dues::DueReporter>,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
}

#[async_trait::async_trait]
impl crate::DeadlineCopies for PoolDeadlineCopies {
    async fn clear_ended(
        &self, cell: &str, database: Uuid, log: Option<&DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&rtdb_keys::lineage::ErasedPlaces>,
    ) -> Result<rtdb_log::deadline::ReviewedCopies> {
        self.reporter.clear_ended_row_deadlines(cell, database, log, basis, &self.memory).await
    }

    async fn holds_deadline_of(&self, cell: &str, log: &DatabaseLog, erased: &rtdb_keys::lineage::ErasedRows) -> Result<rtdb_erase_ledger::settled::NamedDeadlines> {
        self.reporter.holds_deadline_of(cell, log, erased, &self.memory).await
    }
}

/// Arms what the erase job of an issuer leaves to do. The job runs in the pool that holds the issuer, so it asks as it.
struct FollowUpDues {
    reporter: Arc<dyn rtdb_dues::DueReporter>,
    cell: String,
}

#[async_trait::async_trait]
impl crate::EraseFollowUpDues for FollowUpDues {
    async fn arm_rewrite(&self, work: crate::RewriteCondemned) -> Result<()> {
        let due = rtdb_attachment::due::AfterErase::rewrite_condemned(work.issuer, work.position, work.reader, self.cell.clone(), work.due);
        self.reporter.arm_after_erase(work.issuer, due, work.issuer).await
    }

    async fn arm_frames(&self, work: crate::DestroyFrames) -> Result<()> {
        let due = rtdb_attachment::due::AfterErase::destroy_frames(work.issuer, work.position, work.member, work.due);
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

/// A parked database's floor, read without a writer through [`DomainFloor`].
struct OpenedParkedFloor {
    floor: Arc<dyn DomainFloor>,
    terminals: Option<Arc<dyn TerminalRetentionReader>>,
}

#[async_trait::async_trait]
impl ParkedFloorReader for OpenedParkedFloor {
    async fn retention_floor(
        &self, log: &DatabaseLog, head: &Versioned<Head>, witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> Result<RestorableFloor> {
        self.floor.retention_floor(log, head, witnessed).await
    }

    async fn retains_terminal_root(&self, database: Uuid, through: u64) -> Result<bool> {
        let answer = match &self.terminals {
            Some(terminals) => Some(terminals.retains_terminal_root(database, through).await?),
            None => None,
        };
        Ok(collection_step::retains_root(answer))
    }
}

#[cfg(feature = "test-support")]
impl DomainCollection {
    pub fn observed_live_registration(&self, db: Uuid, id: rtdb_log::physical::SegmentId) {
        *self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some((db, id));
    }

    pub fn simulated_live_registration(&self, db: Uuid) -> Option<rtdb_log::physical::SegmentId> {
        self.last_live.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref().filter(|(database, _)| *database == db).map(|(_, id)| *id)
    }

    pub fn simulated_records(&self) -> rtdb_reclaim_ledger::collection::CollectionRecords<'_> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.units)
    }

    pub async fn purge_simulated_answers(&self, database: Uuid) -> Result<()> {
        use rtdb_keys::lineage::{LineageKeys, LineageSecrets as _};

        let keys = LineageKeys::of(&*self.options.lineage_secrets.of(*database.as_bytes())).await?;
        let answers = rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
            self.units.ephemeral_custody(), database, keys.object_names().clone(),
        );
        answers.purge_matching(&self.units, &self.objects, |_, _| Ok(true)).await
    }
}
