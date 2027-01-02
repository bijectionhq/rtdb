//! One cell's databases over one storage domain, logged on in-process keepers, for tests.
//!
//! A database is born as its creator bears it: its root object first, then its log, parked on that root, and its standing last.

use std::{sync::Arc, time::Duration};

use rtdb_cell_registers::{
    pool_logs::ScopedLog,
    records::{ControlRecords, DropBasis, DropOrder, DropRecord, EndingOrder, Opening, ParkedEnd, Recorded, SeatedWriter, StandingRecord},
    standing::Standing,
};
use rtdb_domain::{placement::{PoolId, Scope}, time::TimeOracle};
use rtdb_fold_contract::durable_roots::ForkCut;
use rtdb_fold_persisted::durable_roots::{self, ColdImage, ColdRoot, ForkRoot, RootBasis, RootNamed};
use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement, BirthTerms};
use rtdb_log::{MutationError, RtdbLog, State, StorageRefusal, errors::no_writer};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
use rtdb_store::register::{CasOutcome, Cell, Db, NodeId, Tagged};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::{ColdParked, DatabaseOpener, Opened, Role, SeatGrant, WriterHandle, opener::PoolPlace};
use uuid::Uuid;

use super::keepers::CellKeepers;

/// The node that only reads: it never opens a writer.
const OBSERVER: u8 = 255;

/// The node that [`CellLogs::end`] takes an open log over with.
const ENDING_NODE: u8 = 250;

/// What the clocks of the keepers read at the start, in microseconds.
const STARTS_AT: i64 = 3_600_000_000;

/// The order of a database that no name served, as [`CellLogs::end`] ends it.
pub fn unordered_drop() -> DropRecord {
    DropRecord {
        admitted_at_micros: None, unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(),
        basis: DropBasis::Unbound,
    }
}

/// What the first writer of every database here signs in its birth.
fn terms() -> BirthTerms {
    BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]))
}

/// Passive: one cell's databases, with their logs on in-process keepers ([`CellKeepers`]), their standings in the registers of
/// the cell and their objects in one storage domain. Node `n` writes under the key `[n; 32]`.
#[derive(Clone)]
pub struct CellLogs {
    keepers: CellKeepers,
    records: ControlRecords,
    storage: DatabaseOpener,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    store: Arc<UnitStore>,
}

impl CellLogs {
    /// The keepers of the cell. Every node counts the time of `effects`. The keepers count that of the runtime.
    pub fn keepers(effects: &rtdb_effects::Effects) -> CellKeepers { Self::keepers_at_least(effects, STARTS_AT) }

    pub fn keepers_at_least(effects: &rtdb_effects::Effects, micros: i64) -> CellKeepers {
        CellKeepers::new(&Self::scope(), micros.max(STARTS_AT), effects.clone())
    }

    /// The log that an opener here has: that of a process which takes no database over.
    pub fn observer_of(keepers: &CellKeepers) -> Arc<dyn RtdbLog> { keepers.log(OBSERVER, &Self::scope()) }

    /// Where an opener here opens its databases.
    pub fn place() -> PoolPlace {
        let Scope { cell, pool } = Self::scope();
        PoolPlace { cell, pool }
    }

    /// `storage` reads the logs of `keepers` as [`Self::observer_of`] does, at [`Self::place`]. `store` is the store that it was
    /// opened over, which holds every database's root objects, and `jobs` plans and builds the domain's compactions.
    pub fn new(
        storage: DatabaseOpener, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>, store: Arc<UnitStore>, records: ControlRecords,
        keepers: CellKeepers,
    ) -> Self {
        Self { keepers, records, storage, jobs, store }
    }

    /// The same logs, whose databases open from here on under `storage`, a reconfiguration of this cell's own.
    pub fn with_storage(&self, storage: DatabaseOpener) -> Self { Self { storage, ..self.clone() } }

    /// The cell and pool that every database here lives in.
    pub fn scope() -> Scope {
        let name = str::to_owned;
        Scope {
            cell: name("cell").try_into().expect("a valid cell name"),
            pool: PoolId::new(name("domain").try_into().expect("a valid domain name"), name("pool").try_into().expect("a valid pool name")),
        }
    }

    pub fn cell() -> Cell { Cell::new(Self::scope().cell.as_str()) }

    pub fn storage(&self) -> &DatabaseOpener { &self.storage }

    /// The keepers whose clocks drive the observer and every writer in this cell.
    pub fn keeper_clocks(&self) -> &CellKeepers { &self.keepers }

    /// The domain's job planning and building, which a writer's job loop dispatches.
    pub fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }

    pub fn records(&self) -> &ControlRecords { &self.records }

    pub fn registers(&self) -> crate::maintenance::due_store::DueStore {
        crate::maintenance::due_store::DueStore::on(
            rtdb_cell_registers::registers::Registers::on(self.records.store().clone()),
            rtdb_effects::system::entropy(),
        )
    }

    /// The logs of the pool as a new process of `node` calls them.
    pub fn pool_log(&self, node: u8) -> ScopedLog { ScopedLog { scope: Self::scope(), log: self.keepers.log(node, &Self::scope()) } }

    /// The logs of the pool as a process that writes none of its databases calls them.
    pub fn observer_pool(&self) -> ScopedLog { ScopedLog { scope: Self::scope(), log: self.observer_log() } }

    pub fn observer_log(&self) -> Arc<dyn RtdbLog> { Arc::clone(self.storage.log()) }

    /// Moves the clock of every keeper on to `micros`. It goes on from there.
    pub fn set_time(&self, micros: i64) { self.keepers.set_time(micros); }

    /// Lets the keepers' time pass every write sent so far, so that an erase sent next has its stamp. A write takes its time
    /// ahead of the keepers by less than a second and a half. A test about that wait does not call this.
    pub fn pass_writes(&self) {
        let sent = self.storage.settings().wall.now().as_micros().max(self.keepers.now());
        self.set_time(sent.saturating_add(2_000_000));
    }

    /// Creates `db_id` parked on the empty root with the default window.
    pub async fn create(&self, db_id: Uuid) -> Result<()> {
        self.create_windowed(db_id, rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW).await
    }

    /// Creates `db_id` parked on the empty root keeping `window`.
    pub async fn create_windowed(&self, db_id: Uuid, window: Duration) -> Result<()> {
        self.bear(db_id, &ColdImage::empty(window, terms())?).await
    }

    /// Creates `child` parked on its birth root `cold`.
    pub async fn bear(&self, child: Uuid, cold: &ColdImage) -> Result<()> {
        durable_roots::put_birth_root(self.store.as_ref(), child, cold, None).await?;
        self.storage.log().birth(DatabaseId::from(child), cold.digest()).await.map_err(MutationError::anomaly)?;
        written(self.records.create_standing(&Self::cell(), Db(child), &Standing::default()).await?)
    }

    /// Creates `child` parked on `parent`'s root published through `at` with top-page digest `root`, read as `cut`, one
    /// fork deeper than `parent`, keeping `window` from its first cut. The log of `child` starts at position 0.
    pub async fn bear_fork(&self, child: Uuid, parent: Uuid, at: u64, root: [u8; 32], cut: ForkCut, window: Duration) -> Result<ColdImage> {
        let inherited = durable_roots::object_at(self.store.as_ref(), parent, Lsn(at), RootNamed::Catalog(root)).await?;
        let published = *inherited.basis.own().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::FORK_AT, "A fork inherits a root that its parent cut")
        })?;
        let ColdRoot::Root(source) = inherited.decode()? else { panic!("a fork inherits a root that its parent published") };
        let fork = ForkRoot {
            parent, at, frontier: source.root_publish.frontier, root, cut, depth: inherited.depth()? + 1,
            window: durable_roots::birth_window(window)?, birth_time: Timestamp(0), terms: terms(), shared: None, owed: Vec::new(),
            witnessed_floor: None,
        };
        let cold = ColdImage::of(&ColdRoot::Fork(fork), RootBasis::Fork { parent: published })?;
        self.bear(child, &cold).await?;
        Ok(cold)
    }

    /// Ends `db_id` as a drop does, by the order that [`unordered_drop`] gives. The log stays where it is parked. One that is
    /// open is taken over first, so its last writer commits nothing behind the end.
    pub async fn end(&self, db_id: Uuid) -> Result<()> {
        let (cell, id) = (Self::cell(), DatabaseId::from(db_id));
        let prior = self.standing(db_id).await?;
        let through = match self.storage.log().state(id).await.map_err(StorageRefusal::anomaly)? {
            Some(State::Parked { through, .. }) => through,
            Some(State::Writing(_)) => self.take_over(id).await?,
            Some(State::Closed { .. } | State::Lost { .. }) | None => return Err(StorageRefusal::Gone.anomaly()),
        };
        let last_masking = prior.value.parked_at(through).map_or(through.0, |end| end.last_masking);
        let order = EndingOrder::Drop(DropOrder { name: None, record: unordered_drop(), quarantine: None, last_masking });
        written(self.records.end_at(&cell, &prior, through.0, order).await?)
    }

    /// The last record of an open log, once its writer can append no more.
    async fn take_over(&self, id: DatabaseId) -> Result<Lsn> {
        let log = self.pool_log(ENDING_NODE).log;
        let _writer = log.open_writer(id).await.map_err(MutationError::anomaly)?;
        log.tip(id).await.map_err(StorageRefusal::anomaly)
    }

    /// What the cell records of `db_id`.
    pub async fn standing(&self, db_id: Uuid) -> Result<Tagged<StandingRecord>> {
        self.records.read_standing(&Self::cell(), Db(db_id)).await?.ok_or_else(|| StorageRefusal::NotFound.anomaly())
    }

    /// Node `node`'s writer of `db_id`, which takes the log over from the one before it.
    pub async fn writer(&self, db_id: Uuid, node: u8) -> Result<WriterHandle> {
        self.writer_with_grant(db_id, node, SeatGrant::default()).await
    }

    /// [`Self::writer`] under `grant`. It has the seat on record once this answers.
    pub async fn writer_with_grant(&self, db_id: Uuid, node: u8, grant: SeatGrant) -> Result<WriterHandle> {
        let (id, log) = (DatabaseId::from(db_id), self.pool_log(node).log);
        let prior = self.standing(db_id).await?;
        let hold = log.open_writer(id).await.map_err(MutationError::anomaly)?;
        let mut core = self.storage.over_log(log).writer_core(db_id).await?;
        let opened = core.seat_lifecycle().open_writer_with_grant(hold, grant).await?;
        // Opening can advance retained history. As in Seats::record_seat, carry that change
        // forward only if the facts that allowed this writer to open still stand.
        let current = self.standing(db_id).await?;
        if !current.value.seats_as(&prior.value) { return Err(StorageRefusal::Changed.anomaly()); }
        self.record_writer(node, &current, &opened).await?;
        Ok(WriterHandle::new(core))
    }

    /// Puts node `node`'s writer, which `opened` over `prior`, on record as seated.
    pub async fn record_writer(&self, node: u8, prior: &Tagged<StandingRecord>, opened: &Opened) -> Result<()> {
        let seat = SeatedWriter::new(NodeId::new(format!("n{node}")), [node; 32], opened.generation.epoch(), opened.found);
        recorded(self.records.seat_writer(&Self::cell(), prior, &Opening { seat, birth: opened.birth.clone() }).await?)
    }

    /// Parks `db_id`, whose writer is `writer`, and takes that writer off the record.
    pub async fn park(&self, db_id: Uuid, writer: &WriterHandle) -> Result<ColdParked> {
        let Role::Writer(epoch) = writer.status().role else { return Err(no_writer()) };
        let parked = writer.park_cold().await?;
        self.vacate(db_id, epoch, &parked).await?;
        Ok(parked)
    }

    async fn vacate(&self, db_id: Uuid, epoch: WriterEpoch, parked: &ColdParked) -> Result<()> {
        let end = ParkedEnd {
            through: parked.end.through.0, version: parked.end.version, time_micros: parked.end.time_micros,
            last_masking: parked.end.last_masking.0,
        };
        let prior = self.standing(db_id).await?;
        recorded(self.records.vacate_writer(&Self::cell(), &prior, epoch, end).await?)
    }

    /// A reader of `db_id` that never appends, over every commit that was acknowledged before this call.
    pub async fn reader(&self, db_id: Uuid) -> Result<WriterHandle> { self.storage.latest_reader(db_id).await }

    /// Builds in this process every compaction `writer`'s root of `db_id` offers, and has `writer` accept each one, as a
    /// writer's job loop does with no workers to dispatch to.
    pub async fn compact_all(&self, db_id: Uuid, writer: &WriterHandle) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.job_root().await? else { return Ok(()) };
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in self.jobs.compaction_requests(db_id, root).await? {
            if let Some(built) = self.jobs.build(&request, &cancellation).await? {
                writer.accept_job(request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    /// The last committed position of `db_id`.
    pub async fn committed(&self, db_id: Uuid) -> Result<Lsn> {
        self.storage.log().tip(DatabaseId::from(db_id)).await.map_err(StorageRefusal::anomaly)
    }
}

fn written(outcome: CasOutcome) -> Result<()> {
    match outcome {
        CasOutcome::Applied(_) => Ok(()),
        CasOutcome::Conflict => Err(StorageRefusal::Changed.anomaly()),
    }
}

fn recorded(edit: Recorded) -> Result<()> {
    match edit {
        Recorded::Stands => Ok(()),
        Recorded::Written(outcome) => written(outcome),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::hosted_cell::HostedCell;

    #[tokio::test]
    async fn the_record_names_each_writer_until_it_parks() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(1);
        cell.create(db).await;
        let key = |standing: Tagged<StandingRecord>| standing.value.seat().map(|seat| seat.key);

        let first = cell.writer(db, 1).await;
        assert_eq!(key(cell.logs().standing(db).await.unwrap()), Some([1; 32]));
        cell.park(db, &first).await;
        let parked = cell.logs().standing(db).await.unwrap();
        assert!(parked.value.parked_at(cell.logs().committed(db).await.unwrap()).is_some());
        assert_eq!(key(parked), None);

        let _second = cell.writer(db, 2).await;
        let _third = cell.writer(db, 3).await;
        assert_eq!(key(cell.logs().standing(db).await.unwrap()), Some([3; 32]));
    }

    /// A time jump advances a live witness by the same amount, even if an earlier target follows.
    #[tokio::test(start_paused = true)]
    async fn the_time_of_the_keepers_is_the_one_that_a_test_sets() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let log = cell.observer_log();
        let initial = log.time_window().await.unwrap().upper().0;
        let at = 10 * STARTS_AT;
        cell.logs().set_time(at);
        cell.logs().set_time(STARTS_AT);
        assert_eq!(cell.keepers().now(), at);
        assert_eq!(log.time_window().await.unwrap().upper().0 - initial, at - STARTS_AT);
    }
}
