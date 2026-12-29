//! The disposal of the databases of a pool that ended by a drop, and of the ids that were retired before any birth.
//!
//! The standing says that a database ended, and by which order. The log says only that it takes no record any more. The storage
//! goes first, then the registers of the pool, and the control process takes the registers of the cell last. The standing stays
//! for good, so whoever asks late still reads the end.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cleanup_step;

use std::{collections::BTreeMap, sync::Arc};

use bijection_effects::WallClock;
use rtdb_cell_registers::{
    pool_logs::ScopedLog,
    records::{DatabaseEnd, DropBasis, DropOrder, DropRecord, EndedAt, EndingOrder, StandingRecord},
    standing::{Standing, TerminalDecision},
};
use rtdb_erasure::DisposalStep;
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_log::{MutationError, RtdbLog, StorageRefusal};
use rtdb_reclaim_ledger::{collection::DisposalEnd, deadline::{Deadline, Verdict}};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_store::register::{Cell, Db, Millis, NodeId, Pool};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use crate::databases::WriterDatabases;
use crate::maintenance::{due_queue::{DueKind, DueMarker, Invitation}, due_runner::PoolShardOwners, due_store::DueStore, executor::EndedDisposal};
use crate::disposable::{Disposable, Over, retire_orphan_log};

/// The disposal that a node runs over `databases` for the ended databases of `pool`.
pub fn ended_disposal(
    wall: Arc<dyn WallClock>, cell: Cell, pool: Pool, registers: DueStore, log: ScopedLog, databases: Arc<dyn WriterDatabases>,
) -> Arc<dyn EndedDisposal> {
    Arc::new(DisposalRunner::new(wall, cell, pool, registers, log, databases))
}

struct DisposalRunner {
    wall: Arc<dyn WallClock>,
    cell: Cell,
    pool: Pool,
    registers: DueStore,
    log: ScopedLog,
    databases: Arc<dyn WriterDatabases>,
    /// How many passes in a row each database's disposal was deferred here. A restarted node counts from zero again.
    deferred: parking_lot::Mutex<BTreeMap<uuid::Uuid, u32>>,
}

/// Publishes what an ended log owes, through the databases of this node.
struct EndedPublisher(Arc<dyn WriterDatabases>);

impl rtdb_erasure::OwedErases for EndedPublisher {
    fn publish<'a>(&'a self, _: &'a Arc<dyn RtdbLog>, ended: EndedDatabase) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(self.0.opener().finish_ended_erasure(ended.database()))
    }
}

#[async_trait::async_trait]
impl EndedDisposal for DisposalRunner {
    async fn dispose(&self, ending: &Disposable) -> Result<Option<Millis>> { DisposalRunner::dispose(self, ending).await }
}

impl DisposalRunner {
    fn new(
        wall: Arc<dyn WallClock>, cell: Cell, pool: Pool, registers: DueStore,
        log: ScopedLog, databases: Arc<dyn WriterDatabases>,
    ) -> Self {
        Self { wall, cell, pool, registers, log, databases, deferred: Default::default() }
    }

    /// Arms `DueKind::LateBirth` where an unbound timer of `db` is about to be cleared. The attempt that armed it can still run
    /// and write the birth root again, with the group names, tables and selectors of its owner. An attempt arms its timer before
    /// it asks whether the disposal was admitted, so every attempt that can still write has its timer here.
    async fn keep_late_birth(&self, db: Db) -> Result<()> {
        let armed = self.registers.timers().markers_of(&self.pool, &db.to_string()).await?;
        if !armed.iter().any(|marker| disposal_step::unbound_timer(marker.db() == Some(db), marker.kind == DueKind::Unbound)) { return Ok(()); }
        crate::lifecycle::seats::arm_late_birth(&self.registers, &self.log, self.databases.opener(), &self.pool, "disposal", db).await
    }

    /// Advances disposal and then expiry of the drop record, as the `dispose` timer asks.
    /// `Some(at)` asks the timer to fire again at `at` (milliseconds).
    async fn dispose(&self, ending: &Disposable) -> Result<Option<Millis>> {
        let step = self.dispose_storage(ending).await;
        if !cleanup_step::storage_complete(&step) {
            self.page_unfinished_drop(ending).await;
            return step;
        }
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if self.databases.opener().disposed(ending.db.0).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        self.finish_disposal(ending, now).await
    }

    /// `ending` as the collection takes it, over the log as it stands. The log of an unborn id goes here, because the collection
    /// knows no log of such an id.
    async fn checked(&self, ending: &Disposable) -> Result<EndedDatabase> {
        let db = ending.db;
        let log = &self.log.log;
        let (state, how, last_masking) = match &ending.over {
            Over::Unborn => {
                retire_orphan_log(log.as_ref(), db).await?;
                (None, DisposalEnd::Unborn, Lsn(0))
            }
            Over::Dropped { end, order } => {
                let state = log.state(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)?;
                let unwritten = unwritten_fork(self.databases.opener().store().as_ref(), db, *end).await?;
                let how = if unwritten { DisposalEnd::UnsealedFork { end: *end } } else { DisposalEnd::Dropped { end: *end } };
                (state, how, Lsn(order.last_masking))
            }
        };
        EndedDatabase::checked(db.0, state.as_ref(), how, last_masking, None).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::NOT_ENDED, format!("The log of {db} is not closed at the end that its standing states"))
        })
    }

    async fn finish_disposal(&self, ending: &Disposable, now: Millis) -> Result<Option<Millis>> {
        let db = ending.db;
        let opener = self.databases.opener();
        self.keep_late_birth(db).await?;
        forget_disposed_registers(&self.registers, &self.cell, &self.pool, db).await?;
        let time = &self.log.log;
        // An ended writer loses its keys and then its last request ends. What it stored in that time is in no root, and no later
        // pass lists this database, so its uploads, its staged payloads and its deadline copies are listed once more after that.
        let receipt = rtdb_reclaim_ledger::collection::CollectionRecords::new(opener.store().as_ref()).disposal_settled(db.0).await?;
        if let Some(receipt) = receipt
            && !self.databases.collection().clear_late_writes(&opener.domain_floor(), time, db.0, &receipt).await?
        {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let next = collect_drop_record(&self.registers, &self.pool, db, now, time.as_ref()).await?;
        let unborn = ending.over == Over::Unborn;
        let named = cleanup_step::check_unborn_name(next, unborn) && self.registers.control_records().named(&self.cell, db).await?.is_some();
        if disposal_step::arm_registers(next.is_none(), unborn, named) {
            let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::RegisterDisposal, db);
            self.registers.timers().arm(&marker, "disposal").await?;
        }
        Ok(next)
    }

    /// Pages the unfinished disposal of a dropped database against the deadline of its order. An unborn id has no deadline.
    async fn page_unfinished_drop(&self, ending: &Disposable) {
        let Some(record) = ending.drop_record() else { return };
        let deadline = Some(Timestamp(record.unreadable_by_micros));
        self.databases.collection()
            .page_unfinished_drop(&self.databases.opener().domain_floor(), &self.log.log, ending.db.0, deadline).await;
    }

    /// The deferred passes of `db` in a row before `step`, which counts too if it is deferred.
    fn deferrals(&self, db: uuid::Uuid, step: DisposalStep) -> u32 {
        let mut deferred = self.deferred.lock();
        if step != DisposalStep::Deferred {
            deferred.remove(&db);
            return 0;
        }
        let count = deferred.entry(db).or_insert(0);
        let before = *count;
        *count = disposal_step::increment_deferrals(before);
        before
    }

    /// The collection removes the log itself, once nothing needs its records any more.
    async fn dispose_storage(&self, ending: &Disposable) -> Result<Option<Millis>> {
        let ended = self.checked(ending).await?;
        let owed = EndedPublisher(Arc::clone(&self.databases));
        // A restore is a frame of the log, so no End takes one with it that could still store its record.
        let order = rtdb_erasure::DropOrder { expected_version: ending.ordered_version(), over_restore: false, owed: &owed };
        let floor = self.databases.opener().domain_floor();
        let step = self.databases.collection().dispose(&floor, &self.log.log, ended, order).await?;
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        // It has more to delete and waits for nothing, so it is no deferral.
        if disposal_step::resume_now(step == DisposalStep::Gone, rtdb_effects::act::stopped_short()) { return Ok(Some(now)); }
        Ok(disposal_retry(step, self.deferrals(ending.db.0, step), now))
    }
}

/// Whether `db` is a fork child that ended at `end` without a record or a root of its own.
async fn unwritten_fork(store: &rtdb_unit_store::unit_store::UnitStore, db: Db, end: u64) -> Result<bool> {
    let manifest = rtdb_unit_store::lineage::lineage(store, db.0).await?;
    let forked = manifest.born_of.is_some_and(|parent| parent.birth.fork_at().is_some());
    if !disposal_step::unwritten_fork(forked, end) { return Ok(false); }
    let root = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).read_root_register(db.0).await?;
    Ok(root.is_none())
}

/// The closed masking mark stays, so that no late publisher can open a new one.
async fn forget_disposed_registers(registers: &DueStore, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
    registers.control_records().forget_parked_seal(cell, db).await?;
    registers.control_records().forget_restore_time_fence(cell, db).await?;
    registers.control_records().forget_quarantine(cell, db).await?;
    let timers = registers.timers();
    for marker in timers.markers_of(pool, &db.to_string()).await? {
        if disposal_step::clear_before_disposal(marker.db() == Some(db), marker.kind == DueKind::Dispose, marker.kind.outlives_disposal()) {
            timers.clear_disposed(&marker).await?;
        }
    }
    Ok(())
}

/// How long a deferred disposal waits before its `dispose` marker fires again.
pub(crate) const DISPOSAL_RETRY_MS: Millis = 30_000;

/// The longest wait between two deferred passes. A pass can replay the whole log, and what it waits for can take days.
const DEFERRED_RETRY_MAX_MS: Millis = 15 * 60_000;

/// Collects the deadline after the completed drop's final retry window, as judged by the keepers.
pub(super) async fn collect_drop_record(
    registers: &DueStore, pool: &Pool, db: Db, now: Millis, time: &dyn rtdb_domain::time::TimeOracle,
) -> Result<Option<Millis>> {
    let drops = registers.control_records();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    let retain_through = crate::maintenance::due_runner::drop_deadline_retained_through(&record);
    let next = crate::maintenance::due_runner::drop_expiry_at(&record);
    if let Some(at) = disposal_step::expiry_wait(now, next) { return Ok(Some(at)); }
    let witnessed = time.time_window().await?;
    if !matches!(Deadline::from_micros(disposal_step::after_retention(retain_through)).judge(witnessed.into()), Verdict::Past) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "disposal").await?;
    drops.forget_drop(pool, db).await?;
    Ok(None)
}

/// `deferrals` is how many passes in a row were deferred before this one. Each doubles the wait.
pub(crate) fn disposal_retry(step: DisposalStep, deferrals: u32, now: Millis) -> Option<Millis> {
    match step {
        DisposalStep::Gone => None,
        DisposalStep::Deferred => {
            let delay = DISPOSAL_RETRY_MS * disposal_step::backoff_factor(deferrals);
            Some(now + disposal_step::cap_delay(delay, DEFERRED_RETRY_MAX_MS))
        }
        DisposalStep::Remaining { until } => Some(disposal_step::remaining_retry(until.0.div_euclid(1_000), now + 1_000)),
    }
}
#[cfg(test)]
#[test]
fn only_a_drop_or_a_retired_id_is_disposed_and_only_a_given_order_accounts_for_its_history() {
    let record = DropRecord {
        admitted_at_micros: Some(3), unreadable_by_micros: 10, origin: Default::default(), counters: Default::default(),
        basis: DropBasis::Ordered { expected_version: 4 },
    };
    let dropped = |record: &DropRecord| Disposable {
        db: Db(uuid::Uuid::from_u128(1)),
        over: Over::Dropped { end: 5, order: DropOrder { name: None, record: record.clone(), quarantine: None, last_masking: 5 } },
    };
    assert_eq!(dropped(&record).ordered_version(), Some(4));
    assert_eq!(dropped(&DropRecord { basis: DropBasis::Unbound, ..record }).ordered_version(), None);
    assert_eq!(Disposable { db: Db(uuid::Uuid::from_u128(1)), over: Over::Unborn }.ordered_version(), None);
}

#[cfg(test)]
#[test]
fn disposal_retry_uses_the_collection_outcome() {
    assert_eq!(disposal_retry(DisposalStep::Gone, 0, 1_000), None);
    let waits = [0, 1, 4, 5, u32::MAX].map(|deferrals| disposal_retry(DisposalStep::Deferred, deferrals, 1_000));
    assert_eq!(waits, [Some(31_000), Some(61_000), Some(481_000), Some(901_000), Some(901_000)]);
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(900_000) }, 0, 1_000), Some(2_000));
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(9_000_000) }, 0, 1_000), Some(9_000));
}

#[cfg(test)]
#[tokio::test]
async fn completed_storage_disposal_retires_timers_and_marks() {
    use crate::maintenance::due_queue::DueMarker;
    use rtdb_erase_ledger::masking_mark::MaskingMarkRegisters;
    use rtdb_cell_registers::{records::{ParkedSeal, QuarantineRecord, QuarantineStatus}, standing::KeptSeal};

    let registers = DueStore::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let domain = rtdb_store::register::Domain::new("d");
    let db = Db(uuid::Uuid::from_u128(1));
    let other = Db(uuid::Uuid::from_u128(2));
    let token = uuid::Uuid::from_u128(3);
    let parks = registers.control_records();
    let marks = MaskingMarkRegisters::new(registers.directory().shared());
    for db in [db, other] {
        parks.keep_parked_seal(&cell, db, &ParkedSeal { writer_epoch: 1, sealed: KeptSeal::decode(&[0, 0, 0, 0, 0, 0, 0, 7, 1]).unwrap() })
            .await.unwrap().applied().unwrap();
        marks.open_masking_mark(domain.as_str(), db).await.unwrap();
        marks.advance_masking_mark(domain.as_str(), db, 1, None, 1).await.unwrap();
        for writer_epoch in [2, 3] {
            let evidence = rtdb_cell_registers::records::QuarantineEvidenceRecord {
                database: db, writer_epoch, fault: "rtdb/head-damaged".into(),
            };
            let key = parks.quarantine_evidence_key(&cell, db, &evidence.digest()).unwrap();
            parks.quarantine_evidence().create(&key, &evidence).await.unwrap().applied().unwrap();
        }
        parks.record_quarantine(&cell, db, &QuarantineRecord {
            genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending,
        }).await.unwrap();
        registers.timers().arm(&DueMarker {
            pool: pool.clone(), at: 20, kind: DueKind::Unbound,
            id: format!("{db}.{}", token.simple()),
        }, "node").await.unwrap();
    }
    let dispose = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
    registers.timers().arm(&dispose, "node").await.unwrap();

    forget_disposed_registers(&registers, &cell, &pool, db).await.unwrap();
    forget_disposed_registers(&registers, &cell, &pool, db).await.unwrap();
    assert!(parks.parked_seal(&cell, db).await.unwrap().is_none());
    assert!(parks.parked_seal(&cell, other).await.unwrap().is_some());
    assert!(marks.masking_mark(domain.as_str(), db).await.unwrap().is_some(), "the mark outlives its database");
    assert!(marks.masking_mark(domain.as_str(), other).await.unwrap().is_some());
    assert!(parks.quarantine(&cell, db).await.unwrap().is_none());
    assert!(parks.quarantine(&cell, other).await.unwrap().is_some());
    for db in [db, other] {
        let prefix = rtdb_cell_records::records::ControlFamily::QuarantineEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();
        let incidents = parks.quarantine_evidence().list_page(&prefix, None, 3).await.unwrap();
        assert_eq!(incidents.into_items().len(), 2, "the evidence of an incident outlives its database");
    }
    let timers = registers.timers();
    assert_eq!(timers.markers_of(&pool, &db.to_string()).await.unwrap(), vec![dispose.clone()]);
    timers.clear(&dispose).await.unwrap();
    assert!(timers.markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

const REGISTER_DISPOSAL_PAGE_SIZE: usize = 128;

/// What the standing of a database proves to the control process, before it disposes the registers of that database.
enum RegistersOver {
    /// It was dropped, and this is recorded of its end.
    Dropped(EndedAt),
    /// The id was retired before any birth, for the whole cell. No database ended.
    Unborn,
}

/// The node that asks the control process to dispose an invitation's registers, as its peer certificate names it.
#[derive(Clone, Copy)]
pub(crate) struct DisposalRequester<'a> {
    pub pool: &'a Pool,
    pub node: &'a NodeId,
}

pub(crate) struct RegisterDisposer<'a>(pub(crate) &'a DueStore);

impl RegisterDisposer<'_> {
    async fn claimed_database(
        &self, pool: &Pool, node: &NodeId, owners: &dyn PoolShardOwners, now: Millis, key: &str,
    ) -> Result<Db> {
        let marker = DueMarker::parse(key)?;
        let db = disposal_step::invited(marker.db(), marker.kind == DueKind::RegisterDisposal, marker.pool == *pool)
            .ok_or_else(|| rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL, "The invitation is outside the sender's pool"))?;
        let claim = match self.0.timers().invitation(&marker).await? {
            Invitation::Absent => None,
            Invitation::Armed { claim } => claim,
        };
        let shard = disposal_step::claimed_shard(claim.map(|claim| (claim.node == *node, claim.shard)));
        if !shard.is_some_and(|shard| owners.ranks_first(pool, node, &shard.rank_key(pool), now)) {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_NOT_OWNER,
                format!("{node} holds no claim on {key} from a due shard of {pool} it owns")));
        }
        Ok(db)
    }

    /// The control process's side of register disposal (Pass C §3.6, T45): a node's role cannot delete the cell-scope
    /// route, name index and name binding, so the node that claimed a `register_disposal` invitation asks the control
    /// process, whose role can.
    ///
    /// The control process disposes for `requester` only while `requester` holds the claim on the invitation `key`
    /// names, taken from a due-queue shard it ranks first for in `owners` at `now`: a node's request reaches exactly the
    /// registers of a database whose disposal is due in a shard it owns. An invitation no longer armed was settled, or
    /// re-timed under another key by a renewal of the claim or by another runner, and the request is refused not-owner,
    /// so the requester re-routes and fires the item again under whatever key holds it now.
    ///
    /// The claim is the node's own write, so it proves only who asks, never that the database ended: the control process
    /// disposes only a database whose standing proves that ([`Self::proven_over`]), and only the registers of the claim's pool
    /// and of pools the database has left.
    pub(crate) async fn fire_register_disposal(
        &self, cell: &Cell, requester: &DisposalRequester<'_>, owners: &dyn PoolShardOwners, now: Millis, key: &str,
    ) -> Result<()> {
        let DisposalRequester { pool, node } = *requester;
        let db = self.claimed_database(pool, node, owners, now, key).await?;
        if self.0.control_records().dropped(pool, db).await?.is_some() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_PENDING, "The database's drop record is still retained"));
        }
        let over = self.proven_over(cell, pool, db, now).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL,
                format!("The standing of {db} does not prove that it ended in {pool}; its registers are not disposed"))
        })?;
        self.dispose_registers(cell, pool, db, over).await
    }

    /// How `db` is over in `pool`, and `None` for a database that lives, that another one carries on, or whose route names
    /// another pool. The standing is never deleted, so a repeat finds the same end. `now` is when the end is recorded.
    async fn proven_over(&self, cell: &Cell, pool: &Pool, db: Db, now: Millis) -> Result<Option<RegistersOver>> {
        let records = self.0.control_records();
        let Some(row) = records.read_standing(cell, db).await? else { return Ok(None) };
        let Some(ending) = Disposable::of(db, &row.value)? else { return Ok(None) };
        let Over::Dropped { end, order } = &ending.over else { return Ok(Some(RegistersOver::Unborn)) };
        let local = records.read_route(cell, db).await?.map(|route| route.value.pool == *pool);
        if !cleanup_step::route_allows_cleanup(local) { return Ok(None); }
        Ok(Some(RegistersOver::Dropped(EndedAt::of(row.value.revision(), *end, Some(&order.record), now))))
    }

    /// Disposes the registers of `db`, which is over in `pool`: its name, route, fork and timer registers in `pool` and in
    /// every pool it has left, then its cell-scope binding. A pool that still names `db` as its own is never touched, and
    /// the cell-scope binding then stays. How `db` ended is recorded for good before the binding goes, so a crash between
    /// the two leaves the binding, and the repeat finds the same record. The record keeps who may hear the end, which is read
    /// before the attach of a fork ends.
    ///
    /// The pool that reserved a birth has the registers of its name. So the record of a birth that another pool reserved stays
    /// for the timer of that pool, whose own disposal finds the id retired too.
    ///
    /// The birth record is read once, and only that version of it is forgotten. A birth that is reserved meanwhile stays.
    async fn dispose_registers(&self, cell: &Cell, pool: &Pool, db: Db, over: RegistersOver) -> Result<()> {
        let records = self.0.control_records();
        let (birth, read_at) = records.named(cell, db).await?.map(|record| (record.value, record.tag)).unzip();
        let reserved = birth.as_ref().and_then(|birth| {
            birth.provisioned.as_ref().map(|reserved| &reserved.pool)
        });
        let ended = matches!(over, RegistersOver::Dropped(_));
        if disposal_step::foreign_reservation(ended, reserved.is_some_and(|reserved| reserved != pool)) {
            return self.forget_disposed_dues(pool, db).await;
        }
        let admitted = records.ended_audience(cell, db).await?;
        self.dispose_bindings(cell, pool, db).await?;
        self.record_disposed_end(cell, pool, db, &birth, over, admitted).await?;
        self.forget_terminal_evidence(cell, db).await?;
        self.release_disposed_route(cell, pool, db).await?;
        if let Some(name) = birth.as_ref().and_then(|birth| birth.name.as_deref()) {
            records.forget_route_name(cell, name, db).await?;
        }
        self.forget_disposed_dues(pool, db).await?;
        if !records.forget_named_at(cell, db, read_at.as_ref()).await? {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_PENDING,
                format!("{db}'s birth record changed while its registers were disposed of")));
        }
        Ok(())
    }

    async fn dispose_bindings(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let records = self.0.control_records();
        let prefix = rtdb_cell_records::records::ControlFamily::NameIndex.prefix(cell.as_str(), &[&db.to_string()])?;
        let mut after: Option<String> = None;
        let mut named_elsewhere = None;
        loop {
            let page = records.store().list(prefix.as_str(), after.as_deref(), REGISTER_DISPOSAL_PAGE_SIZE).await?;
            for key in page.as_slice() {
                let (bound_pool, name) = key.strip_prefix(prefix.as_str()).and_then(|rest| rest.split_once('/')).ok_or_else(||
                    rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL, format!("Invalid database binding: {key}")))?;
                let bound_pool = Pool::new(bound_pool);
                let same_pool = bound_pool == *pool;
                let names_database = !same_pool && self.names_as_its_own(&bound_pool, name, db).await?;
                if disposal_step::keep_binding(same_pool, names_database) {
                    named_elsewhere = Some(bound_pool);
                    continue;
                }
                self.remove_disposed_binding(cell, &bound_pool, db, name).await?;
            }
            let Some(last) = page.resume() else { break };
            after = Some(last.clone());
        }
        if let Some(elsewhere) = named_elsewhere {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL,
                format!("{db} ended by a drop in {pool} but {elsewhere} still names it; its cell registers are kept")));
        }
        Ok(())
    }

    async fn remove_disposed_binding(&self, cell: &Cell, bound_pool: &Pool, db: Db, name: &str) -> Result<()> {
        let records = self.0.control_records();
        self.dispose_name(cell, bound_pool, db, name).await?;
        self.forget_disposed_dues(bound_pool, db).await?;
        let reg_key = rtdb_cell_records::records::ControlFamily::NameIndex.key(
            cell.as_str(),
            &[&db.to_string(), bound_pool.as_str(), name],
        )?;
        records.name_indexes().delete(&reg_key).await?;
        Ok(())
    }

    async fn record_disposed_end(
        &self, cell: &Cell, pool: &Pool, db: Db, birth: &Option<rtdb_cell_registers::records::NamedRecord>,
        over: RegistersOver, admitted: Option<rtdb_history::attachment::access::AttachmentAccess>,
    ) -> Result<()> {
        use rtdb_cell_registers::records::{EndedAccess, EndedDatabase, UnbornBirth};
        let records = self.0.control_records();
        // An earlier request that took the birth record had recorded the end.
        let Some(birth) = birth else { return Ok(()) };
        match over {
            RegistersOver::Dropped(at) => {
                let access = EndedAccess::of(db, pool, &admitted.unwrap_or_default());
                records.record_end(cell, db, &EndedDatabase::of(db, birth, DatabaseEnd::Dropped, at, access)).await
            }
            RegistersOver::Unborn => match birth.provisioned.as_ref().and_then(|reserved| UnbornBirth::of(db, reserved)) {
                Some(unborn) => records.record_unborn(cell, db, &unborn).await,
                None => Ok(()),
            },
        }
    }

    async fn release_disposed_route(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        let records = self.0.control_records();
        if let Some(route) = records.read_route(cell, db).await?
            && route.value.pool == *pool
        {
            records.forget_route(cell, pool, db, route.value.stamp()).await?;
        }
        // An import that never ended leaves its route reserved, and the pool could not retire over it.
        if let Some(held) = records.import_reservation(cell, db).await?.filter(|held| held.pool() == pool) {
            records.release_reserved(cell, db, &held).await?;
        }
        Ok(())
    }

    /// Deletes the evidence of every terminal decision about `db`. None of them ended it, and the order that did is in its
    /// standing.
    async fn forget_terminal_evidence(&self, cell: &Cell, db: Db) -> Result<()> {
        let records = self.0.control_records();
        let prefix = rtdb_cell_records::records::ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()])?;
        let evidence = records.terminal_evidence();
        let removable = rtdb_store::removable_family!(rtdb_cell_records::records::ControlFamily::TerminalSealEvidence.declaration());
        let mut after = None;
        loop {
            let page = evidence.list_page(&prefix, after.as_deref(), REGISTER_DISPOSAL_PAGE_SIZE).await?;
            for key in page.as_slice() {
                records.store().delete(&removable.removable_key(key)?).await?;
            }
            let Some(last) = page.resume() else { return Ok(()) };
            after = Some(last.clone());
        }
    }

    /// Whether `pool` still binds `name` to `db` as a database it holds (bound, or dropped there), rather than one that
    /// moved on from it or whose disposal there already began.
    async fn names_as_its_own(&self, pool: &Pool, name: &str, db: Db) -> Result<bool> {
        use rtdb_cell_registers::{ended_name::{NameHeld, still_names}, records::NameRecord};
        Ok(still_names(match self.0.control_records().name(pool, name).await?.map(|observed| observed.value) {
            None => NameHeld::Unrecorded,
            Some(NameRecord::Bound { db: bound, .. }) => NameHeld::Bound { ours: bound == db },
            Some(NameRecord::Dropped { db: bound }) => NameHeld::Dropped { ours: bound == db },
            Some(NameRecord::Moved { .. }) => NameHeld::Moved,
            Some(NameRecord::Retiring { .. }) => NameHeld::Retiring,
        }))
    }

    async fn forget_disposed_dues(&self, pool: &Pool, db: Db) -> Result<()> {
        let timers = self.0.timers();
        for marker in timers.markers_of(pool, &db.to_string()).await? {
            if disposal_step::disposed_timer(marker.db() == Some(db), marker.kind.outlives_disposal()) {
                timers.clear_disposed(&marker).await?;
            }
        }
        self.0.control_records().forget_due_report(pool, db).await
    }

    fn name_cleanup(
        record: &rtdb_cell_registers::records::NameRecord, db: Db,
    ) -> disposal_step::NameAction<Option<rtdb_cell_registers::records::RouteStamp>> {
        use rtdb_cell_registers::records::NameRecord;
        let retiring = match record {
            NameRecord::Retiring { route, .. } => Some(*route),
            NameRecord::Bound { .. } | NameRecord::Dropped { .. } | NameRecord::Moved { .. } => None,
        };
        disposal_step::name_action(record.database() == db, retiring)
    }

    async fn forget_name_route(
        &self, cell: &Cell, pool: &Pool, db: Db, name: &str, stamp: Option<rtdb_cell_registers::records::RouteStamp>,
    ) -> Result<()> {
        let records = self.0.control_records();
        if let Some(stamp) = stamp { records.forget_route(cell, pool, db, stamp).await?; }
        records.forget_route_name(cell, name, db).await
    }

    async fn dispose_name(&self, cell: &Cell, pool: &Pool, db: Db, name: &str) -> Result<()> {
        use disposal_step::NameAction;
        use rtdb_cell_registers::records::NameRecord;
        let records = self.0.control_records();
        loop {
            let route = records.read_route(cell, db).await?.filter(|route| route.value.pool == *pool);
            let Some(observed) = records.name(pool, name).await? else {
                return self.forget_name_route(cell, pool, db, name, route.map(|route| route.value.stamp())).await;
            };
            match Self::name_cleanup(&observed.value, db) {
                NameAction::Keep => return Ok(()),
                NameAction::ForgetName(stamp) => {
                    self.forget_name_route(cell, pool, db, name, stamp).await?;
                    if records.forget_name(pool, name, &observed).await? { return Ok(()); }
                }
                NameAction::MarkRetiring => {
                    let retiring = NameRecord::Retiring { db, route: route.map(|route| route.value.stamp()) };
                    records.put_name(pool, name, Some(&observed), &retiring).await?;
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn the_retired_cell_disposal_queue_key_refuses_timer_decoding() {
    let key = "register-disposal/c/00000000000000000000000000000001";
    assert!(DueMarker::parse(key).is_err());
}

/// The record of a drop that nobody ordered.
#[cfg(test)]
fn expired() -> DropRecord {
    DropRecord {
        admitted_at_micros: Some(4), unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(), basis: DropBasis::Unbound,
    }
}

/// Records that `db` was dropped at 5.
#[cfg(test)]
async fn drop_standing(records: &rtdb_cell_registers::records::ControlRecords, cell: &Cell, db: Db) {
    records.create_standing(cell, db, &Standing::default()).await.unwrap().applied().unwrap();
    let live = records.read_standing(cell, db).await.unwrap().unwrap();
    let order = EndingOrder::Drop(DropOrder { name: None, record: expired(), quarantine: None, last_masking: 5 });
    records.end_at(cell, &live, 5, order).await.unwrap().applied().unwrap();
}

/// Binds each pool to a storage domain, as a deployment does before a pool serves.
#[cfg(test)]
async fn bind_pools(records: &rtdb_cell_registers::records::ControlRecords, pools: &[&Pool]) {
    for pool in pools {
        records.bind_pool_domain(pool, &rtdb_identity_records::issuer_records::StorageBinding::in_memory("domain")).await.unwrap();
    }
}

/// Test owners in which every node ranks first for every shard.
#[cfg(test)]
struct EveryOwner;

#[cfg(test)]
impl PoolShardOwners for EveryOwner {
    fn ranks_first(&self, _pool: &Pool, _node: &NodeId, _rank_key: &str, _now: Millis) -> bool { true }
}

/// Claims `marker`'s armed invitation for `by`, as a firing shard owner does, and returns the claim's successor.
#[cfg(test)]
async fn claimed(registers: &DueStore, marker: &DueMarker, by: &NodeId) -> crate::maintenance::due_queue::DueWork {
    let timers = registers.timers();
    let work = timers.due(&marker.pool, &marker.prefix(), marker.at, 16).await.unwrap().into_iter()
        .find(|work| work.marker == *marker).expect("the invitation is queued in its root shard");
    timers.retime(&work, marker.at, marker.at + 1_000, crate::maintenance::due_queue::Attempt::Claim { by }).await.unwrap().expect("the claim wins").work
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_checks_the_pool_and_retains_a_recreated_route() {
    use rtdb_cell_registers::records::{DropRecord, NameRecord, NamedRecord};

    let space = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let node = DueStore::new(space.clone());
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db = Db(uuid::Uuid::from_u128(1));
    let next = Db(uuid::Uuid::from_u128(2));
    let name = "orders";
    let node_id = NodeId::new("n");
    let requester = DisposalRequester { pool: &pool, node: &node_id };
    let records = node.control_records();
    bind_pools(&records, &[&pool]).await;
    records.index_name(&cell, db, &pool, name).await.unwrap();
    records.claim_route(&cell, name, &pool, db, true).await.unwrap();
    records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
    drop_standing(&records, &cell, db).await;
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    let timers = node.timers();
    timers.arm(&disposal, "node").await.unwrap();
    let other = (3..).map(|id| Db(uuid::Uuid::from_u128(id)))
        .map(|db| DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db))
        .find(|other| other.prefix() != disposal.prefix()).unwrap();
    timers.arm(&other, "node").await.unwrap();
    let claim = claimed(&node, &disposal, &node_id).await;
    let key = claim.marker.key();
    let drop = DropRecord { admitted_at_micros: None, unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
    records.record_drop(&pool, db, &drop).await.unwrap();
    assert!(RegisterDisposer(&node).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.is_err());
    let elsewhere = Pool::new("other");
    let foreign = DisposalRequester { pool: &elsewhere, node: &node_id };
    assert!(RegisterDisposer(&node).fire_register_disposal(&cell, &foreign, &EveryOwner, 0, &key).await.is_err());
    assert!(records.name(&pool, name).await.unwrap().is_some());
    records.forget_drop(&pool, db).await.unwrap();
    let stamp = records.read_named_route(&cell, name).await.unwrap().unwrap().value.stamp();
    let observed = records.name(&pool, name).await.unwrap().unwrap();
    records.put_name(&pool, name, Some(&observed), &NameRecord::Retiring { db, route: Some(stamp) }).await.unwrap();
    records.forget_route(&cell, &pool, db, stamp).await.unwrap();
    records.claim_route(&cell, name, &pool, next, true).await.unwrap();
    let replacement = records.read_named_route(&cell, name).await.unwrap().unwrap().tag;

    let control = DueStore::new(space);
    RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
    RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
    assert!(timers.armed(&claim.marker).await.unwrap(), "disposal leaves the claim to the firing node to settle");
    timers.settle(&claim, 0).await.unwrap();
    let settled = RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await;
    assert_eq!(settled.expect_err("an invitation no longer armed re-routes").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL_NOT_OWNER);
    assert!(timers.armed(&other).await.unwrap());
    assert_eq!(records.read_named_route(&cell, name).await.unwrap().unwrap().tag, replacement);
    assert!(records.name(&pool, name).await.unwrap().is_none());
    assert!(records.named(&cell, db).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_refuses_a_node_that_does_not_hold_the_claim_from_a_shard_it_owns() {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord};

    /// Owners in which exactly `node` ranks first, for exactly `rank_key`.
    struct OwnerOf { node: NodeId, rank_key: String }

    impl PoolShardOwners for OwnerOf {
        fn ranks_first(&self, _pool: &Pool, node: &NodeId, rank_key: &str, _now: Millis) -> bool {
            *node == self.node && rank_key == self.rank_key
        }
    }

    let registers = DueStore::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db = Db(uuid::Uuid::from_u128(1));
    let name = "orders";
    let records = registers.control_records();
    bind_pools(&records, &[&pool]).await;
    records.index_name(&cell, db, &pool, name).await.unwrap();
    records.claim_route(&cell, name, &pool, db, true).await.unwrap();
    records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
    drop_standing(&records, &cell, db).await;
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let (owner, stranger) = (NodeId::new("owner"), NodeId::new("stranger"));
    let as_owner = DisposalRequester { pool: &pool, node: &owner };
    let as_stranger = DisposalRequester { pool: &pool, node: &stranger };
    let not_owner = |result: Result<()>| {
        assert_eq!(result.expect_err("refused").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL_NOT_OWNER);
    };

    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &EveryOwner, 0, &disposal.key()).await);
    let claim = claimed(&registers, &disposal, &owner).await;
    let key = claim.marker.key();
    let claimed_from = disposal.prefix();
    let owns = OwnerOf { node: owner.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_stranger, &EveryOwner, 0, &key).await);
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_stranger, &owns, 0, &key).await);
    let moved = OwnerOf { node: stranger.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &moved, 0, &key).await);
    let elsewhere = crate::maintenance::due_queue::DueBucket::roots().into_iter().find(|shard| *shard != claimed_from).unwrap();
    let other_shard = OwnerOf { node: owner.clone(), rank_key: elsewhere.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &other_shard, 0, &key).await);
    assert!(records.named(&cell, db).await.unwrap().is_some(), "a refused request disposes nothing");
    assert!(records.name(&pool, name).await.unwrap().is_some());
    assert!(records.read_named_route(&cell, name).await.unwrap().is_some());

    RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &owns, 0, &key).await.unwrap();
    assert!(records.named(&cell, db).await.unwrap().is_none());
    assert!(records.name(&pool, name).await.unwrap().is_none());
    assert!(records.read_named_route(&cell, name).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_refuses_a_database_whose_standing_does_not_prove_its_drop() {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord};

    let registers = DueStore::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let db = Db(uuid::Uuid::from_u128(1));
    let name = "orders";
    let records = registers.control_records();
    bind_pools(&records, &[&pool]).await;
    records.index_name(&cell, db, &pool, name).await.unwrap();
    records.claim_route(&cell, name, &pool, db, true).await.unwrap();
    records.put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let node = NodeId::new("n");
    let requester = DisposalRequester { pool: &pool, node: &node };
    let key = claimed(&registers, &disposal, &node).await.marker.key();
    let refused = async || {
        let refused = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await;
        assert_eq!(refused.expect_err("only a drop here gives the registers up").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL);
        assert!(records.named(&cell, db).await.unwrap().is_some(), "a refused request disposes nothing");
        assert!(records.ended(&cell, db).await.unwrap().is_none(), "a refused request records no end");
        assert!(records.name(&pool, name).await.unwrap().is_some());
        assert!(records.read_named_route(&cell, name).await.unwrap().is_some());
    };
    refused().await;
    records.create_standing(&cell, db, &Standing::default()).await.unwrap().applied().unwrap();
    refused().await;

    let live = records.read_standing(&cell, db).await.unwrap().unwrap();
    let order = EndingOrder::Drop(DropOrder { name: None, record: expired(), quarantine: None, last_masking: 5 });
    records.end_at(&cell, &live, 5, order).await.unwrap().applied().unwrap();
    for now in [80, 81] {
        RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, now, &key).await.expect("a repeat changes nothing");
        assert!(records.named(&cell, db).await.unwrap().is_none());
        assert!(records.name(&pool, name).await.unwrap().is_none());
        let ended = records.ended(&cell, db).await.unwrap().expect("the end outlives the birth record");
        assert_eq!(ended.end, DatabaseEnd::Dropped);
        assert_eq!(ended.at, Some(EndedAt {
            head_version: live.value.revision() + 1, position: 5, unreadable_by_micros: Some(10), dropped_at_micros: Some(4), ordered: Some(false),
            recorded_at_millis: 80,
        }));
        assert!(ended.was_born_with(db, db.0.as_bytes()));
        assert_eq!(ended.access.as_ref().map(|access| &access.pool), Some(&pool), "a grant has to cover the pool of the end");
    }
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_keeps_every_register_of_a_pool_that_still_names_the_database() {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord};

    let registers = DueStore::in_memory();
    let cell = Cell::new("c");
    let (pool, other) = (Pool::new("p"), Pool::new("q"));
    let db = Db(uuid::Uuid::from_u128(1));
    let name = "orders";
    let records = registers.control_records();
    for location in [&pool, &other] {
        records.index_name(&cell, db, location, name).await.unwrap();
        records.put_name(location, name, None, &NameRecord::bound(db)).await.unwrap();
    }
    drop_standing(&records, &cell, db).await;
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let elsewhere = DueMarker::of_db(other.clone(), 0, DueKind::Collect, db);
    registers.timers().arm(&elsewhere, "node").await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let node = NodeId::new("n");
    let requester = DisposalRequester { pool: &pool, node: &node };
    let key = claimed(&registers, &disposal, &node).await.marker.key();

    let refused = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await;
    assert_eq!(refused.expect_err("another pool still names the database").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL);
    assert!(records.name(&pool, name).await.unwrap().is_none(), "the claim's own pool is disposed");
    assert_eq!(records.name(&other, name).await.unwrap().unwrap().value, NameRecord::bound(db));
    assert!(registers.timers().armed(&elsewhere).await.unwrap());
    assert!(records.named(&cell, db).await.unwrap().is_some(), "the cell-scope binding stays while a pool names the database");
}

/// An import that stopped before it published its database leaves a reserved route. The pool retires once the database is gone.
#[cfg(test)]
#[tokio::test]
async fn register_disposal_gives_up_the_route_that_an_import_reserved() {
    let registers = DueStore::in_memory();
    let (cell, pool, node, db) = (Cell::new("c"), Pool::new("p"), NodeId::new("n"), Db(uuid::Uuid::from_u128(9)));
    let records = registers.control_records();
    bind_pools(&records, &[&pool]).await;
    records.reserve_import(&cell, &pool, db).await.unwrap();
    drop_standing(&records, &cell, db).await;
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let key = claimed(&registers, &disposal, &node).await.marker.key();
    let requester = DisposalRequester { pool: &pool, node: &node };
    records.drain_route_pool(&cell, &pool).await.unwrap();
    assert!(records.route_in_pool(&cell, &pool).await.unwrap().is_some());
    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
    assert!(records.route_in_pool(&cell, &pool).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_accepts_an_id_that_was_retired_unborn() {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord, Provisioned, RetryId};

    for reserved in [Pool::new("p"), Pool::new("q")] {
        let registers = DueStore::in_memory();
        let cell = Cell::new("c");
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(9));
        let name = "abandoned-orders";
        let records = registers.control_records();
        bind_pools(&records, &[&pool]).await;
        records.index_name(&cell, db, &reserved, name).await.unwrap();
        records.claim_route(&cell, name, &reserved, db, true).await.unwrap();
        records.put_name(&reserved, name, None, &NameRecord::bound(db)).await.unwrap();
        records.retire_unborn(&cell, db).await.unwrap().applied().unwrap();
        let owner = RetryId::new("alice", b"monday");
        records.create_named(&cell, db, &NamedRecord {
            provisioned: Some(Provisioned {
                owner: owner.clone(), request: "aa".into(), pool: reserved.clone(), stale_work_bound_micros: None, held_until_micros: Some(7),
            }),
            ..NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
        let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        registers.timers().arm(&disposal, "node").await.unwrap();
        let node = NodeId::new("n");
        let requester = DisposalRequester { pool: &pool, node: &node };
        let key = claimed(&registers, &disposal, &node).await.marker.key();

        RegisterDisposer(&registers)
            .fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key)
            .await
            .unwrap();
        if reserved != pool {
            assert!(records.named(&cell, db).await.unwrap().is_some(), "the birth that the other pool reserved keeps its record");
            assert!(records.unborn_birth(&cell, db).await.unwrap().is_none());
            assert!(records.name(&reserved, name).await.unwrap().is_some());
            continue;
        }
        assert!(records.named(&cell, db).await.unwrap().is_none());
        assert!(records.name(&pool, name).await.unwrap().is_none());
        assert!(records.read_named_route(&cell, name).await.unwrap().is_none());
        let unborn = records.unborn_birth(&cell, db).await.unwrap().expect("the caller of the birth can still learn its end");
        assert!(unborn.was_ordered_by(db, &owner, "aa"));
        assert!(records.ended(&cell, db).await.unwrap().is_none(), "no database ended");
    }
}

#[cfg(test)]
mod tests;
