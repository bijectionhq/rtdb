#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;

use std::{collections::BTreeMap, sync::Arc};

use logkeeper_contract::{Checkpoint, Head, Refusal, Versioned};
use rtdb_log::{DeadlineVerdict, KeeperTime, LastHead, PoolLog, WitnessedDeadline, log_error};
use rtdb_log::{ended::{HeadEnd, LogEnded}, log_address, refusal::is_retired_unborn};
use rtdb_store::register::{Cell, Db, Millis, NodeId, Pool};
use {logkeeper_effects::WallClock, rtdb_value::{error::{IncorrectKind, Kind, Result}, timestamp::Timestamp}};
use rtdb_cell_registers::records::{ControlRecords, DatabaseEnd, DropBasis, DropRecord, EndedAt, DropCoverage, DropStatement};
use rtdb_cell_registers::registers_step::{HeadProof, RegistersNext, registers_next};
use rtdb_erasure::{DisposalStep, DropOrder, RuledDrop};
use rtdb_reclaim::{EndedBranch, StatementDigest, OrderedHolds};

use crate::{databases::WriterDatabases, head_evidence::feed_end};
use rtdb_cell_due::{due_queue::{DueKind, DueMarker, Invitation}, due_runner::PoolShardOwners, due_store::DueStore};

pub(crate) struct DisposalRunner {
    wall: Arc<dyn WallClock>,
    cell: Cell,
    pool: Pool,
    registers: DueStore,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    /// How many passes in a row each database's disposal was deferred here. A restarted node counts from zero again.
    deferred: parking_lot::Mutex<BTreeMap<uuid::Uuid, u32>>,
}

/// Answers of keeper stores that the operator recorded as destroyed, since this process started.
static DESTROYED_STORE_ANSWERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How often a keeper store answered here although the operator recorded it as destroyed. A loss can have been declared
/// on that record.
pub fn destroyed_store_answers() -> u64 {
    DESTROYED_STORE_ANSWERS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Raises the alarm for `member`, which answered although the operator's `statement` says that its store no longer exists.
pub(crate) fn destroyed_store_answered(member: &logkeeper_contract::Member, statement: &str) {
    DESTROYED_STORE_ANSWERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    tracing::error!(?member, statement, "A keeper store that is recorded as destroyed answered");
}

/// The operator's records of destroyed keeper stores, as the passes and the writers of one cell read them.
pub(crate) struct RecordedStores {
    records: ControlRecords,
    cell: Cell,
}

impl RecordedStores {
    pub(crate) fn new(records: ControlRecords, cell: Cell) -> Self { Self { records, cell } }
}

impl rtdb_log::unread::DestroyedStores for RecordedStores {
    fn statement<'a>(&'a self, member: &'a logkeeper_contract::Member) -> logkeeper_contract::BoxFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            Ok(self.records.destroyed_keeper_store(&self.cell, member).await?.map(|record| record.into_statement()))
        })
    }

    fn answered(&self, member: &logkeeper_contract::Member, statement: &str) {
        destroyed_store_answered(member, statement);
    }
}

/// Publishes what an ended log owes, through the databases of this node.
struct EndedPublisher(Arc<dyn WriterDatabases>);

impl rtdb_erasure::OwedErases for EndedPublisher {
    fn publish<'a>(&'a self, log: &'a rtdb_log::DatabaseLog, ended: LogEnded) -> logkeeper_contract::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let head = log.head().await.map_err(log_error)?;
            if !disposal_step::selected_end(matches!(&head.value, Head::Ended { .. }), head.value.recorded().0, ended.end().0) {
                return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_cell_registers::errors::REGISTER_DISPOSAL_PENDING, "The selected disposal head changed",
                ));
            }
            self.0.opener().finish_ended_erasure(log.clone(), head).await
        })
    }
}

/// The order that the End itself selected.
enum SelectedOrder {
    /// A terminal decision's End names its drop in the terminal register, not in an envelope, so nothing ties a stored
    /// order to it.
    Unnamed,
    Record(DropRecord),
    /// Nobody ordered the end of a discarded fork.
    Discard,
}

/// What a drop's order states for its family: its statement, but only from the stored record, and only where the End
/// selected exactly that record. Everything else is unknown, which counts as a hold. So does `TargetOnly`: it says nothing
/// about a relative or an unreadable range. A statement about another database than `dropped` was
/// refused with its order, and here it is unknown as well. The writer epoch is the one that the drop was accepted under.
fn ordered_holds(dropped: Db, stored: Option<&DropRecord>, selected: &SelectedOrder) -> OrderedHolds {
    let (Some(stored), SelectedOrder::Record(record)) = (stored, selected) else {
        return OrderedHolds::Unknown;
    };
    let DropBasis::Ordered(statement) = &stored.basis else { return OrderedHolds::Unknown };
    if !disposal_step::clears_family(record == stored, statement.dropped == dropped, statement.evidence().covers_family_member()) {
        return OrderedHolds::Unknown;
    }
    let Ok(decision) = serde_json::to_string(statement) else { return OrderedHolds::Unknown };
    OrderedHolds::Clear {
        decision, listed: Some(statement.listed.0.as_u128()), ended: ended_branch(statement),
        writer_epoch: stored.origin.scope_epoch, ruling: ruling(statement),
    }
}

/// The branch whose recorded end the statement names. A branch under any other statement is judged by the drop of its original.
fn ended_branch(statement: &DropStatement) -> Option<EndedBranch> {
    match statement.coverage {
        DropCoverage::EndedBranch { parent } =>
            Some(EndedBranch { branch: statement.dropped.0.as_u128(), original: parent.0.as_u128() }),
        DropCoverage::Family { .. } | DropCoverage::TargetOnly => None,
    }
}

/// The owner's statement that the order rests on. The end of a branch is judged by the ids that it names.
fn ruling(statement: &DropStatement) -> Option<StatementDigest> {
    match statement.coverage {
        DropCoverage::Family { statement, .. } => {
            let mut halves = [[0_u8; 16]; 2];
            for (half, byte) in halves.iter_mut().flatten().zip(statement) { *half = byte; }
            let [high, low] = halves.map(u128::from_be_bytes);
            Some(StatementDigest { high, low })
        }
        DropCoverage::EndedBranch { .. } | DropCoverage::TargetOnly => None,
    }
}

/// What the drop of `dropped` tells its branches. It is judged by the same reading as the disposal of `dropped` itself.
fn ruled_drop(dropped: Db, stored: Option<&DropRecord>, selected: &SelectedOrder) -> Option<RuledDrop> {
    let OrderedHolds::Clear { ruling: Some(ruling), writer_epoch, listed, .. } = ordered_holds(dropped, stored, selected) else { return None };
    // Only an original that founded its family tells its branches anything, and its own order lists it.
    if listed != Some(dropped.0.as_u128()) { return None; }
    Some(RuledDrop { ruling, writer_epoch, fence: stored?.basis.fence_told().and_then(|told| told.fence).map(|at| at.0) })
}

/// The drops of one pool, read from their Ends and their stored orders.
struct PoolDrops<'p> {
    log: &'p PoolLog,
    records: ControlRecords,
    pool: &'p Pool,
}

impl PoolDrops<'_> {
    async fn read(&self, db: Db) -> Result<Option<RuledDrop>> {
        use crate::lifecycle::acts::DropEvidence;

        let log = self.log.database(db.0);
        let head = log.head().await.map_err(log_error)?;
        rtdb_log::checked_head(&log, &head.value)?;
        if !log.holds_pool(&head) || feed_end(&head)? != Some(HeadEnd::Dropped) { return Ok(None); }
        let bytes = log.terminal_evidence(&head).await.map_err(log_error)?;
        let (selected, _) = crate::lifecycle::pool_heads::decode_drop_envelope(&log.db, &head, &bytes)?;
        let DropEvidence::Named { record, .. } = selected else { return Ok(None) };
        let stored = self.records.dropped(self.pool, db).await?;
        Ok(ruled_drop(db, stored.as_ref(), &SelectedOrder::Record(record)))
    }
}

impl rtdb_erasure::RuledDrops for PoolDrops<'_> {
    fn of<'a>(&'a self, database: uuid::Uuid) -> logkeeper_contract::BoxFuture<'a, Option<RuledDrop>> {
        Box::pin(async move {
            self.read(Db(database)).await.unwrap_or_else(|error| {
                tracing::warn!(db = %database, code = %error.code.name, "The drop of a branch's original is unread, which settles nothing for the branch");
                None
            })
        })
    }
}

/// Only the winning publication admits a fresh walk. A timer may race
/// the post-seal write, including after a lost End reply.
/// A discarded fork publishes no Drop record, so its selected End alone admits the walk.
pub(crate) async fn published_held_tail(
    records: &rtdb_cell_registers::records::ControlRecords, pool: &Pool,
    selected: Option<&rtdb_cell_registers::records::DropRecord>, ended: LogEnded, log: &rtdb_log::DatabaseLog,
    head: &Versioned<Head>, batch: &logkeeper_contract::BatchSeal,
) -> Result<Option<LogEnded>> {
    if let Some(selected) = selected
        && records.dropped(pool, Db(ended.db())).await?.as_ref() != Some(selected)
    {
        return Ok(None);
    }
    ended.certify_held_tail(log, head, batch).await.map(Some)
}

impl DisposalRunner {
    pub(crate) fn new(
        wall: Arc<dyn WallClock>, cell: Cell, pool: Pool, registers: DueStore,
        log: PoolLog, databases: Arc<dyn WriterDatabases>,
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
    pub(crate) async fn dispose_until(&self, mut ended: LogEnded) -> Result<Option<Millis>> {
        let db = Db(ended.db());
        let (mut order, mut over_restore) = (SelectedOrder::Unnamed, false);
        if ended.kind() != rtdb_log::ended::EndKind::Unborn {
            let log = self.log.database(db.0);
            let head = log.head().await.map_err(log_error)?;
            rtdb_log::checked_head(&log, &head.value)?;
            if !disposal_step::dispose_head(
                log.holds_pool(&head), matches!(&head.value, Head::Ended { .. }), head.value.recorded() == ended.end(),
            ) {
                return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL, "The selected disposal head changed"));
            }
            let end = feed_end(&head)?;
            let mut selected_incident = None;
            if end == Some(HeadEnd::Dropped) {
                let bytes = log.terminal_evidence(&head).await.map_err(log_error)?;
                let (selected, held) = crate::lifecycle::pool_heads::decode_drop_envelope(&log.db, &head, &bytes)?;
                over_restore = crate::lifecycle::pool_heads::ended_over_restore(&bytes);
                use crate::lifecycle::{acts::DropEvidence, desk::DropScope};
                // The End of an empty disputed segment names its incident too, and holds no batch.
                if let DropEvidence::Named { scope: DropScope::Quarantined { evidence_digest, .. }, .. } = &selected {
                    selected_incident = Some(*evidence_digest);
                }
                use disposal_step::Envelope;
                let record = disposal_step::selected_record(match &selected {
                    DropEvidence::Named { record, .. } => Envelope::Named(record),
                    DropEvidence::Unbound { record } => Envelope::Unbound(record),
                    DropEvidence::ForkDiscard { .. } => Envelope::ForkDiscard,
                });
                order = record.map_or(SelectedOrder::Discard, |record| SelectedOrder::Record(record.clone()));
                if let Some(batch) = held {
                    let opener = self.databases.opener();
                    let store = opener.store();
                    let ledger = rtdb_reclaim_ledger::collection::CollectionRecords::new(store.as_ref());
                    // Final retirement precedes the sweep. After it lands the
                    // same segment may already have lost its key on retry.
                    let retired = ledger.has_final_retirement(db.0).await?;
                    let admitted = !retired && ledger.disposal_admitted(db.0).await?;
                    if disposal_step::open_held_tail(retired, admitted) {
                        match published_held_tail(
                            &self.registers.control_records(), &self.pool, record, ended, &log, &head, &batch,
                        ).await {
                            Ok(Some(checked)) => ended = checked,
                            Ok(None) => {
                                self.page_unfinished_drop(db.0).await;
                                return Ok(Some(rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()) + DISPOSAL_RETRY_MS));
                            }
                            // An outage gives the same error as a lost segment. The disposal finishes without this segment only
                            // once `account_uncovered` proves it lost, and otherwise waits for the next pass.
                            Err(error) => tracing::warn!(%db, code = %error.code.name, "A dropped database's last segment did not open"),
                        }
                    }
                }
            } else {
                log.require_end_envelope(&head).await.map_err(log_error)?;
            }
            if disposal_step::inspect_incident(
                matches!(&head.value, Head::Ended { .. }),
                matches!(&head.value, Head::Ended { cut, .. } if Checkpoint::names_root(&cut.opaque_root_digest)),
            )
                && let Some(active) = self.registers.control_records().quarantine(&self.cell, db).await?.filter(|q| q.active())
            {
                let incident = rtdb_cell_registers::records::QuarantineEvidenceRecord {
                    database: db, genesis: active.genesis, held: active.held, sent: active.sent,
                };
                if selected_incident != Some(incident.digest()) {
                    self.page_unfinished_drop(db.0).await;
                    return Ok(Some(rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()) + DISPOSAL_RETRY_MS));
                }
            }
            if disposal_step::check_inheritance(ended.kind() == rtdb_log::ended::EndKind::Dropped, end == Some(HeadEnd::Dropped))
                && unwritten_fork(self.databases.opener().store().as_ref(), db, ended.end().0).await?
            {
                ended = LogEnded::unsealed_fork(db.0, &head)?;
            }
        }
        let step = self.dispose_step(ended, &order, over_restore).await;
        if !matches!(step, Ok(None)) {
            self.page_unfinished_drop(ended.db()).await;
            return step;
        }
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let opener = self.databases.opener();
        if opener.disposed(ended.db()).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        self.keep_late_birth(db).await?;
        forget_disposed_registers(&self.registers, &self.cell, &self.pool, db).await?;
        let time = KeeperTime::new(&self.log.database(ended.db()));
        // An ended writer loses its keys and then its last request ends. What it stored in that time is in no head, and no later
        // pass lists this database, so its uploads, its staged payloads and its deadline copies are listed once more after that.
        let receipt = rtdb_reclaim_ledger::collection::CollectionRecords::new(opener.store().as_ref()).disposal_settled(ended.db()).await?;
        if let Some(receipt) = receipt
            && !self.databases.collection().clear_late_writes(&opener.domain_floor(), &time, ended.db(), &receipt).await?
        {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let unread = rtdb_log::deadline::UnreadHead::of_ended(&ended);
        rtdb_cell_due::due_runner::row_deadlines::forget_copies(
            &self.registers, &self.pool, self.cell.as_str(), unread, &opener.settings().memory,
        ).await?;
        let next = collect_drop_record(&self.registers, &self.pool, db, now, &time).await?;
        let unborn = ended.kind() == rtdb_log::ended::EndKind::Unborn;
        let named = next.is_none() && unborn && self.registers.control_records().named(&self.cell, db).await?.is_some();
        let held = named && self.registers.control_records().fork_disposition(&self.pool, db).await?.is_some_and(|state| {
            use rtdb_cell_registers::records::ForkDisposition;
            disposal_step::keep_birth(
                matches!(state.value, ForkDisposition::Discarding { .. }),
                matches!(state.value, ForkDisposition::Discarded { .. }),
            )
        });
        if disposal_step::arm_registers(next.is_none(), unborn, named, held) {
            let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::RegisterDisposal, db);
            self.registers.timers().arm(&marker, "disposal").await?;
        }
        Ok(next)
    }

    /// Pages `db`'s unfinished disposal against the deadline its drop act recorded in this pool, or unconditionally where
    /// that record cannot be read.
    async fn page_unfinished_drop(&self, db: uuid::Uuid) {
        let (opener, collection) = (self.databases.opener(), self.databases.collection());
        let time = KeeperTime::new(&self.log.database(db));
        match self.registers.control_records().dropped(&self.pool, Db(db)).await {
            Ok(Some(record)) => {
                collection.page_unfinished_drop(&opener.domain_floor(), &time, db, Some(Timestamp(record.unreadable_by_micros))).await;
            }
            Ok(None) => tracing::warn!(%db, "A disposal runs for a database whose drop records no deadline in this pool"),
            Err(error) => {
                tracing::warn!(%db, code = %error.code.name, "A drop's deadline is unread; the unfinished disposal pages");
                collection.page_unfinished_drop(&opener.domain_floor(), &time, db, None).await;
            }
        }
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

    async fn dispose_step(&self, ended: LogEnded, selected: &SelectedOrder, over_restore: bool) -> Result<Option<Millis>> {
        let records = self.registers.control_records();
        let holds = match records.dropped(&self.pool, Db(ended.db())).await {
            Ok(stored) => ordered_holds(Db(ended.db()), stored.as_ref(), selected),
            Err(error) => {
                tracing::warn!(db = %ended.db(), code = %error.code.name, "A drop's order is unread, which counts as a legal hold");
                OrderedHolds::Unknown
            }
        };
        let dropped = PoolDrops { log: &self.log, records: records.clone(), pool: &self.pool };
        let destroyed = RecordedStores::new(records, self.cell.clone());
        let owed = EndedPublisher(Arc::clone(&self.databases));
        let order = DropOrder { holds, over_restore, destroyed: &destroyed, owed: &owed, dropped: &dropped };
        let step = self.databases.collection().dispose(&self.databases.opener().domain_floor(), &self.log, ended, order).await?;
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        // It has more to delete and waits for nothing, so it is no deferral.
        if disposal_step::resume_now(step == DisposalStep::Gone, rtdb_effects::act::stopped_short()) { return Ok(Some(now)); }
        let next = disposal_retry(step, self.deferrals(ended.db(), step), now);
        // A whole-database destroy can lift the hold before the expiry in the terminal register.
        if let DisposalStep::Remaining { until } = step
            && ended.retain_until() == Some(until)
        {
            return Ok(next.map(|at| disposal_step::retention_retry(at, now + DISPOSAL_RETRY_MS)));
        }
        Ok(next)
    }
}

/// Whether `db` is a fork child that ended at `end` without a record or a root of its own.
async fn unwritten_fork(store: &rtdb_unit_store::unit_store::UnitStore, db: Db, end: u64) -> Result<bool> {
    let manifest = rtdb_lineage::lineage::lineage(store, db.0).await?;
    let forked = manifest.born_of.is_some_and(|parent| parent.birth.fork_at().is_some());
    if !disposal_step::unwritten_fork(forked, end) { return Ok(false); }
    let root = rtdb_reclaim_ledger::collection::CollectionRecords::new(store).read_root_register(db.0).await?;
    Ok(root.is_none())
}

/// The closed masking mark stays, so that no late publisher can open a new one.
async fn forget_disposed_registers(registers: &DueStore, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
    let shared = registers.directory().shared();
    registers.control_records().forget_parked_seal(cell, db).await?;
    registers.control_records().forget_census_fence(cell, db).await?;
    registers.control_records().forget_quarantine(cell, db).await?;
    rtdb_log::terminal_register::TerminalRegisters::new(shared).forget_seal(cell, db).await?;
    registers.fired_dues().forget_database(pool, db).await?;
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
    registers: &DueStore, pool: &Pool, db: Db, now: Millis, time: &KeeperTime,
) -> Result<Option<Millis>> {
    let drops = registers.control_records();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    if registers.control_records().fork_disposition(pool, db).await?.is_some_and(|state| {
        matches!(state.value, rtdb_cell_registers::records::ForkDisposition::Discarding { .. })
    }) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let retain_through = rtdb_cell_due::due_runner::drop_deadline_retained_through(&record);
    let next = rtdb_cell_due::due_runner::drop_expiry_at(&record);
    if let Some(at) = disposal_step::expiry_wait(now, next) { return Ok(Some(at)); }
    let witnessed = time.witness().await?;
    if !matches!(WitnessedDeadline::from_micros(disposal_step::after_retention(retain_through)).judge(witnessed), DeadlineVerdict::Past) {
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
fn only_the_stored_order_that_covers_the_family_says_that_no_hold_applies() {
    use rtdb_cell_registers::records::DropOrigin;

    let drop = |basis| DropRecord { admitted_at_micros: None, unreadable_by_micros: 7, counters: Default::default(), origin: DropOrigin::default(), basis };
    let (dropped, parent) = (Db(uuid::Uuid::from_u128(1)), Db(uuid::Uuid::from_u128(4)));
    let said = |coverage| DropBasis::ordered(DropStatement { dropped, listed: dropped, restore: None, coverage }, dropped).unwrap();
    let ordered_holds = |stored: Option<&DropRecord>, selected: &SelectedOrder| self::ordered_holds(dropped, stored, selected);
    let ordered = drop(said(DropCoverage::Family { statement: [3; 32], fence_version: Some(rtdb_value::coord::Version(40)) }));
    let clear = |holds| matches!(holds, OrderedHolds::Clear { .. });
    let named = |record: &DropRecord| SelectedOrder::Record(record.clone());
    assert!(clear(ordered_holds(Some(&ordered), &named(&ordered))));
    assert!(!clear(ordered_holds(Some(&ordered), &SelectedOrder::Unnamed)), "an End that names no order");
    assert!(!clear(ordered_holds(None, &named(&ordered))), "a missing record");
    assert!(!clear(ordered_holds(Some(&ordered), &SelectedOrder::Discard)), "a discarded fork");
    let unbound = drop(DropBasis::Unbound);
    assert!(!clear(ordered_holds(Some(&unbound), &named(&unbound))), "a drop nobody ordered");
    let outside = drop(said(DropCoverage::TargetOnly));
    assert!(!clear(ordered_holds(Some(&outside), &named(&outside))), "a statement about the database alone");
    let other = drop(said(DropCoverage::Family { statement: [9; 32], fence_version: Some(rtdb_value::coord::Version(40)) }));
    assert!(clear(ordered_holds(Some(&other), &named(&other))), "what the digest names is not judged");
    let foreign = drop(DropBasis::Ordered(DropStatement { dropped: parent, listed: parent, restore: None, coverage: DropCoverage::Family { statement: [3; 32], fence_version: Some(rtdb_value::coord::Version(40)) } }));
    assert!(!clear(ordered_holds(Some(&foreign), &named(&foreign))), "a statement about another database");
    assert!(!clear(ordered_holds(Some(&ordered), &named(&other))), "another statement than the End selected");
    assert!(matches!(ordered_holds(Some(&other), &named(&other)), OrderedHolds::Clear { ended: None, writer_epoch: None, .. }),
        "it names neither an ended branch nor a writer");
    let scoped = DropRecord { origin: DropOrigin { scope_epoch: Some(6), ..DropOrigin::default() }, ..other.clone() };
    assert!(matches!(ordered_holds(Some(&scoped), &named(&scoped)), OrderedHolds::Clear { ended: None, writer_epoch: Some(6), .. }));
    assert!(!clear(ordered_holds(Some(&scoped), &named(&other))), "the End selected the order without a writer");
    let retired = drop(said(DropCoverage::EndedBranch { parent }));
    assert!(matches!(ordered_holds(Some(&retired), &named(&retired)),
        OrderedHolds::Clear { ended: Some(EndedBranch { branch: 1, original: 4 }), ruling: None, .. }));

    // What the drop tells the branches of the database.
    let told = |stored: Option<&DropRecord>, selected: &SelectedOrder| ruled_drop(dropped, stored, selected);
    let digest = |byte| StatementDigest { high: u128::from_be_bytes([byte; 16]), low: u128::from_be_bytes([byte; 16]) };
    assert_eq!(told(Some(&scoped), &named(&scoped)), Some(RuledDrop { ruling: digest(9), writer_epoch: Some(6), fence: Some(40) }));
    assert_eq!(told(Some(&ordered), &named(&ordered)),
        Some(RuledDrop { ruling: digest(3), writer_epoch: None, fence: Some(40) }));
    let quarantined = drop(said(DropCoverage::Family { statement: [9; 32], fence_version: None }));
    assert_eq!(told(Some(&quarantined), &named(&quarantined)), Some(RuledDrop { ruling: digest(9), writer_epoch: None, fence: None }));
    assert_eq!(told(None, &named(&scoped)), None, "a record that is gone");
    assert_eq!(told(Some(&scoped), &named(&other)), None, "another statement than the End selected");
    let elsewhere = DropRecord {
        basis: DropBasis::Ordered(DropStatement { dropped, listed: parent, restore: None, coverage: DropCoverage::Family { statement: [9; 32], fence_version: None } }),
        ..scoped.clone()
    };
    assert!(matches!(ordered_holds(Some(&elsewhere), &named(&elsewhere)), OrderedHolds::Clear { listed: Some(4), .. }));
    assert_eq!(told(Some(&elsewhere), &named(&elsewhere)), None, "the statement was made for another database");
    for silent in [&unbound, &outside, &foreign, &retired] { assert_eq!(told(Some(silent), &named(silent)), None); }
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
    use rtdb_cell_due::due_queue::DueMarker;
    use rtdb_erase_ledger::masking_mark::MaskingMarkRegisters;
    use rtdb_cell_registers::records::{ParkedSeal, QuarantineRecord, QuarantineStatus};
    use rtdb_log::terminal_register::TerminalRegisters;

    let registers = DueStore::in_memory();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let domain = rtdb_store::register::Domain::new("d");
    let db = Db(uuid::Uuid::from_u128(1));
    let other = Db(uuid::Uuid::from_u128(2));
    let token = uuid::Uuid::from_u128(3);
    let parks = registers.control_records();
    let marks = MaskingMarkRegisters::new(registers.directory().shared());
    let objects = registers.directory().shared();
    for db in [db, other] {
        parks.keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] })
            .await.unwrap().applied().unwrap();
        marks.open_masking_mark(domain.as_str(), db).await.unwrap();
        marks.advance_masking_mark(domain.as_str(), db, 1, None, 1).await.unwrap();
        objects.create(TerminalRegisters::terminal_seal_key(&cell, db).unwrap().as_str(), Vec::new()).await.unwrap();
        for sent in [2, 3] {
            let evidence = rtdb_cell_registers::records::QuarantineEvidenceRecord {
                database: db, genesis: vec![1], held: None, sent: vec![sent],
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
    for (db, retained) in [(db, false), (other, true)] {
        let prefix = rtdb_cell_records::records::ControlFamily::QuarantineEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();
        let incidents = parks.quarantine_evidence().list_page(&prefix, None, 3).await.unwrap();
        assert_eq!(incidents.into_items().len(), 2, "the evidence of an incident outlives its database");
        let key = TerminalRegisters::terminal_seal_key(&cell, db).unwrap();
        assert_eq!(objects.get_tagged(key.as_str()).await.unwrap().is_some(), retained);
    }
    let timers = registers.timers();
    assert_eq!(timers.markers_of(&pool, &db.to_string()).await.unwrap(), vec![dispose.clone()]);
    timers.clear(&dispose).await.unwrap();
    assert!(timers.markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

const REGISTER_DISPOSAL_PAGE_SIZE: usize = 128;

/// What a database's head proves to the control process before it disposes the database's registers.
enum DropProof {
    /// The head proves the drop, says how the database ended and identifies any selected terminal evidence. An id that was
    /// fenced before its birth has no end and no head.
    Proven { selected_predecessor: Option<u64>, end: Option<(DatabaseEnd, EndedAt)>, head: Option<Versioned<Head>> },
    /// The head is a decided `End` whose terminal register and name binding an earlier disposal already forgot.
    Disposed { head: Versioned<Head> },
    /// The head is absent, live, or ended otherwise.
    Unproven,
}

/// Committed head-slot value observed by the control process before disposing registers.
#[derive(Clone, Debug)]
pub(crate) enum ObservedHead {
    /// A committed log head record, with the record of the drop that its End selected.
    Head { head: Versioned<Head>, drop: Option<DropRecord> },
    /// The slot holds the fence of an unborn retirement, so no birth can follow. The slot is one per storage domain, so the
    /// fence of another pool of the domain bars the birth here as well. The disposal in the pool that reserved the birth has to
    /// see it, because no other one forgets that birth's record.
    RetiredUnborn,
}

/// Where the control process reads a database's committed head, which must prove the database's drop before the control
/// process disposes the database's registers.
#[async_trait::async_trait]
pub(crate) trait DatabaseHeads: Send + Sync {
    /// `db`'s committed head slot in `pool`; `None` when the pool holds no head or unborn fence for it.
    async fn head(&self, pool: &Pool, db: Db) -> Result<Option<ObservedHead>>;
}

/// What lies beside the heads in the cell's registers, read alone. A key names its place from the root of the bucket.
struct BesideHeads(rtdb_blob::RegisterSpace);

impl logkeeper::Objects for BesideHeads {
    fn get<'a>(
        &'a self, key: &'a str,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
        Box::pin(async move {
            let outside = || logkeeper::RegisterError::Failed(format!("{key} is outside the cell's registers"));
            let key = rtdb_blob::ObjectKey::new(key).ok().and_then(|key| key.strip_prefix(self.0.prefix())).ok_or_else(outside)?;
            self.0.get_tagged(&key, &rtdb_blob::ReadContext::foreground()).await.map_err(|_| logkeeper::RegisterError::Busy)
        })
    }

    fn put_if<'a>(
        &'a self, key: &'a str, _: bytes::Bytes, _: logkeeper::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
        Box::pin(async move { Err(logkeeper::RegisterError::denied(logkeeper_contract::ObjectOperation::Put, key)) })
    }
}

/// [`DatabaseHeads`] read as the control role reads them: the heads from Logkeeper's registers, and the evidence that an End
/// names from the registers of the cell.
pub(crate) struct HeadRegisters {
    cell: Cell,
    heads: Arc<rtdb_log::scoped_head::HeadCensus>,
    evidence: rtdb_log::scoped_head::ScopedHeadRegisters,
    records: ControlRecords,
}

impl HeadRegisters {
    pub(crate) fn new(cell: Cell, heads: Arc<rtdb_log::scoped_head::HeadCensus>, records: ControlRecords) -> Self {
        let evidence = rtdb_log::scoped_head::ScopedHeadRegisters::new(Arc::new(BesideHeads(records.store().space().clone())));
        Self { cell, heads, evidence, records }
    }

    /// The record of the drop that the End of `head` selected, and `None` for a discarded fork. The evidence stays as long as the
    /// head that names it, so missing evidence is refused.
    async fn selected_drop(&self, address: &rtdb_domain::placement::DbRef, head: &Versioned<Head>) -> Result<Option<DropRecord>> {
        use crate::lifecycle::acts::DropEvidence;
        let bytes = self.evidence.terminal_evidence(address, &head.annex).await.map_err(log_error)?;
        use disposal_step::Envelope;
        Ok(disposal_step::selected_record(match crate::lifecycle::pool_heads::decode_drop_envelope(address, head, &bytes)?.0 {
            DropEvidence::Named { record, .. } => Envelope::Named(record),
            DropEvidence::Unbound { record } => Envelope::Unbound(record),
            DropEvidence::ForkDiscard { .. } => Envelope::ForkDiscard,
        }))
    }
}


#[async_trait::async_trait]
impl DatabaseHeads for HeadRegisters {
    async fn head(&self, pool: &Pool, db: Db) -> Result<Option<ObservedHead>> {
        let address = self.records.placed(&self.cell, pool, db).await?;
        let head = match self.heads.read(&address).await {
            Ok(observed) => observed.into_head(),
            Err(refusal) => return disposal_step::refused_head(
                matches!(refusal, Refusal::NotFound), is_retired_unborn(&refusal), ObservedHead::RetiredUnborn, refusal,
            ).map_err(log_error),
        };
        if head.owner != log_address::group_id(&address.pool) { return Ok(None); }
        let drop = match feed_end(&head)? {
            Some(HeadEnd::Dropped) => self.selected_drop(&address, &head).await?,
            _ => None,
        };
        Ok(Some(ObservedHead::Head { head, drop }))
    }
}

/// The node that asks the control process to dispose an invitation's registers, as its peer certificate names it.
#[derive(Clone, Copy)]
pub(crate) struct DisposalRequester<'a> {
    pub pool: &'a Pool,
    pub node: &'a NodeId,
}

pub(crate) struct RegisterDisposer<'a>(pub(crate) &'a DueStore);

/// Only a decision or a split selects a predecessor's terminal evidence.
fn selected_terminal(head: &Versioned<Head>) -> Result<Option<u64>> {
    let (decided, split) = match feed_end(head)? {
        Some(HeadEnd::Decided(_)) => (true, false),
        Some(HeadEnd::Split { .. }) => (false, true),
        Some(HeadEnd::Dropped | HeadEnd::Lost { .. }) | None => (false, false),
    };
    if disposal_step::terminal_evidence(decided, split) {
        Ok(Some(rtdb_cell_registers::records::terminal_predecessor(head.version.0)?))
    } else {
        Ok(None)
    }
}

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
    /// disposes only a database whose head in the claim's pool proves its drop ([`Self::drop_proven`]), and only the
    /// registers of that pool and of pools the database has left.
    pub(crate) async fn fire_register_disposal(
        &self, cell: &Cell, requester: &DisposalRequester<'_>, owners: &dyn PoolShardOwners, heads: &dyn DatabaseHeads,
        now: Millis, key: &str,
    ) -> Result<()> {
        let DisposalRequester { pool, node } = *requester;
        let db = self.claimed_database(pool, node, owners, now, key).await?;
        if self.0.control_records().dropped(pool, db).await?.is_some() {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_PENDING, "The database's drop record is still retained"));
        }
        match self.drop_proven(heads, cell, pool, db, now).await? {
            DropProof::Proven { selected_predecessor, end, head } => {
                let last = head.as_ref().map_or(LastHead::Unborn, LastHead::Ended);
                self.dispose_registers(cell, pool, db, selected_predecessor, end, last).await
            }
            // An earlier request can have stopped at this last step.
            DropProof::Disposed { head } => self.delete_evidence(cell, pool, db, LastHead::Ended(&head)).await,
            DropProof::Unproven => Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL,
                format!("{db}'s head in {pool} does not prove its drop; its registers are not disposed"))),
        }
    }

    /// Whether `db`'s head in `pool`, as `heads` reads it, proves the database ended by a drop
    /// ([`LogEnded::read`]: a drop's `End`, or a terminal decision's `End` its terminal register records as dropped). A
    /// decided `End` whose terminal register and name binding are already gone was disposed by an earlier request, whose
    /// last steps forget them. The decided End still selects its evidence for retained receipts. `now` is when the end is
    /// recorded.
    async fn drop_proven(&self, heads: &dyn DatabaseHeads, cell: &Cell, pool: &Pool, db: Db, now: Millis) -> Result<DropProof> {
        let ((proof, selected_predecessor, end), head) = match heads.head(pool, db).await? {
            None => ((HeadProof::Absent, None, None), None),
            Some(ObservedHead::RetiredUnborn) => ((HeadProof::Unborn, None, None), None),
            Some(ObservedHead::Head { head, drop }) => (self.end_proven(cell, db, &head, drop.as_ref(), now).await?, Some(head)),
        };
        Ok(match (registers_next(proof), head) {
            (RegistersNext::Dispose, head) => DropProof::Proven { selected_predecessor, end, head },
            (RegistersNext::Disposed, Some(head)) => DropProof::Disposed { head },
            (RegistersNext::Disposed, None) | (RegistersNext::Keep, _) => DropProof::Unproven,
        })
    }

    /// What this head proves of the end of `db`, the place of its terminal evidence, and the end as it is recorded.
    async fn end_proven(
        &self, cell: &Cell, db: Db, head: &Versioned<Head>, drop: Option<&DropRecord>, now: Millis,
    ) -> Result<(HeadProof, Option<u64>, Option<(DatabaseEnd, EndedAt)>)> {
        let selected_predecessor = selected_terminal(head)?;
        match LogEnded::read(self.0.directory().shared(), cell, db.0, head).await {
            Ok(_) => {
                let end = crate::head_evidence::database_end(&self.0.control_records(), cell, db, head).await?.map(|end| {
                    (end, EndedAt::of(head.version.0, head.value.recorded().0, drop, now))
                });
                Ok((HeadProof::Ended { told: end.is_some() }, selected_predecessor, end))
            }
            Err(error) if error.is(&Kind::Incorrect(IncorrectKind::NotEnded)) => {
                let end = matches!(head.value, Head::Ended { .. });
                let forgotten = self.forgotten(cell, db, end).await?;
                Ok((HeadProof::Unended { end, forgotten }, selected_predecessor, None))
            }
            Err(error) => Err(error),
        }
    }

    async fn forgotten(&self, cell: &Cell, db: Db, ended: bool) -> Result<bool> {
        let terminal_gone = ended && rtdb_log::terminal_register::TerminalRegisters::new(self.0.directory().shared()).terminal(cell, db).await?.is_none();
        let name_gone = terminal_gone && self.0.control_records().named(cell, db).await?.is_none();
        Ok(disposal_step::already_forgotten(ended, terminal_gone, name_gone))
    }

    /// Disposes the registers of `db`, proven dropped in `pool`: its name, route, fork and timer registers in `pool` and in
    /// every pool it has left, then its cell-scope binding. A pool that still names `db` as its own is never touched, and
    /// the cell-scope binding then stays. How `db` ended is recorded for good before the binding goes, so a crash between
    /// the two leaves the binding, and the repeat finds the same record. The record keeps who may hear the end, which is read
    /// before the attach of a fork ends.
    ///
    /// A fence says that nothing is born under `db` in the storage domain of `pool`, and no more. A birth that a pool of another
    /// domain reserved goes on there. Its record holds the audience of the database, so it stays for the timer of that pool.
    /// A pool of the same domain that reserved it finds this fence, and its own disposal forgets the record.
    ///
    /// The birth record is read once, and only that version of it is forgotten. A birth that is reserved meanwhile stays.
    ///
    /// The other evidence goes last. The object that the `last` head names stays with that head, so a repeat, and an order that
    /// is asked again, read the drop from it at any time.
    async fn dispose_registers(
        &self, cell: &Cell, pool: &Pool, db: Db, selected_predecessor: Option<u64>,
        end: Option<(DatabaseEnd, EndedAt)>, last: LastHead<'_>,
    ) -> Result<()> {
        let records = self.0.control_records();
        let (birth, read_at) = records.named(cell, db).await?.map(|record| (record.value, record.tag)).unzip();
        let reserved = birth.as_ref().and_then(|birth| {
            birth.fork_reservation_pool.as_ref().or_else(|| birth.provisioned.as_ref().map(|reserved| &reserved.pool))
        });
        if disposal_step::foreign_reservation(end.is_some(), reserved.is_some_and(|reserved| reserved != pool)) {
            return self.forget_disposed_dues(pool, db).await;
        }
        let admitted = records.ended_audience(cell, db).await?;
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
                self.dispose_name(cell, &bound_pool, db, name).await?;
                records.end_fork_attach(cell, &bound_pool, db).await?;
                self.forget_disposed_dues(&bound_pool, db).await?;
                let reg_key = rtdb_cell_records::records::ControlFamily::NameIndex.key(
                    cell.as_str(),
                    &[&db.to_string(), bound_pool.as_str(), name],
                )?;
                records.name_indexes().delete(&reg_key).await?;
            }
            let Some(last) = page.resume() else { break };
            after = Some(last.clone());
        }
        if let Some(elsewhere) = named_elsewhere {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL,
                format!("{db} ended by a drop in {pool} but {elsewhere} still names it; its cell registers are kept")));
        }
        // Only an unborn id proves that nothing lives under it without naming the end of a database.
        if end.is_none() && let Some(birth) = &birth {
            use rtdb_cell_registers::records::UnbornBirth;
            // Only the reserving pool can get here with a fork. Its head slot was fenced in this domain.
            let unborn = match &birth.fork_reservation_pool {
                Some(_) => Some(UnbornBirth::retired_fork(db)),
                None => birth.provisioned.as_ref().and_then(|reserved| UnbornBirth::of(db, reserved)),
            };
            if let Some(unborn) = unborn {
                records.record_unborn(cell, db, &unborn).await?;
            }
        }
        if let (Some(birth), Some((end, at))) = (&birth, end) {
            let access = rtdb_cell_registers::records::EndedAccess::of(db, pool, &admitted.unwrap_or_default());
            records.record_end(cell, db, &rtdb_cell_registers::records::EndedDatabase::of(db, birth, end, at, access)).await?;
        }
        self.forget_unselected_terminal_evidence(cell, db, selected_predecessor).await?;
        if let Some(route) = records.read_route(cell, db).await?
            && route.value.pool == *pool
        {
            records.forget_route(cell, pool, db, route.value.stamp()).await?;
        }
        // An import that never ended leaves its route reserved, and the pool could not retire over it.
        if let Some(held) = records.import_reservation(cell, db).await?.filter(|held| held.pool() == pool) {
            records.release_reserved(cell, db, &held).await?;
        }
        if let Some(name) = birth.as_ref().and_then(|birth| birth.name.as_deref()) {
            records.forget_route_name(cell, name, db).await?;
        }
        if let Some(birth) = birth
            && let Some(reserved_pool) = birth.fork_reservation_pool.or_else(|| birth.provisioned.map(|reservation| reservation.pool))
        {
            use rtdb_cell_registers::records::ForkDisposition;
            let disposition = records.fork_disposition(&reserved_pool, db).await?.map(|record| record.value);
            if disposal_step::keep_birth(
                matches!(disposition, Some(ForkDisposition::Discarding { .. })),
                matches!(disposition, Some(ForkDisposition::Discarded { .. })),
            ) {
                return self.delete_evidence(cell, pool, db, last).await;
            }
            records.end_fork_attach(cell, &reserved_pool, db).await?;
        }
        self.forget_disposed_dues(pool, db).await?;
        records.end_fork_attach(cell, pool, db).await?;
        if !records.forget_named_at(cell, db, read_at.as_ref()).await? {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::REGISTER_DISPOSAL_PENDING,
                format!("{db}'s birth record changed while its registers were disposed of")));
        }
        rtdb_log::terminal_register::TerminalRegisters::new(self.0.directory().shared()).forget_decision(cell, db).await?;
        self.delete_evidence(cell, pool, db, last).await
    }

    /// Deletes every evidence object of `db` but the one that its `last` head names. A repeat goes on.
    async fn delete_evidence(&self, cell: &Cell, pool: &Pool, db: Db, last: LastHead<'_>) -> Result<()> {
        let records = self.0.control_records();
        rtdb_log::delete_evidence(records.store().space(), &records.placed(cell, pool, db).await?, last).await
    }

    async fn forget_unselected_terminal_evidence(&self, cell: &Cell, db: Db, selected: Option<u64>) -> Result<()> {
        let records = self.0.control_records();
        let prefix = rtdb_cell_records::records::ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()])?;
        let selected = selected.map(|version| records.terminal_evidence_key(cell, db, version)).transpose()?;
        let evidence = records.terminal_evidence();
        let removable = rtdb_store::removable_family!(rtdb_cell_records::records::ControlFamily::TerminalSealEvidence.declaration());
        let mut after = None;
        loop {
            let page = evidence.list_page(&prefix, after.as_deref(), REGISTER_DISPOSAL_PAGE_SIZE).await?;
            for key in page.as_slice() {
                if selected.as_ref().is_none_or(|selected| selected.as_str() != key) {
                    records.store().delete(&removable.removable_key(key)?).await?;
                }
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

/// Test heads in which every database's head is a drop's `End`.
#[cfg(test)]
pub(super) struct Dropped;

#[cfg(test)]
pub(super) fn drop_end() -> Head { closed_end(bytes::Bytes::new()) }

#[cfg(test)]
fn closed_end(memo: bytes::Bytes) -> Head {
    use logkeeper_contract::{DurablePoint, EndCause, Lsn, SealedCut};
    Head::Ended {
        cut: SealedCut { through: Lsn(5), ..SealedCut::empty(logkeeper_contract::NO_ROOT) },
        cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo },
    }
}

/// Binds each pool to a storage domain, as a deployment does before a pool serves.
#[cfg(test)]
pub(super) async fn bind_pools(records: &ControlRecords, pools: &[&Pool]) {
    for pool in pools {
        records.bind_pool_domain(pool, &rtdb_identity::issuer_records::StorageBinding::in_memory("domain")).await.unwrap();
    }
}

#[cfg(test)]
#[async_trait::async_trait]
impl DatabaseHeads for Dropped {
    async fn head(&self, pool: &Pool, _db: Db) -> Result<Option<ObservedHead>> {
        Ok(Some(ObservedHead::Head {
            head: test_head(pool, 2, drop_end()),
            drop: Some(DropRecord {
                admitted_at_micros: Some(4), unreadable_by_micros: 10, counters: Default::default(), origin: Default::default(), basis: DropBasis::Unbound,
            }),
        }))
    }
}

/// Test heads that answer one head for every database.
#[cfg(test)]
struct Every(Option<Head>);

#[cfg(test)]
#[async_trait::async_trait]
impl DatabaseHeads for Every {
    async fn head(&self, pool: &Pool, _db: Db) -> Result<Option<ObservedHead>> {
        Ok(self.0.clone().map(|head| ObservedHead::Head { head: test_head(pool, 2, head), drop: None }))
    }
}

#[cfg(test)]
fn test_head(pool: &Pool, version: u64, value: Head) -> Versioned<Head> {
    use rtdb_log::head_annex::{Control, HeadAnnex};
    let control = matches!(value, Head::Ended { .. })
        .then(|| Control::Terminal { digest: rtdb_log::EvidenceDigest::stored([8; 32]) });
    Versioned {
        value,
        version: logkeeper_contract::HeadVersion(version),
        annex: HeadAnnex { control, ..HeadAnnex::default() }.encode().unwrap(),
        owner: log_address::group_id(&rtdb_log::memory::named("c", pool.as_str()).pool),
    }
}

/// Test owners in which every node ranks first for every shard.
#[cfg(test)]
pub(super) struct EveryOwner;

#[cfg(test)]
impl PoolShardOwners for EveryOwner {
    fn ranks_first(&self, _pool: &Pool, _node: &NodeId, _rank_key: &str, _now: Millis) -> bool { true }
}

/// Claims `marker`'s armed invitation for `by`, as a firing shard owner does, and returns the claim's successor.
#[cfg(test)]
pub(super) async fn claimed(registers: &DueStore, marker: &DueMarker, by: &NodeId) -> rtdb_cell_due::due_queue::DueWork {
    let timers = registers.timers();
    let work = timers.due(&marker.pool, &marker.prefix(), marker.at, 16).await.unwrap().into_iter()
        .find(|work| work.marker == *marker).expect("the invitation is queued in its root shard");
    timers.retime(&work, marker.at, marker.at + 1_000, rtdb_cell_due::due_queue::Attempt::Claim { by }).await.unwrap().expect("the claim wins").work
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
    assert!(RegisterDisposer(&node).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await.is_err());
    let elsewhere = Pool::new("other");
    let foreign = DisposalRequester { pool: &elsewhere, node: &node_id };
    assert!(RegisterDisposer(&node).fire_register_disposal(&cell, &foreign, &EveryOwner, &Dropped, 0, &key).await.is_err());
    assert!(records.name(&pool, name).await.unwrap().is_some());
    records.forget_drop(&pool, db).await.unwrap();
    let stamp = records.read_named_route(&cell, name).await.unwrap().unwrap().value.stamp();
    let observed = records.name(&pool, name).await.unwrap().unwrap();
    records.put_name(&pool, name, Some(&observed), &NameRecord::Retiring { db, route: Some(stamp) }).await.unwrap();
    records.forget_route(&cell, &pool, db, stamp).await.unwrap();
    records.claim_route(&cell, name, &pool, next, true).await.unwrap();
    let replacement = records.read_named_route(&cell, name).await.unwrap().unwrap().tag;

    let control = DueStore::new(space);
    RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await.unwrap();
    RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await.unwrap();
    assert!(timers.armed(&claim.marker).await.unwrap(), "disposal leaves the claim to the firing node to settle");
    timers.settle(&claim, 0).await.unwrap();
    let settled = RegisterDisposer(&control).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await;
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
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let (owner, stranger) = (NodeId::new("owner"), NodeId::new("stranger"));
    let as_owner = DisposalRequester { pool: &pool, node: &owner };
    let as_stranger = DisposalRequester { pool: &pool, node: &stranger };
    let not_owner = |result: Result<()>| {
        assert_eq!(result.expect_err("refused").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL_NOT_OWNER);
    };

    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &EveryOwner, &Dropped, 0, &disposal.key()).await);
    let claim = claimed(&registers, &disposal, &owner).await;
    let key = claim.marker.key();
    let claimed_from = disposal.prefix();
    let owns = OwnerOf { node: owner.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_stranger, &EveryOwner, &Dropped, 0, &key).await);
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_stranger, &owns, &Dropped, 0, &key).await);
    let moved = OwnerOf { node: stranger.clone(), rank_key: claimed_from.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &moved, &Dropped, 0, &key).await);
    let elsewhere = rtdb_cell_due::due_queue::DueBucket::roots().into_iter().find(|shard| *shard != claimed_from).unwrap();
    let other_shard = OwnerOf { node: owner.clone(), rank_key: elsewhere.rank_key(&pool) };
    not_owner(RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &other_shard, &Dropped, 0, &key).await);
    assert!(records.named(&cell, db).await.unwrap().is_some(), "a refused request disposes nothing");
    assert!(records.name(&pool, name).await.unwrap().is_some());
    assert!(records.read_named_route(&cell, name).await.unwrap().is_some());

    RegisterDisposer(&registers).fire_register_disposal(&cell, &as_owner, &owns, &Dropped, 0, &key).await.unwrap();
    assert!(records.named(&cell, db).await.unwrap().is_none());
    assert!(records.name(&pool, name).await.unwrap().is_none());
    assert!(records.read_named_route(&cell, name).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_refuses_a_database_whose_head_does_not_prove_its_drop() {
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
    let moved = Head::Sealed {
        cut: logkeeper_contract::SealedCut::empty(logkeeper_contract::NO_ROOT), proof: logkeeper_contract::DurablePoint::Empty,
    };
    for heads in [Every(None), Every(Some(moved))] {
        let refused = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &heads, 0, &key).await;
        assert_eq!(refused.expect_err("a live or moved database is never disposed").code, rtdb_cell_registers::errors::REGISTER_DISPOSAL);
        assert!(records.named(&cell, db).await.unwrap().is_some(), "a refused request disposes nothing");
        assert!(records.ended(&cell, db).await.unwrap().is_none(), "a refused request records no end");
        assert!(records.name(&pool, name).await.unwrap().is_some());
        assert!(records.read_named_route(&cell, name).await.unwrap().is_some());
    }

    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 80, &key).await.unwrap();
    assert!(records.named(&cell, db).await.unwrap().is_none());
    assert!(records.name(&pool, name).await.unwrap().is_none());
    let ended = records.ended(&cell, db).await.unwrap().expect("the end outlives the birth record");
    assert_eq!(ended.end, DatabaseEnd::Dropped);
    assert_eq!(ended.at, Some(EndedAt {
        head_version: 2, position: 5, unreadable_by_micros: Some(10), dropped_at_micros: Some(4), ordered: Some(false), recorded_at_millis: 80,
    }));
    assert!(ended.was_born_with(db, db.0.as_bytes()));
    assert_eq!(ended.access.as_ref().map(|access| &access.pool), Some(&pool), "a grant has to cover the pool of the end");
    let decision = rtdb_log::terminal_register::TerminalDecision::successor(
        Db(uuid::Uuid::from_u128(2)), rtdb_value::coord::TerminalCut { position: 5, time_micros: None }, [4; 32],
    );
    let decided = closed_end(decision.memo().unwrap().encode().into_bytes());
    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &Every(Some(decided)), 0, &key).await
        .expect("a decided end whose terminal register and binding a disposal already forgot is disposed");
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
    records.create_named(&cell, db, &NamedRecord::new(name, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let elsewhere = DueMarker::of_db(other.clone(), 0, DueKind::Collect, db);
    registers.timers().arm(&elsewhere, "node").await.unwrap();
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let node = NodeId::new("n");
    let requester = DisposalRequester { pool: &pool, node: &node };
    let key = claimed(&registers, &disposal, &node).await.marker.key();

    let refused = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await;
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
    let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&disposal, "node").await.unwrap();
    let key = claimed(&registers, &disposal, &node).await.marker.key();
    let requester = DisposalRequester { pool: &pool, node: &node };
    records.drain_route_pool(&cell, &pool).await.unwrap();
    assert!(records.route_in_pool(&cell, &pool).await.unwrap().is_some());
    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &Dropped, 0, &key).await.unwrap();
    assert!(records.route_in_pool(&cell, &pool).await.unwrap().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn register_disposal_accepts_a_retired_unborn_head_slot() {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord, Provisioned, RetryId};

    struct UnbornHead;

    #[async_trait::async_trait]
    impl DatabaseHeads for UnbornHead {
        async fn head(&self, _pool: &Pool, _db: Db) -> Result<Option<ObservedHead>> {
            Ok(Some(ObservedHead::RetiredUnborn))
        }
    }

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
            .fire_register_disposal(&cell, &requester, &EveryOwner, &UnbornHead, 0, &key)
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
#[tokio::test]
async fn the_reserving_pool_forgets_a_birth_that_another_pool_of_its_domain_fenced() {
    use rtdb_cell_registers::records::{NamedRecord, Provisioned, RetryId};

    for (domain, same, fork) in [("d1", true, false), ("d2", false, false), ("d1", true, true), ("d2", false, true)] {
        let registers = DueStore::in_memory();
        let records = registers.control_records();
        let (cell, node, db) = (Cell::new("c"), NodeId::new("n"), Db(uuid::Uuid::from_u128(9)));
        let (fences, reserves) = (Pool::new("p"), Pool::new("q"));
        records.bind_pool_domain(&fences, &rtdb_identity::issuer_records::StorageBinding::in_memory("d1")).await.unwrap();
        records.bind_pool_domain(&reserves, &rtdb_identity::issuer_records::StorageBinding::in_memory(domain)).await.unwrap();
        records.create_named(&cell, db, &NamedRecord {
            fork_reservation_pool: fork.then(|| reserves.clone()),
            provisioned: (!fork).then(|| Provisioned {
                owner: RetryId::new("alice", b"monday"), request: "aa".into(), pool: reserves.clone(), stale_work_bound_micros: None,
                held_until_micros: Some(7),
            }),
            ..NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
        }).await.unwrap();
        let child = records.placed(&cell, &fences, db).await.unwrap();
        let slot = logkeeper::locator::head_key(&log_address::log_ref(&child));
        let receipt = rtdb_log::unborn::RetireUnborn {
            child, feed_key: logkeeper_contract::FeedKey::new(b"abandoned".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.receipt();
        let bucket = rtdb_keys::memory::register_bucket("heads");
        bucket.put_if(&slot, receipt.bytes().into(), logkeeper::Condition::Absent).await.unwrap();
        let census = Arc::new(rtdb_log::scoped_head::HeadCensus::new(bucket));
        let heads = HeadRegisters::new(cell.clone(), census, registers.control_records());

        for pool in [&fences, &reserves] {
            let disposal = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
            registers.timers().arm(&disposal, "node").await.unwrap();
            let key = claimed(&registers, &disposal, &node).await.marker.key();
            let requester = DisposalRequester { pool, node: &node };
            let fired = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &heads, 0, &key).await;
            let kept = records.named(&cell, db).await.unwrap().is_some();
            if pool == &fences {
                fired.unwrap();
                assert!(kept, "the pool that reserved the birth forgets it");
            } else {
                assert_eq!((fired.is_ok(), kept), (same, !same), "a fence says nothing of another storage domain");
            }
        }
        let recorded = records.unborn_birth(&cell, db).await.unwrap();
        assert_eq!(recorded.is_some(), same);
        if fork && same {
            assert_eq!(recorded, Some(rtdb_cell_registers::records::UnbornBirth::retired_fork(db)));
        }
    }
}

#[cfg(test)]
mod tests;
