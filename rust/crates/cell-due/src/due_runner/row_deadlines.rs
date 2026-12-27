use std::sync::Arc;

use rtdb_value::coord::HOME_OWNER;
use rtdb_log::physical::{Head, Refusal, WriteError};
use rtdb_budget::memory::MemoryBudget;
use rtdb_row_deadlines::{ErasedPlaces, ErasedRows, EventTimer, LaneHistory, RowDeadlineIndex, RowDeadlineTimer, TimerId};
use rtdb_history::{row_deadline::RowRange, succession::{Succession, Timers, timers}};
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, deadline::{CopyBasis, EndedCopies, HeadRoots, KeptHistory, ReviewedCopies, RowDeadlineHead, RowDeadlineRoots, UnreadHead}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_typed::changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneWork}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef};
use rtdb_writer::due::NamedDeadlines;

use rtdb_cell_records::pool_name::holder;
use crate::database_dues::DatabaseDue;
use crate::due_queue::{DueKind, DueMarker, ListedDeadline};
use crate::pacing::pacing_millis;
use crate::fired_dues::{FiredDue, ListedFired};
use crate::due_store::DueStore;
use super::row_step::{
    Clearing, Pass, clearing, ends_with_the_move, is_converted, is_early, is_given_back, moves_the_head_first, pass_ends, timer_goes,
};
use crate::selected_move::SelectedMove;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_w31_step;

/// `pool` is the caller's, for a database that has no route yet.
pub async fn arm(registers: &DueStore, cell: &Cell, pool: &Pool, db: Db, row: &RowDeadlineTimer, armed_by: &str) -> Result<()> {
    let timer = registers.deadlines().timer_names(cell.as_str(), db).await?.timer(row);
    arm_timer(registers, cell, pool, db, &timer, armed_by).await
}

pub(super) async fn arm_timer(
    registers: &DueStore, cell: &Cell, pool: &Pool, db: Db, timer: &EventTimer, armed_by: &str,
) -> Result<()> {
    registers.arm_database_dues(cell, db, Some(pool), &[row_due(pool, db, timer, armed_by)?]).await.map(drop)
}

fn row_due(pool: &Pool, db: Db, timer: &EventTimer, armed_by: &str) -> Result<DatabaseDue> {
    let payload = serde_json::to_string(timer).map_err(|error| invalid(error.to_string()))?;
    Ok(DatabaseDue::named(marker_of(pool, db, timer), armed_by, payload))
}

/// The item under which `pool` keeps the timer of a row deadline.
fn marker_of(pool: &Pool, db: Db, timer: &EventTimer) -> DueMarker { DueMarker::of_row_deadline(pool.clone(), db, timer) }

/// Arms `dues`, if there are any. A call without one names no database to route.
async fn arm_owed(registers: &DueStore, cell: &Cell, pool: &Pool, db: Db, dues: &[DatabaseDue]) -> Result<()> {
    if !row_deadlines_w31_step::owes_arming(dues.len()) { return Ok(()); }
    registers.arm_database_dues(cell, db, Some(pool), dues).await.map(drop)
}

/// The timer that a listed deadline carries, if its payload can be read.
fn listed_timer(listed: &ListedDeadline) -> Option<EventTimer> {
    listed.payload.as_deref().and_then(|payload| serde_json::from_str::<EventTimer>(payload).ok())
}

fn is_of_wakeup(timer: &EventTimer) -> bool { timer.role == rtdb_history::row_deadline::WAKEUP_PURPOSE }

/// What the pool stores of `deadlines`, which an index of `db` names. A database without a deadline has no index and no names.
pub(super) async fn event_timers(
    registers: &DueStore, cell: &str, db: Db, deadlines: &[RowDeadlineTimer],
) -> Result<Vec<EventTimer>> {
    if deadlines.is_empty() { return Ok(Vec::new()); }
    let names = registers.deadlines().timer_names(cell, db).await?;
    Ok(deadlines.iter().map(|deadline| names.timer(deadline)).collect())
}

/// The timers and fired entries a pool stores for one database, listed before its head is read. What the head does not
/// name had then ended when it was listed. An empty one lets nothing be cleared.
#[derive(Default)]
pub struct StoredCopies {
    pub timers: Vec<ListedDeadline>,
    pub fired: Vec<ListedFired>,
}

impl StoredCopies {
    pub async fn list(registers: &DueStore, pool: &Pool, db: Db) -> Result<Self> {
        Ok(Self {
            timers: registers.timers().listed_row_deadlines(pool, db).await?,
            fired: registers.fired_dues().listed_of(pool, db).await?,
        })
    }
}

/// Brings `db`'s armed row deadlines in step with `armed`, the slots of a head read after `stored` was listed. A deadline
/// is one item whatever time the queue now indexes it under: arming one that a claim or a back-off re-timed finds it there
/// and leaves its time, and only a deadline `armed` no longer names, by its id and the deadline it was armed for, is cleared.
///
/// The head read shows every publication that arms first, by its reservation, except a wakeup conversion's. A wakeup
/// timer is left to its fire, which moves the head before it ends one.
pub(super) async fn reconcile_timers(
    registers: &DueStore, cell: &Cell, pool: &Pool, db: Db, stored: &[ListedDeadline], armed: &[EventTimer], armed_by: &str,
) -> Result<()> {
    let mut desired = std::collections::BTreeSet::new();
    let mut dues = Vec::with_capacity(armed.len());
    for row in armed {
        let marker = marker_of(pool, db, row);
        desired.insert((marker.id, marker.at));
        dues.push(row_due(pool, db, row, armed_by)?);
    }
    arm_owed(registers, cell, pool, db, &dues).await?;
    let timers = registers.timers();
    for listed in stored {
        let timer = listed_timer(listed);
        let wakeup = timer.as_ref().is_some_and(is_of_wakeup);
        if timer_goes(timer.is_some(), wakeup, desired.contains(&(listed.marker.id.clone(), listed.deadline))) {
            // One armed or claimed since is another writer's, or its fire ends it.
            timers.clear_listed(listed).await?;
        }
    }
    Ok(())
}

/// Brings the pool in step with `roots` after a restore, which armed all that `roots` owes before they were public
/// ([`rtdb_writer::due::DueReporter`]). What the restore undid goes here. `stored` was listed before the head that holds `roots` was read.
pub async fn reconcile_restored(
    registers: &DueStore, pool: &Pool, log: &DatabaseLog, stored: &StoredCopies, roots: RowDeadlineRoots, armed_by: &str, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let db = Db(log.database());
    let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db);
    let slots = index.all_slots(roots).await?;
    let armed = event_timers(registers, log.db.cell.as_str(), db, &rtdb_row_deadlines::armed_timers(&slots)).await?;
    let cell = Cell::new(log.db.cell.as_str());
    reconcile_timers(registers, &cell, pool, db, &stored.timers, &armed, armed_by).await?;
    let pending = event_timers(registers, log.db.cell.as_str(), db, &rtdb_row_deadlines::pending_timers(&slots)).await?;
    registers.fired_dues().reconcile(pool, db, &stored.fired, &pending, &armed).await
}

/// What a database owes at its birth, as its own head and rows tell it.
pub struct OwedAtBirth {
    /// The slots that its parked head names. Empty where a writer opened it already, which arms its own.
    pub roots: RowDeadlineRoots,
    /// It is still parked and can hold a row that expires, and no writer has named the first one.
    pub expiring_rows: bool,
    pub index_stages: Vec<rtdb_typed::model::IndexStageExpiry>,
}

/// Arms every timer that a database born by `succession` takes over ([`rtdb_history::succession`]).
pub async fn arm_newborn(
    registers: &DueStore, pool: &Pool, log: &DatabaseLog, succession: Succession, owed: &OwedAtBirth, armed_by: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let Timers {
        deadlines, conversions, first_expiry, index_stages,
        report: _, // the birth reports it, or the first writer does
        follow_up: _, // the fire of the predecessor's own timer passes it on
    } = timers(succession);
    let db = Db(log.database());
    let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db);
    let cell = Cell::new(log.db.cell.as_str());
    if deadlines { arm_slots(registers, &index, &cell, pool, db, owed.roots, armed_by).await?; }
    arm_newborn_dues(registers, pool, log, &index, (conversions, first_expiry, index_stages), owed, armed_by).await
}

/// Arms what a newborn database owes beside its row deadlines: conversions, its first expiry and the ends of index stages.
async fn arm_newborn_dues(
    registers: &DueStore, pool: &Pool, log: &DatabaseLog, index: &RowDeadlineIndex<'_>,
    (conversions, first_expiry, index_stages): (bool, bool, bool), owed: &OwedAtBirth, armed_by: &str,
) -> Result<()> {
    let db = Db(log.database());
    let cell = Cell::new(log.db.cell.as_str());
    let mut dues = Vec::new();
    if conversions {
        for (enrollment, generation) in index.wakeup_conversions_due(owed.roots).await? {
            dues.push(DatabaseDue::new(DueMarker::wakeup_conversion(pool.clone(), db, enrollment, generation), armed_by));
        }
    }
    // Which row expires first is known once a writer read the rows. So it is woken once, and its park names the next time.
    if first_expiry && owed.expiring_rows { dues.push(DatabaseDue::now(pool, db, DueKind::RowExpiry, armed_by)); }
    if index_stages {
        for expiry in &owed.index_stages {
            let payload = serde_json::to_string(expiry).map_err(|error| invalid(error.to_string()))?;
            dues.push(DatabaseDue::named(DueMarker::index_expiry(pool.clone(), db, expiry), armed_by, payload));
        }
    }
    if row_deadlines_w31_step::owes_arming(dues.len()) { registers.arm_database_dues(&cell, db, Some(pool), &dues).await?; }
    Ok(())
}

async fn arm_slots(
    registers: &DueStore, index: &RowDeadlineIndex<'_>, cell: &Cell, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    index.visit_armed(roots, |row| async move { arm(registers, cell, pool, db, &row, armed_by).await }).await?;
    // A child inherits the fires its parent's cut held pending.
    let mut pending = Vec::new();
    index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |fired| {
        pending.push(RowDeadlineTimer {
            target: crate::due::DueTarget::Unsharded, table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        });
        Ok(true)
    }).await?;
    for timer in event_timers(registers, cell.as_str(), db, &pending).await? { registers.fired_dues().record(pool, &FiredDue { db, timer }).await?; }
    Ok(())
}

/// Arms in the destination what an adopted head owes: its invitations and its fired entries. All of it comes from the head
/// and the catalog that it names, and the source's queue is not read: a node may not list another pool's. What only the
/// source's queue holds, a follow-up of an erase, comes when the source empties it ([`retire_move`]). The deadline index
/// belongs to the database, so nothing of it moves. `log` is the destination's.
///
/// The selected move in the head is the durable record of both pools. It stands before anything is written here, and it is
/// taken off only once the source's copies are gone. So a move that ends before the adoption leaves nothing in the
/// destination, and while no move is selected only the head's own pool holds copies (`RTDB.Erase.MovedCopies`).
///
/// A caller that was suspended can write after another one finished the move, whether the database then left this pool or
/// stayed. So the move is checked once more after the last write, against the head that must still select it, and when it is
/// over this pool gives back what the head does not name.
pub async fn stage_move(
    registers: &DueStore, guard: &SelectedMove<'_>, log: &DatabaseLog, owed: &OwedAtMove, armed_by: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let staged = stage_copies(registers, guard, log, owed, armed_by, memory).await;
    let current = guard.check().await;
    if is_given_back(staged.is_ok(), current.is_ok()) {
        clear_unselected(registers, log, guard.destination(), guard.database(), memory).await?;
    }
    staged.and(current)
}

/// Empties the source of a published move. This node is the source's: it reads and clears only its own pool's queue, and asks
/// the destination for what the head does not name ([`DueStore::arm_database_dues`]).
///
/// The order is: arm in the destination, check the move, remove by the generation that was read. A caller that was
/// suspended fails the check, so it removes nothing of a later stay (`RTDB.Erase.MovedCopies.Handover`). What it asked for
/// went to the pool that the route names, which arms only its own work, so nothing is to be taken back there.
///
/// The route names the destination by now, so later arms go there. One that read the route before writes here, and it
/// reads the route again after that. So this ends once a read of the subject finds nothing.
pub async fn retire_move(registers: &DueStore, cell: &Cell, guard: &SelectedMove<'_>) -> Result<()> {
    let db = guard.database();
    let timers = registers.timers();
    loop {
        let left = timers.left_dues(guard.source(), db).await?;
        if left.is_empty() { break; }
        let dues: Vec<DatabaseDue> = left.iter().map(|left| left.due.clone()).collect();
        if registers.arm_database_dues(cell, db, None, &dues).await? != *guard.destination() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, format!("The route of {db} left the pool of this move")));
        }
        guard.check().await?;
        timers.clear_left(&left).await?;
    }
    timers.retire_moved_deadlines(guard).await?;
    registers.fired_dues().retire_database_move(guard, db).await?;
    guard.check().await
}

/// What the adopted head and the catalog under it owe.
pub struct OwedAtMove {
    pub roots: RowDeadlineRoots,
    /// The set of the newest root, as a report of the parked database has it.
    pub set: crate::due::DueSet,
    pub index_stages: Vec<rtdb_typed::model::IndexStageExpiry>,
}

async fn stage_copies(
    registers: &DueStore, guard: &SelectedMove<'_>, log: &DatabaseLog, owed: &OwedAtMove, armed_by: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let roots = owed.roots;
    let db = guard.database();
    let to = guard.destination();
    let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db);
    let timers = registers.timers();
    let timers = &timers;
    for due in crate::due::due_commit(&owed.set) {
        timers.arm_at_move(&DueMarker::of_db(to.clone(), due.at, due.kind, db), armed_by, None, guard).await?;
    }
    for expiry in &owed.index_stages {
        let payload = serde_json::to_string(expiry).map_err(|error| invalid(error.to_string()))?;
        timers.arm_at_move(&DueMarker::index_expiry(to.clone(), db, expiry), armed_by, Some(&payload), guard).await?;
    }
    let cell = log.db.cell.as_str();
    index.visit_armed(roots, |row| async move {
        let timer = registers.deadlines().timer_names(cell, db).await?.timer(&row);
        let payload = serde_json::to_string(&timer).map_err(|error| invalid(error.to_string()))?;
        let marker = DueMarker::of_row_deadline(to.clone(), db, &timer);
        timers.arm_at_move(&marker, armed_by, Some(&payload), guard).await
    }).await?;
    let mut pending = Vec::new();
    index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |fired| {
        pending.push(RowDeadlineTimer {
            target: rtdb_row_deadlines::DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        });
        Ok(true)
    }).await?;
    for (enrollment, generation) in index.wakeup_conversions_due(roots).await? {
        let marker = DueMarker::wakeup_conversion(to.clone(), db, enrollment, generation);
        timers.arm_at_move(&marker, armed_by, None, guard).await?;
    }
    let pending = event_timers(registers, cell, db, &pending).await?;
    registers.fired_dues().reconcile_move(guard, &pending).await
}

/// Clears `db`'s copies in `pool` that its head does not name: every one when the head is in another pool or ended, and
/// otherwise each whose deadline ended, as a review does. They are listed first, and only the listed writes go, so what an
/// adoption, a fire or a publication writes here later stays.
async fn clear_unselected(registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, memory: &Arc<MemoryBudget>) -> Result<()> {
    for _ in 0..8 {
        let copies = StoredCopies::list(registers, pool, db).await?;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let (elsewhere, ended) = (holder(&observed)? != *pool, matches!(observed.value, Head::Ended { .. }));
        if clearing(elsewhere, ended, false) == Clearing::All {
            if clear_unnamed(registers, &copies.timers.iter().collect::<Vec<_>>(), &copies.fired.iter().collect::<Vec<_>>()).await? { return Ok(()); }
            continue;
        }
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        let annex = log.read_annex(&observed).await.map_err(rtdb_log::log_error)?;
        if annex.has_pending_row_deadline_append() {
            match log.settle_row_deadline_append(observed).await {
                Ok(_) | Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Ended { .. })) => continue,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db);
        let named = NamedCopies::read(&index, pool, db, annex.row_deadlines, false).await?;
        // A selected move freezes the head, so nothing can publish then. Otherwise the head moves first, as in a review.
        let selected = log.move_control(&observed).await.map_err(rtdb_log::log_error)?.is_some();
        if clearing(elsewhere, ended, selected) == Clearing::UnnamedAfterMove {
            let before = observed.version;
            match log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?).await {
                Ok(moved) if rtdb_row_deadlines::fences_publication(before.0, moved.version.0) => {}
                Ok(_) | Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Ended { .. })) => continue,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        let (timers, fired) = named.unnamed(&copies);
        if clear_unnamed(registers, &timers, &fired).await? { return Ok(()); }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

/// What the slots of one head keep in its pool.
#[derive(Default)]
struct NamedCopies {
    /// The armed deadlines, each by its marker and the time it is armed for.
    timers: std::collections::BTreeSet<(String, rtdb_store::register::Millis)>,
    /// The timers fired and not yet claimed, and the armed ones, because a fire records its entry before the head CAS that publishes it.
    fired: std::collections::BTreeSet<TimerId>,
}

impl NamedCopies {
    async fn read(index: &RowDeadlineIndex<'_>, pool: &Pool, db: Db, roots: RowDeadlineRoots, ended: bool) -> Result<Self> {
        let armed = if ended { Vec::new() } else { rtdb_row_deadlines::armed_timers(&index.all_slots(roots).await?) };
        let mut pending = Vec::new();
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |slot| {
            pending.push((slot.row, slot.role, slot.slot.armed.event_id));
            Ok(true)
        }).await?;
        if row_deadlines_step::names_nothing(armed.len(), pending.len()) { return Ok(Self::default()); }
        let names = index.names().await?;
        let armed: Vec<_> = armed.iter().map(|deadline| names.timer(deadline)).collect();
        let timers = armed.iter().map(|timer| {
            let marker = marker_of(pool, db, timer);
            (marker.id, marker.at)
        }).collect();
        let fired = armed.iter().map(|timer| timer.id)
            .chain(pending.iter().map(|(row, role, event)| names.id(row, role, *event))).collect();
        Ok(Self { timers, fired })
    }

    /// The listed copies that the head does not name.
    fn unnamed<'c>(&self, copies: &'c StoredCopies) -> (Vec<&'c ListedDeadline>, Vec<&'c ListedFired>) {
        let timers = copies.timers.iter()
            .filter(|listed| !self.timers.contains(&(listed.marker.id.clone(), listed.deadline))).collect();
        let fired = copies.fired.iter().filter(|listed| !self.fired.contains(&listed.due.timer.id)).collect();
        (timers, fired)
    }
}

/// Clears the stored copies of `db`'s ended deadlines and answers whether none is left. The index pages name rows under
/// the seal of the database, and the timers and fired entries name only tables, purposes and times. The database has resolved every erase the caller asks for, so its committed slots name no erased row.
///
/// `basis` is the history the database still answers from, or the record that nothing reads it again: then all its copies
/// go. A copy written after this read names a row the resolved slots name, except by a process that read the slots
/// before the erase and then stopped: [`fire_timer`] and the writer's reservation withdraw what such a read recorded.
///
/// An interest wake from the erase or before it can name the place of a row the erase ended, which `kept` gives by keyed
/// digest. It is a promise to the wakeup's handler, so it is waited for and never dropped: the handler consumes it, or
/// an operator withdraws the enrollment, which the answer names. A wake on any other place does not hold.
///
/// A restore can arm an ended event again under its own id, and a publication can arm its deadline before the head names it.
/// So a timer goes only after the head moved without naming it, and only at the write it was listed at
/// ([`crate::due_queue::DueRegisters::clear_listed`]).
///
/// Anything but [`EndedCopies::Cleared`] leaves the review owed, so the erase stays pending and its deadline pages.
pub async fn clear_ended_copies(
    registers: &DueStore, local: &Pool, cell: &str, db: Db, log: Option<&DatabaseLog>, basis: CopyBasis<&ErasedPlaces>,
    memory: &Arc<MemoryBudget>,
) -> Result<ReviewedCopies> {
    let mut damaged = std::collections::BTreeSet::new();
    let left = clear_copies(registers, local, cell, db, log, basis, memory, &mut damaged).await?;
    Ok(ReviewedCopies { left, damaged })
}

/// Whether `db` has a deadline of a row that `erased` names, at its head or in the slots that its head retains. A head whose
/// append or move is not decided answers yes, and is asked again. Without a head it is not known: a birth that is under way takes
/// its deadlines from its parent with its head. That ends with the head, or with the disposal of the birth that failed.
pub async fn holds_deadline_of(
    registers: &DueStore, cell: &str, db: Db, log: &DatabaseLog, erased: &ErasedRows, memory: &Arc<MemoryBudget>,
) -> Result<NamedDeadlines> {
    let head = match log.head().await {
        Ok(head) => head,
        Err(Refusal::NotFound) => return Ok(NamedDeadlines::NotKnown),
        Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => return Ok(NamedDeadlines::NotKnown),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    if log.move_control(&head).await.map_err(rtdb_log::log_error)?.is_some() { return Ok(NamedDeadlines::Held); }
    let annex = log.read_annex(&head).await.map_err(rtdb_log::log_error)?;
    if annex.has_pending_row_deadline_append() { return Ok(NamedDeadlines::Held); }
    let index = RowDeadlineIndex::new(registers.deadlines(), memory, cell, db).over(log, head.version.into());
    let retained = RowDeadlineRoots { slots: annex.retained_deadline_slots, fired: None };
    let held = index.deadline_of(annex.row_deadlines, erased).await? || index.deadline_of(retained, erased).await?;
    Ok(if held { NamedDeadlines::Held } else { NamedDeadlines::Free })
}

/// [`clear_ended_copies`], which adds each root that it could not open to `damaged`.
#[allow(clippy::too_many_arguments)]
async fn clear_copies(
    registers: &DueStore, local: &Pool, cell: &str, db: Db, log: Option<&DatabaseLog>, basis: CopyBasis<&ErasedPlaces>,
    memory: &Arc<MemoryBudget>, damaged: &mut std::collections::BTreeSet<String>,
) -> Result<EndedCopies> {
    let head = match log {
        Some(log) => match log.head().await {
            Ok(head) => Some(head),
            Err(Refusal::NotFound) => None,
            Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => None,
            Err(error) => return Err(rtdb_log::log_error(error)),
        },
        None => None,
    };
    let (kept, places) = match basis {
        CopyBasis::Kept(kept, places) => (kept, places),
        CopyBasis::Unread(unread) => {
            if unread.database() != db.0 { return Err(invalid("The record that nothing reads a database names another one")); }
            // No End passes a selected move, and a finished move left copies in the head's pool only. A caller without the
            // log clears the index, which is stored by database. A node can list only its own pool, so when the head was in
            // another one, the disposal there lists the timers for the last time.
            let pool = head.as_ref().map(holder).transpose()?.unwrap_or_else(|| local.clone());
            forget_copies(registers, &pool, cell, unread, memory).await?;
            return Ok(EndedCopies::Cleared);
        }
    };
    let (Some(log), Some(mut head)) = (log, head) else { return Ok(EndedCopies::Stored) };
    let route_cell = Cell::new(cell);
    let mut from = None;
    for _ in 0..8 {
        let pool = holder(&head)?;
        if registers.control_records().holds_incoming_dues(&route_cell, &pool, db).await? { return Ok(EndedCopies::Stored); }
        log.check_head(&head.value).map_err(rtdb_log::log_error)?;
        // Until the selected move is finished, the pool that gave the head away still holds copies.
        if log.move_control(&head).await.map_err(rtdb_log::log_error)?.is_some() { return Ok(EndedCopies::Stored); }
        let annex = log.read_annex(&head).await.map_err(rtdb_log::log_error)?;
        let ended = matches!(head.value, Head::Ended { .. });
        if annex.has_pending_row_deadline_append() {
            if ended { return Ok(EndedCopies::Stored); }
            match log.settle_row_deadline_append(head).await {
                Ok(settled) => head = settled,
                Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) => head = *current,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
            continue;
        }
        let index = RowDeadlineIndex::new(registers.deadlines(), memory, cell, db).over(log, head.version.into());
        // The listing leaves out what this head names, so the head first lets go of every checkpoint with an erased row.
        let (roots, retained) = (annex.row_deadlines, RowDeadlineRoots { slots: annex.retained_deadline_slots, fired: None });
        if ended {
            if index.owes_scrub(roots, kept.oldest).await? || index.owes_scrub(retained, kept.oldest).await? { return Ok(EndedCopies::Stored); }
            if let Some(held) = waits_for_wake(&index, db, [roots, retained], kept, places).await? { return Ok(held); }
        } else {
            // No restore selects a version below the oldest kept root, so the checkpoint it would read is the oldest needed.
            let trimmed = index.trim_wakeup_cuts_below(roots, kept.oldest).await?;
            let scrubbed = index.scrub_wakeup_cuts(trimmed, kept.oldest).await?;
            if scrubbed != roots {
                match log.publish_head_roots(HeadRoots::of(head).map_err(rtdb_log::log_error)?.step(roots, scrubbed)).await {
                    // A transaction can still be reading the checkpoints just replaced, so their pages go in the next review.
                    Ok(_) => return Ok(EndedCopies::Stored),
                    Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) => head = *current,
                    Err(error) => return Err(rtdb_log::write_error(error)),
                }
                continue;
            }
        }
        // Every copy is listed before the head is read, so a copy the head does not name had ended by then.
        let stored = index.list_unreached(roots, retained.slots, from.as_ref()).await?;
        let copies = StoredCopies::list(registers, &pool, db).await?;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        let now_ended = matches!(observed.value, Head::Ended { .. });
        if row_deadlines_w29_step::listing_void(observed.owner == head.owner, ended, now_ended) { head = observed; continue; }
        if log.move_control(&observed).await.map_err(rtdb_log::log_error)?.is_some() { return Ok(EndedCopies::Stored); }
        let annex = log.read_annex(&observed).await.map_err(rtdb_log::log_error)?;
        // The next round settles an undecided append.
        if annex.has_pending_row_deadline_append() { head = observed; continue; }
        let changed = annex.row_deadlines != roots;
        let roots = annex.row_deadlines;
        if changed && index.owes_scrub(roots, kept.oldest).await? { head = observed; continue; }
        let (unnamed, unfired) = NamedCopies::read(&index, &pool, db, roots, ended).await?.unnamed(&copies);
        let moved = if ended {
            // An end takes no further publication, so it fences the listing by itself.
            observed
        } else {
            let before = observed.version;
            match log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?).await {
                Ok(moved) if rtdb_row_deadlines::fences_publication(before.0, moved.version.0) => moved,
                Ok(_) => return Ok(EndedCopies::Stored),
                Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) => { head = *current; continue; }
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        };
        let left = index.delete_unreached(stored, roots, annex.retained_deadline_slots).await?;
        damaged.extend(left.damaged);
        from = left.next;
        // One armed, claimed or recorded since the listing is judged again. Each round deletes a bounded number of pages.
        if !clear_unnamed(registers, &unnamed, &unfired).await? || from.is_some() { head = moved; continue; }
        let retained = RowDeadlineRoots { slots: annex.retained_deadline_slots, fired: None };
        if !ended && let Some(held) = waits_for_wake(&index, db, [roots, retained], kept, places).await? { return Ok(held); }
        return named_or_cleared(&index, [roots, retained], places).await;
    }
    Ok(EndedCopies::Stored)
}

/// What the first wake on an erased row's place in one of `roots` leaves of the review, where there is one.
async fn waits_for_wake(
    index: &RowDeadlineIndex<'_>, db: Db, roots: [RowDeadlineRoots; 2], kept: KeptHistory, places: &ErasedPlaces,
) -> Result<Option<EndedCopies>> {
    for roots in roots {
        let Some(enrollment) = index.wake_of_erased(roots, kept, places).await? else { continue };
        tracing::warn!(database = %db, %enrollment, erased = kept.erased.0,
            "An erase waits for an interest wake on an erased row's place. Consume it or withdraw the enrollment.");
        return Ok(Some(EndedCopies::Wake { enrollment }));
    }
    Ok(None)
}

/// What is left once every copy that `roots` do not name is gone: the ends at which they name rows of the erase, if any.
async fn named_or_cleared(index: &RowDeadlineIndex<'_>, roots: [RowDeadlineRoots; 2], places: &ErasedPlaces) -> Result<EndedCopies> {
    let mut ends = std::collections::BTreeSet::new();
    for roots in roots {
        ends.extend(index.expiries_of(roots, places.rows()).await?.into_iter().map(|entry| (entry.row, entry.at_micros)));
    }
    Ok(if ends.is_empty() { EndedCopies::Cleared } else { EndedCopies::Named { ends } })
}

/// Clears the timers and fired entries a moved head does not name, and answers whether all of them are gone.
async fn clear_unnamed(registers: &DueStore, unnamed: &[&ListedDeadline], unfired: &[&ListedFired]) -> Result<bool> {
    let mut gone = true;
    for listed in unfired { gone = row_deadlines_step::all_gone(gone, registers.fired_dues().forget_listed(listed).await?); }
    for listed in unnamed { gone = row_deadlines_step::all_gone(gone, registers.timers().clear_listed(listed).await?); }
    Ok(gone)
}

/// Removes the deadline index of a database that nothing reads any more, and its copies in `pool`. A repeat finds the rest.
pub async fn forget_copies(
    registers: &DueStore, pool: &Pool, cell: &str, unread: UnreadHead, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let db = Db(unread.database());
    let timers = registers.timers();
    for (marker, _) in timers.row_deadline_markers_of(pool, db).await? { timers.clear_disposed(&marker).await?; }
    registers.fired_dues().forget_database(pool, db).await?;
    RowDeadlineIndex::new(registers.deadlines(), memory, cell, db).delete_all(unread).await
}

/// Forgets a fired entry recorded for a fire that no head took: the publication lost its head, and then the row's
/// deadline ended. The head is read again after the listing, because a restore can have brought the slot back.
async fn forget_unpublished_fire(
    registers: &DueStore, log: &DatabaseLog, index: &RowDeadlineIndex<'_>, pool: &Pool, db: Db, due: &EventTimer,
) -> Result<()> {
    let listed = registers.fired_dues().listed(pool, FiredDue { db, timer: due.clone() }).await?;
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    if !log.holds_pool(&observed) { return Ok(()); }
    for roots in log.nameable_row_deadline_roots(&observed).await.map_err(rtdb_log::log_error)? {
        if index.named_slot(roots, due.id).await?.is_some() { return Ok(()); }
    }
    registers.fired_dues().forget_listed(&listed).await.map(drop)
}

pub fn require_home_target(target: crate::due::DueTarget) -> Result<()> {
    if !target.is_unsharded() {
        return Err(super::firing::extension_required());
    }
    Ok(())
}

pub async fn fire_due(
    registers: &DueStore, logs: &PoolLog, pool: &Pool, db: Db, due: &EventTimer, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    if pool.as_str() != logs.scope.pool.name.as_str() {
        return Err(invalid("The deadline pool does not match this pool log"));
    }
    require_home_target(due.target)?;
    if due.at_micros < 0 {
        return Err(invalid("The row deadline timestamp is negative"));
    }
    fire_timer(registers, logs, pool, db, due, memory).await
}

/// The timer names no row. The index at the head resolves it, and a timer that the head does not name ends without a fire.
async fn fire_timer(
    registers: &DueStore, logs: &PoolLog, pool: &Pool, db: Db, due: &EventTimer, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let log = logs.database(db.0);
    let controls = registers.control_records();
    let cell = Cell::new(log.db.cell.as_str());
    if controls.holds_incoming_dues(&cell, pool, db).await? { return Err(rtdb_log::log_error(Refusal::Busy)); }
    // Adoption stages invitations before it publishes the destination head.
    let mut observed = log.head().await.map_err(|error| {
        rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })
    })?;

    for _ in 0..8 {
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        if !log.holds_pool(&observed) {
            let records = registers.control_records();
            let cell = Cell::new(log.db.cell.as_str());
            let routed = records.read_route(&cell, db).await?.map(|route| Ok::<_, Anomaly>(route.value.pool == holder(&observed)?)).transpose()?;
            return Ok(ends_with_the_move(routed));
        }
        if matches!(observed.value, Head::Ended { .. }) { return Ok(true); }
        rtdb_cell_records::standing::Standing::read_live(&log, &observed).await?.require_due_work(&log)?;
        let roots = match RowDeadlineHead::from_head(&observed) {
            Ok(RowDeadlineHead::Open(roots)) => roots,
            Ok(_) => return Ok(true),
            Err(Refusal::Busy) => {
                match log.settle_row_deadline_append(observed).await {
                    Ok(settled) => observed = settled,
                    Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                        observed = *current,
                    Err(error) => return Err(rtdb_log::write_error(error)),
                }
                continue;
            }
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db).over(&log, observed.version.into());
        let named = index.named_slot(roots, due.id).await?;
        if let Some(named) = &named
            && named.role == rtdb_history::row_deadline::WAKEUP_PURPOSE
            && let Some((_, id, generation, _)) = rtdb_typed::submit::wakeup_lane::WakeupLaneAddress::lane_parts(&named.row.row_key)
        {
            let layout = index.wakeup_enrollment(roots, id).await?.and_then(|entry| entry.layout().map(|layout| layout.generation.0));
            // Conversion reopens this exact event against the winning layout.
            if is_converted(layout, generation.0) { return Ok(false); }
        }
        let now = KeeperTime::new(&log).witness().await?.lower().0;
        if is_early(now, due.at_micros) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_EARLY, "The witnessed lower bound has not reached the row deadline"));
        }
        let staged = match &named {
            Some(named) => index.stage_fire(roots, named.row.clone(), &named.role, named.slot.schedule().event_id, now).await?,
            None => None,
        };
        let Some((next, _fired)) = staged else {
            // The event was re-armed, cancelled, already fired, or ended with its row.
            if moves_the_head_first(named.is_some(), due.role == rtdb_history::row_deadline::WAKEUP_PURPOSE) {
                // A conversion arms before its head CAS and holds no reservation. The move makes one still in flight
                // lose that CAS and arm again, so this fire ends no wake that the head is about to name.
                match log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?).await {
                    Ok(_) => {}
                    Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) => {
                        observed = *current;
                        continue;
                    }
                    Err(error) => return Err(rtdb_log::write_error(error)),
                }
            }
            forget_unpublished_fire(registers, &log, &index, pool, db, due).await?;
            return Ok(true);
        };
        // The pool's fired-unclaimed index names the fire before the head CAS publishes it, so a published fire is
        // never missing from it. An entry whose CAS is lost is spurious: the next round, or the timer's next fire, forgets it.
        registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await?;
        match log.publish_fired_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?.step(roots, next)).await {
            Ok(_) => return Ok(true),
            Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                observed = *current,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

/// The signed history of one place at a captured head.
struct CapturedLanes<'a> {
    head: &'a rtdb_database::read_capture::UnopenedHead,
    table: &'a TableRef,
    place: &'a [u8],
}

#[async_trait::async_trait]
impl LaneHistory for CapturedLanes<'_> {
    async fn newest_work(
        &self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, observed: Version,
    ) -> Result<Option<LaneWork<WriterChangeCursor>>> {
        self.head.newest_lane_work(self.table, self.place, key, lane, observed)
    }
}

/// Converts one exact keyed wake at the committed head. True consumes the old invitation.
pub async fn convert_wakeup_due(
    registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener, due: &EventTimer,
) -> Result<bool> {
    use rtdb_history::row_deadline::WAKEUP_PURPOSE;
    use rtdb_typed::submit::wakeup_lane::{WakeupLaneAddress, WakeupFiring};

    let home = matches!(due.target, rtdb_row_deadlines::DueTarget::Unsharded);
    if !row_deadlines_w29_step::is_keyed_wake(due.role == WAKEUP_PURPOSE, home) {
        return Ok(false);
    }
    let memory = &opener.settings().memory;
    let index = RowDeadlineIndex::new(registers.deadlines(), memory, log.db.cell.as_str(), db)
        .with_lineage(&opener.lineage_keys(db.0).await?);
    let buffers = opener.buffers();
    for _ in 0..8 {
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        if !log.holds_pool(&observed) { return Err(rtdb_log::log_error(Refusal::Busy)); }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Ok(false); };
        // The fire that follows ends the timer of a slot that is gone.
        let Some(named) = index.named_slot(roots, due.id).await? else { return Ok(false); };
        let event_id = named.slot.schedule().event_id;
        let Some(firing) = WakeupFiring::new(named.row.table.clone(), &named.row.row_key, event_id) else { return Ok(false); };
        let (place, id) = WakeupLaneAddress::parts(&named.row.row_key).ok_or_else(|| invalid("Invalid keyed wakeup address"))?;
        let Some(entry) = index.wakeup_enrollment(roots, id).await? else { return Ok(false); };
        let Some(layout) = entry.layout() else { return Ok(false); };
        if !is_converted(Some(layout.generation.0), firing.generation().0) { return Ok(false); }
        let held = index.wakeup_firing_slot(roots, &firing).await?.map(|slot| slot.schedule().event_id == event_id);
        if row_deadlines_w29_step::event_over(held) { return Ok(true); }
        let cursor = match opener.reader_at_head(log.clone(), observed.clone(), buffers.object_store().as_ref()).await {
            Err(error) if error.code == rtdb_log::errors::HEAD_MOVED => continue,
            opened => opened?,
        };
        let head = rtdb_database::DatabaseHandle::open(std::sync::Arc::new(cursor)).applied_head().await?;
        let at = head.cut().basis.version();
        let Some(converted) = index.stage_wakeup_conversion(roots, &firing, at, due.target, &CapturedLanes { head: &head, table: &named.row.table, place }).await? else {
            // Nothing is written here, so no compare-and-swap checks the head. The wake is consumed only at the head that stands.
            let standing = log.head().await.map_err(rtdb_log::log_error)?.version;
            if !row_deadlines_w29_step::head_stands(observed.version.0, standing.0) { continue; }
            return Ok(true);
        };
        // Arm first. A lost CAS can leave an invitation for an absent exact UUID, which is a quiet fire.
        for successor in &converted.armed {
            arm(registers, &Cell::new(log.db.cell.as_str()), pool, db, successor, "keyed-wakeup-conversion").await?;
        }
        rtdb_cell_records::standing::Standing::read_live(log, &observed).await?.require_due_work(log)?;
        // The head CAS below ends the slot, so what was listed before it is all that this conversion may forget.
        let ended = registers.fired_dues().listed(pool, FiredDue { db, timer: due.clone() }).await?;
        match log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?.step(roots, converted.roots)).await {
            Ok(_) => {
                registers.fired_dues().forget_listed(&ended).await?;
                return Ok(true);
            }
            Err(WriteError::Definite(Refusal::HeadMoved { .. })) => continue,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

/// Converts each wake of a page and answers the first failure, which holds back no other wake.
async fn convert_page(
    registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener, page: &[RowDeadlineTimer],
) -> Result<Option<Anomaly>> {
    let mut failure = None;
    for due in event_timers(registers, log.db.cell.as_str(), db, page).await? {
        if let Err(error) = convert_wakeup_due(registers, log, pool, db, opener, &due).await {
            failure.get_or_insert(error);
        }
    }
    Ok(failure)
}

pub async fn convert_wakeup_firings(
    registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener,
    enrollment: uuid::Uuid, generation: rtdb_value::coord::Version,
) -> Result<super::FireOutcome> {
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    if !log.holds_pool(&observed) { return Ok(super::FireOutcome::Rerouted); }
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
        else { return Ok(super::FireOutcome::Superseded); };
    let index = RowDeadlineIndex::new(registers.deadlines(), &opener.settings().memory, log.db.cell.as_str(), db);
    let Some(entry) = index.wakeup_enrollment(roots, enrollment).await? else { return Ok(super::FireOutcome::Superseded); };
    if row_deadlines_step::layout_behind(entry.layout().map(|layout| layout.generation.0), generation.0) {
        return Ok(super::FireOutcome::Superseded);
    }
    let limit = const { std::num::NonZeroUsize::new(32).unwrap() };
    let page = index.superseded_wakeup_firings(roots, &entry, None, limit).await?;
    let page: Vec<_> = page.into_iter().map(|(_, due)| due).collect();
    let failure = convert_page(registers, log, pool, db, opener, &page).await?;
    // A committed conversion removes its exact fired key, so retry and takeover resume at the next outstanding key.
    match (pass_ends(failure.is_some(), page.len(), limit.get()), failure) {
        (_, Some(error)) => Err(error),
        (Pass::Done, None) => Ok(super::FireOutcome::Done),
        (Pass::Again | Pass::Failed, None) => Ok(super::FireOutcome::NotYet),
    }
}


fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_PAYLOAD, message) }
