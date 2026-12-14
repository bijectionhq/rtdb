use std::sync::Arc;

use rtdb_value::coord::HOME_OWNER;
use logkeeper_contract::{Head, Refusal, WriteError};
use rtdb_budget::memory::MemoryBudget;
use rtdb_row_deadlines::{RowDeadlineIndex, RowDeadlineTimer};
use rtdb_history::row_deadline::{RowAddress, RowRange};
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, deadline::{RowDeadlineHead, RowDeadlineRoots}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::due_queue::{DueMarker, pacing_millis};
use crate::fired_dues::FiredDue;
use crate::due_store::DueStore;

pub async fn arm(registers: &DueStore, pool: &Pool, db: Db, row: &RowDeadlineTimer, armed_by: &str) -> Result<()> {
    let payload = serde_json::to_string(row).map_err(|error| invalid(error.to_string()))?;
    registers.timers().arm_named(&DueMarker::of_row_deadline(pool.clone(), db, row), armed_by, Some(&payload)).await
}

/// Rebuilds the sweep invitations from the committed layouts and the durable fired index.
async fn arm_conversion_sweeps(
    registers: &DueStore, pool: &Pool, db: Db, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    for (enrollment, generation) in index.reaction_conversions_due(roots).await? {
        let marker = DueMarker::reaction_conversion(pool.clone(), db, enrollment, generation);
        registers.timers().arm(&marker, armed_by).await?;
    }
    Ok(())
}

/// Brings `db`'s armed row deadlines in step with `armed`. A deadline is one item whatever time the queue now indexes it
/// under: arming one that a claim or a back-off re-timed finds it there and leaves it, and only a deadline `armed` no
/// longer names, by its id and the deadline it was armed for, is cleared.
pub(super) async fn reconcile_timers(
    registers: &DueStore, pool: &Pool, db: Db, armed: &[RowDeadlineTimer], armed_by: &str,
) -> Result<()> {
    let mut desired = std::collections::BTreeSet::new();
    for row in armed {
        let marker = DueMarker::of_row_deadline(pool.clone(), db, row);
        desired.insert((marker.id, marker.at));
        arm(registers, pool, db, row, armed_by).await?;
    }
    let timers = registers.timers();
    for (existing, deadline) in timers.row_deadline_markers_of(pool, db).await? {
        if !desired.contains(&(existing.id.clone(), deadline)) {
            timers.clear(&existing).await?;
        }
    }
    Ok(())
}

pub async fn reconcile_restored(
    registers: &DueStore, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let index = RowDeadlineIndex::new(registers.directory().shared().objects(), memory, pool, db);
    let slots = index.all_slots(roots).await?;
    let armed = rtdb_row_deadlines::armed_timers(&slots);
    reconcile_timers(registers, pool, db, &armed, armed_by).await?;
    let pending = rtdb_row_deadlines::pending_timers(&slots);
    arm_conversion_sweeps(registers, pool, db, &index, roots, armed_by).await?;
    registers.fired_dues().reconcile(pool, db, &pending).await
}

pub async fn arm_fork(
    registers: &DueStore, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let index = RowDeadlineIndex::new(registers.directory().shared().objects(), memory, pool, db);
    index.visit_armed(roots, |row| async move { arm(registers, pool, db, &row, armed_by).await }).await
}

pub async fn stage_move(
    registers: &DueStore, guard: &rtdb_cell_records::records::MoveGuard<'_>, roots: RowDeadlineRoots, armed_by: &str, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let db = guard.database();
    let to = guard.destination();
    let objects = registers.directory().shared().objects();
    let source = RowDeadlineIndex::new(objects, memory, guard.source(), db);
    let destination = RowDeadlineIndex::new(objects, memory, to, db);
    destination.copy_from(&source, roots).await?;
    let timers = registers.timers();
    let timers = &timers;
    destination.visit_armed(roots, |row| async move {
        let payload = serde_json::to_string(&row).map_err(|error| invalid(error.to_string()))?;
        let marker = DueMarker::of_row_deadline(to.clone(), db, &row);
        timers.arm_at_move(&marker, armed_by, Some(&payload), guard).await
    }).await?;
    let mut pending = Vec::new();
    destination.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |fired| {
        pending.push(RowDeadlineTimer {
            target: rtdb_row_deadlines::DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        });
        Ok(true)
    }).await?;
    for (enrollment, generation) in destination.reaction_conversions_due(roots).await? {
        let marker = DueMarker::reaction_conversion(to.clone(), db, enrollment, generation);
        timers.arm_at_move(&marker, armed_by, None, guard).await?;
    }
    registers.fired_dues().reconcile_move(guard, &pending).await
}

pub fn require_home_target(target: crate::due::DueTarget) -> Result<()> {
    if !target.is_unsharded() {
        return Err(super::firing::extension_required());
    }
    Ok(())
}

pub async fn fire_due(
    registers: &DueStore, logs: &PoolLog, pool: &Pool, db: Db, row: &crate::due::RowDeadlineDue, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    if pool.as_str() != logs.scope.pool.name.as_str() {
        return Err(invalid("The deadline pool does not match this pool log"));
    }
    let due = RowDeadlineTimer::from(row);
    require_home_target(due.target)?;
    if due.at_micros < 0 {
        return Err(invalid("The row deadline timestamp is negative"));
    }
    fire_timer(registers, logs, pool, db, &due, memory).await
}

async fn fire_timer(
    registers: &DueStore, logs: &PoolLog, pool: &Pool, db: Db, due: &RowDeadlineTimer, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let event_id = due.event_id;
    let log = logs.database(db.0);
    let controls = registers.control_records();
    let cell = Cell::new(log.db.cell.as_str());
    if controls.holds_incoming_dues(&cell, pool, db).await? { return Err(rtdb_log::log_error(Refusal::Busy)); }
    // Adoption stages invitations before it publishes the destination head.
    let mut observed = log.head().await.map_err(|error| {
        rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })
    })?;

    let index = RowDeadlineIndex::new(registers.directory().shared().objects(), memory, pool, db);
    let row = RowAddress { table: due.table.clone(), row_key: due.row_key.clone() };

    for _ in 0..8 {
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        if observed.pool != log.db.pool {
            let records = registers.control_records();
            let cell = Cell::new(log.db.cell.as_str());
            return Ok(records.read_route(&cell, db).await?.is_some_and(|route| route.value.pool.as_str() == observed.pool.name.as_str()));
        }
        if matches!(observed.value, Head::End { .. }) { return Ok(true); }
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
        if due.role == rtdb_history::row_deadline::REACTION_PURPOSE
            && let Some((_, id, generation, _)) = rtdb_typed::submit::reaction::ReactionAddress::lane_parts(&row.row_key)
            && index.reaction_enrollment(roots, id).await?.and_then(|entry| entry.layout())
                .is_some_and(|layout| layout.generation > generation)
        {
            // Conversion reopens this exact event against the winning layout.
            return Ok(false);
        }
        let now = KeeperTime::new(&log).witness().await?.lower().0;
        if now < due.at_micros {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_EARLY, "The witnessed lower bound has not reached the row deadline"));
        }
        let Some((next, _fired)) = index.stage_fire(roots, row.clone(), &due.role, event_id, now).await? else {
            // The event was re-armed, cancelled, already fired, or ended with its row.
            return Ok(true);
        };
        // The pool's fired-unclaimed index names the fire before the head CAS publishes it, so a published fire is
        // never missing from it; an entry whose CAS is lost is spurious, and its readers forget it.
        registers.fired_dues().record(pool, &FiredDue { db, timer: due.clone() }).await?;
        match log.publish_row_deadline_fire(observed, next).await {
            Ok(_) => return Ok(true),
            Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                observed = *current,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

/// Converts one exact keyed wake at the committed head. True consumes the old invitation.
pub async fn convert_reaction_due(
    registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener, due: &RowDeadlineTimer,
) -> Result<bool> {
    use rtdb_history::row_deadline::REACTION_PURPOSE;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionFiring};

    if due.role != REACTION_PURPOSE || !matches!(due.target, rtdb_row_deadlines::DueTarget::Unsharded) {
        return Ok(false);
    }
    let Some(firing) = ReactionFiring::new(due.table.clone(), &due.row_key, due.event_id) else { return Ok(false); };
    let (place, id) = ReactionAddress::parts(&due.row_key).ok_or_else(|| invalid("Invalid keyed reaction address"))?;
    let memory = &opener.settings().memory;
    let index = RowDeadlineIndex::new(registers.directory().shared().objects(), memory, pool, db);
    let buffers = opener.buffers();
    for _ in 0..8 {
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        if observed.pool != log.db.pool { return Err(rtdb_log::log_error(Refusal::Busy)); }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Ok(false); };
        let Some(entry) = index.reaction_enrollment(roots, id).await? else { return Ok(false); };
        let Some(layout) = entry.layout() else { return Ok(false); };
        if layout.generation <= firing.generation() { return Ok(false); }
        if index.reaction_firing_slot(roots, &firing).await?.is_none_or(|slot| slot.schedule().event_id != due.event_id) {
            return Ok(true);
        }
        let cursor = opener.reader_at_head(log.clone(), observed.clone(), buffers.object_store().as_ref(), None).await?;
        let head = rtdb_database::DatabaseHandle::open(std::sync::Arc::new(cursor)).current_head().await?;
        let state = head.state();
        let at = state.cut().basis.version();
        let place = state.snapshot().lineage_keys().change_place(&due.table, place);
        let Some(converted) = index.stage_reaction_conversion(roots, &firing, at, due.target, |key, lane| {
            state.meta.newest_reaction_cursor(&due.table, place, key, lane, at)
        }).await? else { return Ok(true); };
        // Arm first. A lost CAS can leave an invitation for an absent exact UUID, which is a quiet fire.
        for successor in &converted.armed {
            arm(registers, pool, db, successor, "keyed-reaction-conversion").await?;
        }
        rtdb_cell_records::standing::Standing::read_live(log, &observed).await?.require_due_work(log)?;
        match log.compare_row_deadline_roots(observed, converted.roots).await {
            Ok(_) => {
                registers.fired_dues().forget(pool, &FiredDue { db, timer: due.clone() }).await?;
                return Ok(true);
            }
            Err(WriteError::Definite(Refusal::HeadMoved { .. })) => continue,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

pub async fn convert_reaction_firings(
    registers: &DueStore, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener,
    enrollment: uuid::Uuid, generation: rtdb_value::coord::Version,
) -> Result<super::FireOutcome> {
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    if observed.pool != log.db.pool { return Ok(super::FireOutcome::Rerouted); }
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
        else { return Ok(super::FireOutcome::Superseded); };
    let index = RowDeadlineIndex::new(registers.directory().shared().objects(), &opener.settings().memory, pool, db);
    let Some(entry) = index.reaction_enrollment(roots, enrollment).await? else { return Ok(super::FireOutcome::Superseded); };
    if entry.layout().is_none_or(|layout| layout.generation < generation) {
        return Ok(super::FireOutcome::Superseded);
    }
    let limit = std::num::NonZeroUsize::new(32).expect("a reaction page is nonempty");
    let page = index.superseded_reaction_firings(roots, &entry, None, limit).await?;
    let mut failure = None;
    for (_, due) in &page {
        if let Err(error) = convert_reaction_due(registers, log, pool, db, opener, due).await {
            failure.get_or_insert(error);
        }
    }
    if let Some(error) = failure { return Err(error); }
    // A committed conversion removes its exact fired key, so retry and takeover resume at the next outstanding key.
    Ok(if page.len() == limit.get() { super::FireOutcome::NotYet } else { super::FireOutcome::Done })
}


fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_PAYLOAD, message) }
