use logkeeper_contract::{Head, Refusal, WriteError};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, RowDeadlineTimer};
use rtdb_history::row_deadline::{RowAddress, RowRange};
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, deadline::{RowDeadlineHead, RowDeadlineRoots}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::due_queue::{DueMarker, pacing_millis};
use super::node_executor::DeadlineHolder;
use crate::fired_dues::FiredDue;
use crate::registers::Registers;

pub(super) async fn arm(registers: &Registers, pool: &Pool, db: Db, row: &RowDeadlineTimer, armed_by: &str) -> Result<()> {
    let payload = serde_json::to_string(row).map_err(|error| invalid(error.to_string()))?;
    registers.timers().arm_named(&DueMarker::of_row_deadline(pool.clone(), db, row), armed_by, Some(&payload)).await
}

/// Rebuilds the sweep invitations from the committed layouts and the durable fired index.
async fn arm_conversion_sweeps(
    registers: &Registers, pool: &Pool, db: Db, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, armed_by: &str,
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
    registers: &Registers, pool: &Pool, db: Db, armed: &[RowDeadlineTimer], armed_by: &str,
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

pub(crate) async fn reconcile_restored(
    registers: &Registers, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, db);
    let slots = index.all_slots(roots).await?;
    let armed = rtdb_fold_persisted::row_deadlines::armed_timers(&slots);
    reconcile_timers(registers, pool, db, &armed, armed_by).await?;
    let pending = rtdb_fold_persisted::row_deadlines::pending_timers(&slots);
    arm_conversion_sweeps(registers, pool, db, &index, roots, armed_by).await?;
    registers.fired_dues().reconcile(pool, db, &pending).await
}

pub(crate) async fn arm_fork(
    registers: &Registers, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, db);
    index.visit_armed(roots, |row| async move { arm(registers, pool, db, &row, armed_by).await }).await
}

pub(crate) async fn stage_move(
    registers: &Registers, from: &Pool, to: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let objects = registers.shared().objects();
    let source = RowDeadlineIndex::new(objects, &memory, from, db);
    let destination = RowDeadlineIndex::new(objects, &memory, to, db);
    destination.copy_from(&source, roots).await?;
    destination.visit_armed(roots, |row| async move { arm(registers, to, db, &row, armed_by).await }).await?;
    let mut pending = Vec::new();
    destination.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |fired| {
        pending.push(RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        });
        Ok(true)
    }).await?;
    arm_conversion_sweeps(registers, to, db, &destination, roots, armed_by).await?;
    registers.fired_dues().reconcile(to, db, &pending).await
}

pub(crate) async fn fire(registers: &Registers, logs: &PoolLog, marker: &DueMarker) -> Result<bool> {
    if marker.pool.as_str() != logs.scope.pool.name.as_str() { return Err(invalid("The deadline marker is outside this pool")); }
    let (db, event_id) = marker.row_deadline_subject().ok_or_else(|| invalid("Malformed row deadline marker"))?;
    let Some(payload) = registers.timers().marker_name(marker).await? else { return Ok(true); };
    let due: RowDeadlineTimer = serde_json::from_str(&payload).map_err(|error| invalid(error.to_string()))?;
    if due.event_id != event_id || due.at_micros < 0 || pacing_millis(due.at_micros) > marker.at {
        return Err(invalid("The row deadline payload does not match the marker"));
    }
    fire_timer(registers, logs, &marker.pool, db, DeadlineHolder::at(db), &due).await
}

/// Fires `row`, a deadline of `db`, against the database `holder` names, whose head holds its slot: `db` itself, or, for a
/// due armed by a shard of a database of shards, the database of the shard that owns the row now (SHARD-v2 R4). The due,
/// its invitation and its fired entry stay `db`'s whoever holds the slot. A slot the holder lacks after the row's place
/// moved to it is a fault ([`crate::errors::ROW_DEADLINE_SLOT_MISSING`]), never a quiet end (SHARD-v2 R12).
pub(crate) async fn fire_due(
    registers: &Registers, logs: &PoolLog, pool: &Pool, db: Db, holder: DeadlineHolder, row: &crate::due::RowDeadlineDue,
) -> Result<bool> {
    if pool.as_str() != logs.scope.pool.name.as_str() {
        return Err(invalid("The deadline pool does not match this pool log"));
    }
    let due = RowDeadlineTimer::from(row);
    if due.at_micros < 0 {
        return Err(invalid("The row deadline timestamp is negative"));
    }
    fire_timer(registers, logs, pool, db, holder, &due).await
}

async fn fire_timer(
    registers: &Registers, logs: &PoolLog, pool: &Pool, db: Db, holder: DeadlineHolder, due: &RowDeadlineTimer,
) -> Result<bool> {
    let event_id = due.event_id;
    // The head that holds the slot and its roots; the suspension, the fired entry and the invitation are `db`'s.
    let log = logs.database(holder.database.0);
    let named = logs.database(db.0);
    let controls = registers.control_records();
    let cell = Cell::new(log.db.cell.as_str());
    if controls.holds_incoming_dues(&cell, pool, db).await? { return Err(rtdb_log::log_error(Refusal::Busy)); }
    // Adoption stages invitations before it publishes the destination head.
    let mut observed = log.head().await.map_err(|error| {
        rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })
    })?;

    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, holder.database);
    let row = RowAddress { table: due.table.clone(), row_key: due.row_key.clone() };

    for _ in 0..8 {
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        if observed.pool != log.db.pool {
            let records = registers.control_records();
            let cell = Cell::new(log.db.cell.as_str());
            return Ok(records.read_route(&cell, db).await?.is_some_and(|route| route.value.pool.as_str() == observed.pool.name.as_str()));
        }
        if matches!(observed.value, Head::End { .. }) { return Ok(true); }
        registers.control_records().suspension_admission(&Cell::new(named.db.cell.as_str()), db).await?
            .require_unsuspended(&named.db)?;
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
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EARLY, "The witnessed lower bound has not reached the row deadline"));
        }
        let Some((next, _fired)) = index.stage_fire(roots, row.clone(), &due.role, event_id, now).await? else {
            // No slot of this event fires: re-armed, cancelled or already fired, or the row's deadlines ended with the
            // row (R12), all quiet ends. But where the row's place moved here after the deadline was armed, a row with no
            // slot at all is a slot the move failed to carry (SHARD-v1 V8): never enforced, so it is loud.
            if holder.moved && index.slots(roots, &row).await?.is_empty() {
                let error = Anomaly::from_code(crate::errors::ROW_DEADLINE_SLOT_MISSING, format!(
                    "The row deadline {} of {:?} fired at {}, whose database holds no slot of the row its place moved to it with",
                    due.role, row.row_key, holder.database,
                ));
                tracing::error!(code = %error.code, database = %db, holder = %holder.database, role = %due.role, event = %event_id,
                    "A row deadline's slot did not move with its row's place; the deadline is not enforced");
                return Err(error);
            }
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
pub(crate) async fn convert_reaction_due(
    registers: &Registers, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener, due: &RowDeadlineTimer,
) -> Result<bool> {
    use rtdb_history::row_deadline::REACTION_PURPOSE;
    use rtdb_typed::submit::reaction::{ReactionAddress, ReactionFiring};

    if due.role != REACTION_PURPOSE || !matches!(due.target, rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded) {
        return Ok(false);
    }
    let Some(firing) = ReactionFiring::new(due.table.clone(), &due.row_key, due.event_id) else { return Ok(false); };
    let (place, id) = ReactionAddress::parts(&due.row_key).ok_or_else(|| invalid("Invalid keyed reaction address"))?;
    let memory = &opener.settings().memory;
    let index = RowDeadlineIndex::new(registers.shared().objects(), memory, pool, db);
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
        let cell = Cell::new(log.db.cell.as_str());
        registers.control_records().suspension_admission(&cell, db).await?.require_unsuspended(&log.db)?;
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

pub(crate) async fn convert_reaction_firings(
    registers: &Registers, log: &DatabaseLog, pool: &Pool, db: Db, opener: &rtdb_writer::DatabaseOpener,
    enrollment: uuid::Uuid, generation: rtdb_value::coord::Version,
) -> Result<super::FireOutcome> {
    let observed = log.head().await.map_err(rtdb_log::log_error)?;
    if observed.pool != log.db.pool { return Ok(super::FireOutcome::Rerouted); }
    let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
        else { return Ok(super::FireOutcome::Superseded); };
    let index = RowDeadlineIndex::new(registers.shared().objects(), &opener.settings().memory, pool, db);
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

/// Whether `holder`'s head holds `due`'s event in its slot, armed or fired and pending (SHARD-v2 R73): which custodian of a
/// split reaction member place the due names, each custodian holding its own custody slot under the same address, and the
/// event lying in at most one of them. A head whose deadline roots are settling or moving is retried; one that has ended
/// or holds no deadline roots holds no event.
pub(crate) async fn holds_event(registers: &Registers, logs: &PoolLog, pool: &Pool, holder: Db, due: &RowDeadlineTimer) -> Result<bool> {
    let log = logs.database(holder.0);
    let observed = match log.head().await {
        Ok(observed) => observed,
        Err(Refusal::NotFound) => return Ok(false),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    if observed.pool != log.db.pool { return Err(rtdb_log::log_error(Refusal::Busy)); }
    let roots = match RowDeadlineHead::from_head(&observed) {
        Ok(RowDeadlineHead::Open(roots)) => roots,
        Err(Refusal::Busy) => return Err(rtdb_log::log_error(Refusal::Busy)),
        Ok(_) => return Ok(false),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, holder);
    let row = RowAddress { table: due.table.clone(), row_key: due.row_key.clone() };
    Ok(match index.slots(roots, &row).await?.get(&due.role) {
        Some(rtdb_history::row_deadline::Slot::Armed(armed)) => armed.event_id == due.event_id,
        Some(rtdb_history::row_deadline::Slot::FiredPending(fired)) => fired.armed.event_id == due.event_id,
        None => false,
    })
}


fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_PAYLOAD, message) }

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

    use bytes::Bytes;
    use logkeeper::{Condition, LogConfig, RegisterError, Objects, Tag};
    use logkeeper_contract::{BoxFuture, CellId, Ending, Lsn, Next, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use {
        rtdb_log::{deadline::RowDeadlineRoots, keeper::{LogTier, Placement}},
        rtdb_history::row_deadline::{Edit, Slots},
    };
    use rtdb_value::id::TableRef;
    use uuid::Uuid;

    use super::*;
    use crate::fired_dues::{FiredSelection, FiredTables};
    use crate::feed_keys::BirthFeedKeys;
    use rtdb_blob::{
        BlobMeta, CreateOutcome, ListContinuation, ListPage, NamespaceId, ObjectKey, ReadContext, ReplaceOutcome, StagePayload,
        Tag as BlobTag, UploadToken, error::Result as StoreResult,
    };

    struct FireStore {
        inner: logkeeper::MemoryRegisters,
        fail_publication: Arc<AtomicBool>,
        fail_adoption: Option<(PoolId, Arc<AtomicBool>)>,
    }

    type RegisterResult<T> = std::result::Result<T, RegisterError>;

    impl Objects for FireStore {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, RegisterResult<Option<(Bytes, Tag)>>> {
            self.inner.get(key)
        }
        fn put_if<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, RegisterResult<Tag>> {
            if (key.starts_with("head/") && self.fail_publication.load(Ordering::SeqCst))
                || self.fail_adoption.as_ref().is_some_and(|(destination, fail)| {
                    fail.load(Ordering::SeqCst) && rtdb_log::scoped_head::decode_head_record(&value)
                        .is_some_and(|record| record.db.pool == *destination)
                })
            {
                return Box::pin(async { Err(RegisterError::Ambiguous) });
            }
            self.inner.put_if(key, value, condition)
        }
    }

    #[test]
    fn a_cold_timer_owner_reads_the_fired_index_and_split_retires_the_remaining_armed_slot() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let db = Db(Uuid::from_u128(7));
        let fail_publication = Arc::new(AtomicBool::new(false));
        let fresh_owner = || {
            let registers = Registers::new(objects.clone());
            let raw = Arc::new(FireStore {
                inner: logkeeper::MemoryRegisters::new(),
                fail_publication: fail_publication.clone(),
                fail_adoption: None,
            });
            let tier = LogTier::new(
                keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
                Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
            ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
            let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
                .with_scoped_heads(tier.scoped_heads());
            (registers, log)
        };
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let timer = |role: &str, id| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros: 0, event_id: Uuid::from_u128(id),
        };
        let ready = timer("ready", 8);
        let armed = timer("armed", 9);
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &ready);
        let other_marker = DueMarker::of_row_deadline(pool.clone(), db, &armed);
        assert_ne!(marker.subject(), other_marker.subject());
        assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
        {
            let (registers, logs) = fresh_owner();
            let log = logs.database(db.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
            let mut slots = Slots::default();
            slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
            slots.edit(&armed.role, Edit::Set { at_micros: 0 }, || armed.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
            arm(&registers, &pool, db, &ready, "test").await.unwrap();
            arm(&registers, &pool, db, &armed, "test").await.unwrap();
            fail_publication.store(true, Ordering::SeqCst);
            assert!(fire(&registers, &logs, &marker).await.is_err());
            assert!(matches!(log.head().await.unwrap().value, Head::Cold(_)));
        }

        fail_publication.store(false, Ordering::SeqCst);
        let (registers, logs) = fresh_owner();
        let log = logs.database(db.0);
        assert!(fire(&registers, &logs, &marker).await.unwrap());
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut pending = Vec::new();
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { pending.push(row); Ok(true) }).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].slot.armed.event_id, ready.event_id);
        assert!(fire(&registers, &logs, &marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), head);

        log.seal_terminal_at(head.version, Next::End(Ending::Split {
            successors: vec![(logs.database(Uuid::from_u128(10)).db, [4; 32]), (logs.database(Uuid::from_u128(11)).db, [5; 32])],
            expected_end: Lsn(0),
        })).await.unwrap();
        let sealed = log.head().await.unwrap();
        assert!(fire(&registers, &logs, &other_marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), sealed);
        let RowDeadlineHead::Frozen { through, fired } = RowDeadlineHead::from_head(&sealed).unwrap() else { panic!("expected a terminal head"); };
        assert_eq!(through, Lsn(0));
        let mut frozen = Vec::new();
        index.visit_fired(fired, RowRange { table: None, start: b"", end: None }, None, |row| { frozen.push(row); Ok(true) }).await.unwrap();
        assert_eq!(frozen, pending);
        });
    }

    async fn fired_in(registers: &Registers, logs: &PoolLog, pool: &Pool, holder: Db) -> usize {
        let head = logs.database(holder.0).head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, holder);
        let mut fired = 0;
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |_| { fired += 1; Ok(true) }).await.unwrap();
        fired
    }

    #[test]
    fn a_deadline_a_shard_armed_fires_at_the_database_that_owns_its_row_and_only_once() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let registers = Registers::new(objects.clone());
        let raw = Arc::new(FireStore {
            inner: logkeeper::MemoryRegisters::new(),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: None,
        });
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
            .with_scoped_heads(tier.scoped_heads());

        // Home's due names shard 2 as its hint. Shard 2 and shard 3 each hold the row's slot, in their own databases.
        let (home, shard_two, shard_three) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(12)), Db(Uuid::from_u128(13)));
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let ready = RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Shard(rtdb_format::log_record::shard::ShardId(2)),
            table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(8),
        };
        for holder in [shard_two, shard_three] {
            let log = logs.database(holder.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, holder);
            let mut slots = Slots::default();
            slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
        }
        let due = crate::due::RowDeadlineDue::from(&ready);
        // The dedup key is (home, the deadline's identity): the hint is no part of it, so re-routing never fires twice.
        let unhinted = RowDeadlineTimer { target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded, ..ready.clone() };
        assert_eq!(DueMarker::of_row_deadline(pool.clone(), home, &ready), DueMarker::of_row_deadline(pool.clone(), home, &unhinted));

        // It fires at the database that holds the row now: shard 2's, and no other.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(shard_two), &due).await.unwrap());
        assert_eq!(fired_in(&registers, &logs, &pool, shard_two).await, 1);
        assert_eq!(fired_in(&registers, &logs, &pool, shard_three).await, 0);

        // The row's place moved to shard 3: the same due, resolved again, reaches shard 3, once however often it fires.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(shard_three), &due).await.unwrap());
        let head = logs.database(shard_three.0).head().await.unwrap();
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(shard_three), &due).await.unwrap());
        assert_eq!(logs.database(shard_three.0).head().await.unwrap(), head);
        assert_eq!(fired_in(&registers, &logs, &pool, shard_three).await, 1);
        assert_eq!(fired_in(&registers, &logs, &pool, shard_two).await, 1);
        });
    }

    #[test]
    fn a_deadline_whose_place_moved_to_a_database_without_its_slot_is_a_fault_and_never_a_quiet_end() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let registers = Registers::new(objects.clone());
        let raw = Arc::new(FireStore {
            inner: logkeeper::MemoryRegisters::new(),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: None,
        });
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
            .with_scoped_heads(tier.scoped_heads());

        // The row's place moved to shard 3 after shard 2 armed its deadline, and shard 3's database holds no slot of the row
        // (SHARD-v1 V8 broken): the deadline would never be enforced.
        let (home, shard_three) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(13)));
        logs.database(shard_three.0).create(Bytes::from_static(b"root")).await.unwrap();
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let ready = RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Shard(rtdb_format::log_record::shard::ShardId(2)),
            table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(8),
        };
        let due = crate::due::RowDeadlineDue::from(&ready);
        let moved = DeadlineHolder { database: shard_three, moved: true };
        let fault = fire_due(&registers, &logs, &pool, home, moved, &due).await.unwrap_err();
        assert_eq!(fault.code, crate::errors::ROW_DEADLINE_SLOT_MISSING, "a slot the move failed to carry is loud");
        assert_eq!(fired_in(&registers, &logs, &pool, shard_three).await, 0);

        // A row whose place did not move, and whose deadline ended with it (R12), is a quiet end: nothing to enforce.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(shard_three), &due).await.unwrap());

        // A slot of the row that holds another event is a re-arm, not a missing slot, even where the place moved.
        let other = RowDeadlineTimer { event_id: Uuid::from_u128(9), ..ready.clone() };
        let log = logs.database(shard_three.0);
        let head = log.head().await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, shard_three);
        let mut slots = Slots::default();
        slots.edit(&other.role, Edit::Set { at_micros: 0 }, || other.event_id).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        log.compare_row_deadline_roots(head, roots).await.unwrap();
        assert!(fire_due(&registers, &logs, &pool, home, moved, &due).await.unwrap());
        });
    }

    #[test]
    fn the_fired_index_check_reads_the_slot_at_the_database_of_the_shard_that_owns_the_place_now() {
        use crate::head_access::{DeadlineOwners, HeadAccess};

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl crate::PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }
        /// The placement owner of every row, as a split moves it.
        struct Owner(Arc<std::sync::Mutex<Option<Db>>>);
        #[async_trait::async_trait]
        impl DeadlineOwners for Owner {
            async fn deadline_holders(&self, _: Db, _: &rtdb_value::id::TableRef, _: &[u8]) -> Result<Option<crate::head_access::SlotHolders>> {
                Ok(self.0.lock().unwrap().map(|db| crate::head_access::SlotHolders::One(rtdb_format::log_record::shard::ShardId::HOME, db)))
            }
        }

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let registers = Registers::new(objects.clone());
        let raw = Arc::new(FireStore {
            inner: logkeeper::MemoryRegisters::new(),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: None,
        });
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
            .with_scoped_heads(tier.scoped_heads());

        // Home kept a fired copy when the first split moved the place to the receiver, whose slot is still armed.
        let (home, receiver) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(13)));
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let ready = RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(8),
        };
        for holder in [home, receiver] {
            let log = logs.database(holder.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, holder);
            let mut slots = Slots::default();
            slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
        }
        let due = crate::due::RowDeadlineDue::from(&ready);
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(home), &due).await.unwrap());

        let owner = Arc::new(std::sync::Mutex::new(None));
        let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
        heads.install_deadline_owners(Arc::new(Owner(Arc::clone(&owner))));
        assert!(heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap().is_empty());
        *owner.lock().unwrap() = Some(receiver);

        // The place is the receiver's now: the giver's stale fired copy is not read, and the receiver's armed slot keeps the
        // entry undecided, neither listed nor forgotten.
        assert!(heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap().is_empty());
        // The receiver's fire is a fired slot on a shard database: it stands, is verified and is listed once.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder { database: receiver, moved: true }, &due).await.unwrap());
        let listed = heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap();
        assert_eq!(listed.len(), 1, "the slot a shard database holds stands: the entry was kept, not forgotten");
        assert_eq!(listed[0].row.slot.armed.event_id, ready.event_id);

        // Were the giver the owner, its copy is the one read.
        *owner.lock().unwrap() = Some(home);
        assert_eq!(heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap().len(), 1);
        });
    }

    /// SHARD-v2 R73: a reaction custody address whose member place two shards own names both as custodians, each holding its
    /// own slot of the cursor under the one address. A due is verified at the custodian whose slot holds its event and listed
    /// once from it; the other custodian's slot, of another event, neither lists nor forgets it; a fire of the due fires at
    /// that custodian; a due whose event no custodian holds is a quiet end. GUESSED fixture: the two custodians' databases
    /// are bare logs whose deadline roots are staged by hand, as the test above stages them.
    #[test]
    fn a_split_reaction_place_s_due_is_verified_listed_and_fired_at_the_custodian_whose_slot_holds_its_event() {
        use crate::head_access::{DeadlineOwners, HeadAccess, SlotHolders};
        use rtdb_format::log_record::shard::ShardId;

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl crate::PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }
        /// The two custodians of the split member place.
        struct Custodians(SlotHolders);
        #[async_trait::async_trait]
        impl DeadlineOwners for Custodians {
            async fn deadline_holders(&self, _: Db, _: &rtdb_value::id::TableRef, _: &[u8]) -> Result<Option<SlotHolders>> { Ok(Some(self.0.clone())) }
        }

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
        let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let registers = Registers::new(objects.clone());
        let raw = Arc::new(FireStore {
            inner: logkeeper::MemoryRegisters::new(),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: None,
        });
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
            .with_scoped_heads(tier.scoped_heads());

        let (home, one, two) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(13)), Db(Uuid::from_u128(14)));
        let interest = Uuid::from_u128(0x7e);
        let address = rtdb_typed::submit::reaction::ReactionAddress::new(TableRef::new("app", "lasting"), b"split", interest).unwrap();
        let row = address.row().clone();
        let timer = |shard: u32, event: u128| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Shard(ShardId(shard)),
            table: row.table.clone(), row_key: row.row_key.clone(), role: rtdb_history::row_deadline::REACTION_PURPOSE.into(),
            at_micros: 0, event_id: Uuid::from_u128(event),
        };
        // Each custodian arms its own slot of the cursor, under its own event.
        let (at_one, at_two) = (timer(1, 21), timer(2, 22));
        for (holder, armed) in [(one, &at_one), (two, &at_two)] {
            let log = logs.database(holder.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, holder);
            let mut slots = Slots::default();
            slots.observe_reaction(1, || armed.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
        }
        assert!(holds_event(&registers, &logs, &pool, two, &at_two).await.unwrap(), "the event lies at its own custodian");
        assert!(!holds_event(&registers, &logs, &pool, one, &at_two).await.unwrap(), "and at no other");

        let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
        heads.install_deadline_owners(Arc::new(Custodians(SlotHolders::Custodians(vec![(ShardId(1), one), (ShardId(2), two)]))));
        // The second custodian's due fires at the second custodian, its invitation and fired entry staying home's.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(two), &crate::due::RowDeadlineDue::from(&at_two)).await.unwrap());
        let listed = heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap();
        assert_eq!(listed.len(), 1, "the due is listed once, from the custodian whose slot holds it fired");
        assert_eq!(listed[0].owner, ShardId(2));
        assert_eq!(listed[0].row.slot.armed.event_id, at_two.event_id);
        assert_eq!(listed[0].row.row, row);

        // The first custodian's fire lists its own due beside it: two slots of one cursor, each listed from its custodian.
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(one), &crate::due::RowDeadlineDue::from(&at_one)).await.unwrap());
        let mut events: Vec<_> = heads.fired_row_deadlines_of(pool.as_str(), home, 8).await.unwrap()
            .into_iter().map(|due| (due.owner, due.row.slot.armed.event_id)).collect();
        events.sort();
        assert_eq!(events, vec![(ShardId(1), at_one.event_id), (ShardId(2), at_two.event_id)]);

        // A due whose event no custodian holds is a quiet end at whichever custodian it is fired at.
        let ended = timer(1, 23);
        assert!(!holds_event(&registers, &logs, &pool, one, &ended).await.unwrap() && !holds_event(&registers, &logs, &pool, two, &ended).await.unwrap());
        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(one), &crate::due::RowDeadlineDue::from(&ended)).await.unwrap());
        });
    }

    /// SHARD-v2 R30: the paged fired-deadline read over two shard holders lists every slot once, in index order, across
    /// page boundaries and across a split between pages, and a caller refused a table sees none of its slots and tokens
    /// identical to those of a pool that holds none of them.
    #[test]
    fn paging_fired_deadlines_across_two_shard_holders_lists_each_slot_once_and_a_refused_table_shapes_no_token() {
        use crate::head_access::{DeadlineOwners, FiredDueGate, HeadAccess};

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl crate::PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }
        /// The placement owner of each row, as a split moves it.
        struct Owners(Arc<std::sync::Mutex<BTreeMap<Vec<u8>, Db>>>);
        #[async_trait::async_trait]
        impl DeadlineOwners for Owners {
            async fn deadline_holders(&self, _: Db, _: &rtdb_value::id::TableRef, row_key: &[u8]) -> Result<Option<crate::head_access::SlotHolders>> {
                Ok(self.0.lock().unwrap().get(row_key).copied()
                    .map(|db| crate::head_access::SlotHolders::One(rtdb_format::log_record::shard::ShardId::HOME, db)))
            }
        }
        /// A caller whose authority does not reach the table `ranges_b`.
        struct Refuses;
        #[async_trait::async_trait]
        impl FiredDueGate for Refuses {
            async fn admits(&mut self, due: &FiredDue) -> Result<bool> { Ok(due.timer.table.table != "ranges_b") }
        }

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let runs = det.block_on(async move {
            let mut runs = Vec::new();
            for with_refused_table in [false, true] {
                let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
                let pool = Pool::new("pool");
                let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
                let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
                let registers = Registers::new(objects.clone());
                let raw = Arc::new(FireStore {
                    inner: logkeeper::MemoryRegisters::new(),
                    fail_publication: Arc::new(AtomicBool::new(false)),
                    fail_adoption: None,
                });
                let tier = LogTier::new(
                    keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
                    Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                    keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
                ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
                let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
                    .with_scoped_heads(tier.scoped_heads());

                // Two shard holders under one home. Each row is `(table, key, event, holders of its slot)`: `e` is held by
                // both, the giver's copy and the receiver's carried one, as a split leaves them.
                let (home, shard_two, shard_three) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(12)), Db(Uuid::from_u128(13)));
                let mut rows: Vec<(&str, &str, u128, Vec<Db>)> = vec![
                    ("ranges_a", "a", 1, vec![shard_two]), ("ranges_a", "b", 2, vec![shard_three]),
                    ("ranges_c", "c", 3, vec![shard_two]), ("ranges_c", "d", 4, vec![shard_three]),
                    ("ranges_c", "e", 5, vec![shard_two, shard_three]), ("ranges_c", "f", 6, vec![shard_three]),
                ];
                if with_refused_table {
                    rows.push(("ranges_b", "s1", 7, vec![shard_two]));
                    rows.push(("ranges_b", "s2", 8, vec![shard_three]));
                }
                let timer = |table: &str, key: &str, event: u128| RowDeadlineTimer {
                    target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
                    table: TableRef::new("app", table), row_key: key.as_bytes().to_vec(), role: "ready".into(), at_micros: 0,
                    event_id: Uuid::from_u128(event),
                };
                for holder in [shard_two, shard_three] {
                    let log = logs.database(holder.0);
                    let created = log.create(Bytes::from_static(b"root")).await.unwrap();
                    let memory = MemoryBudget::new(1 << 20);
                    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, holder);
                    let mut staged = BTreeMap::new();
                    for (table, key, event, _) in rows.iter().filter(|row| row.3.contains(&holder)) {
                        let mut slots = Slots::default();
                        slots.edit("ready", Edit::Set { at_micros: 0 }, || Uuid::from_u128(*event)).unwrap();
                        staged.insert(RowAddress { table: TableRef::new("app", *table), row_key: key.as_bytes().to_vec() }, slots);
                    }
                    let roots = index.stage_rows(RowDeadlineRoots::default(), staged).await.unwrap();
                    log.compare_row_deadline_roots(created, roots).await.unwrap();
                }
                for (table, key, event, holders) in &rows {
                    let due = crate::due::RowDeadlineDue::from(&timer(table, key, *event));
                    for holder in holders {
                        assert!(fire_due(&registers, &logs, &pool, home, DeadlineHolder::at(*holder), &due).await.unwrap());
                    }
                }

                // The placement owner of each row: shard 2 holds a, c and e; shard 3 the rest.
                let owners = Arc::new(std::sync::Mutex::new(BTreeMap::from([
                    (b"a".to_vec(), shard_two), (b"b".to_vec(), shard_three), (b"c".to_vec(), shard_two),
                    (b"d".to_vec(), shard_three), (b"e".to_vec(), shard_two), (b"f".to_vec(), shard_three),
                    (b"s1".to_vec(), shard_two), (b"s2".to_vec(), shard_three),
                ])));
                let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
                heads.install_deadline_owners(Arc::new(Owners(Arc::clone(&owners))));

                let family = TableRef::new("app", "ranges_");
                let selection = FiredSelection { table: FiredTables::Prefix(&family), purpose: "ready", row_key_prefix: b"" };
                let (mut listed, mut tokens, mut resume, mut pages) = (Vec::new(), Vec::new(), None, 0);
                loop {
                    let page = heads.fired_row_deadlines(pool.as_str(), &selection, resume.as_ref(), 2, Refuses).await.unwrap();
                    listed.extend(page.dues.into_iter().map(|due| due.row.row.row_key));
                    tokens.push(page.resume.as_ref().map(|position| position.name().to_owned()));
                    pages += 1;
                    if pages == 1 {
                        // A split between pages moves e's place to shard 3, whose carried copy is read from then on.
                        owners.lock().unwrap().insert(b"e".to_vec(), shard_three);
                    }
                    match page.resume { Some(next) => resume = Some(next), None => break }
                }
                runs.push((listed, tokens));
            }
            runs
        });
        let expected: Vec<Vec<u8>> = [b"a", b"b", b"c", b"d", b"e", b"f"].iter().map(|key| key.to_vec()).collect();
        assert_eq!(runs[0].0, expected, "every slot once, in index order, across pages and a split between them");
        assert_eq!(runs[1].0, expected, "a caller refused ranges_b sees none of its slots");
        assert_eq!(runs[0].1, runs[1].1, "its tokens are those of a pool that holds no ranges_b slot");
    }

    #[test]
    fn a_pool_move_preserves_pending_dues_and_only_the_destination_fires_the_armed_event() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let effects = det.effects();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        det.block_on(async move {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
        use rtdb_store::register::Cell;
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_typed::submit::{Mutation, PutRow, Submit, Term};
        use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            databases::WriterDatabases,
            head_access::{HeadAccess, SealedChangesReader},
            lifecycle::{
                acts::LifecycleActs,
                node_heads::NodeHeads,
                pool_heads::PoolHeads,
                seats::{Seats, SeatsParts, ServingEnds},
            },
            name::DatabaseName,
            records::{LifecycleOutcome, Relocation, RouteClaim, RouteGeneration},
            residency::Residency,
        };

        struct MoveLogs(BTreeMap<Pool, PoolLog>);
        #[async_trait::async_trait]
        impl PoolLogs for MoveLogs {
            async fn of(&self, pool: &Pool) -> Result<PoolLog> { Ok(self.0[pool].clone()) }
        }
        struct TestDatabases {
            opener: rtdb_writer::DatabaseOpener,
            collection: Arc<crate::erasure_bridge::DomainCollection>,
            jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
        }
        impl TestDatabases {
            fn of(cell: &crate::test_support::hosted_cell::HostedCell) -> Self {
                Self { opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()) }
            }
        }
        #[async_trait::async_trait]
        impl WriterDatabases for TestDatabases {
            async fn writer_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
                self.opener.writer_database(db.uuid()).await
            }
            async fn reader_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
                self.opener.reader_database(db.uuid()).await
            }
            async fn newest_root(&self, db: rtdb_value::coord::DatabaseId) -> Result<Option<ColdImage>> {
                self.opener.newest_root(db.uuid()).await
            }
            fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
            fn collection(&self) -> &crate::erasure_bridge::DomainCollection { &self.collection }
            fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        }
        struct NoopEnds;
        #[async_trait::async_trait]
        impl ServingEnds for NoopEnds {
            async fn end(&self, _: Db) {}
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let (from, to) = (Pool::new("pool"), Pool::new("destination"));
        let cell_id = CellId::new("cell").unwrap();
        let db = Db(Uuid::from_u128(17));
        let scope = |pool: &Pool| Scope { cell: cell_id.clone(), pool: logkeeper_testkit::test_pool(pool.as_str()) };
        let fail_adoption = Arc::new(AtomicBool::new(true));
        let destination_pool = scope(&to).pool;
        let raw = Arc::new(FireStore {
            inner: logkeeper::MemoryRegisters::new(),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: Some((destination_pool, fail_adoption.clone())),
        });
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let open = |pool: &Pool| {
            let scope = scope(pool);
            let tier = LogTier::new(
                keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
                Placement::Static(keepers.members()), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
            ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
            let handle = tier.log().unwrap();
            let log = PoolLog::new(handle.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope).with_scoped_heads(tier.scoped_heads());
            (handle, log)
        };
        let (writer_log, from_log) = open(&from);
        let (_, to_log) = open(&to);
        let logs = Arc::new(MoveLogs(BTreeMap::from([(from.clone(), from_log.clone()), (to.clone(), to_log.clone())])));
        let databases: Arc<dyn WriterDatabases> = Arc::new(TestDatabases::of(&cell));
        let lifecycle = |pool: &Pool| {
            let residency = Arc::new(Residency::new(8, 4));
            let own = logs.0[pool].clone();
            let seats = Arc::new(Seats::new(SeatsParts {
                cell: Cell::new("cell"),
                pool: pool.clone(),
                node: rtdb_store::register::NodeId::new("node"),
                me: [1; 32],
                own: own.clone(),
                databases: Arc::clone(&databases),
                registers: registers.clone(),
                residency: Arc::clone(&residency),
                ends: Arc::new(NoopEnds),
            }));
            let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), own, logs.clone(), registers.control_records());
            let node_heads = Arc::new(NodeHeads::new(heads, seats, logs.clone(), Arc::clone(&monotonic)));
            let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), "node");
            Arc::new(LifecycleActs::new(
                Cell::new("cell"),
                pool.clone(),
                residency,
                registers.control_records(),
                reporter,
                node_heads,
                rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
            ))
        };
        let (source, destination) = (lifecycle(&from), lifecycle(&to));
        let (from_db, to_db) = (from_log.database(db.0), to_log.database(db.0));

        let cold = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &cold, None).await.unwrap();
        from_db.create(cold.root).await.unwrap();
        let writer = cell.logs().writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_value::place::row_key(b"home", b"seat");
        let row = RowAddress { table: table.table_ref(), row_key };
        writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
            within: None, retry_key: vec![9; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                    place_by: None,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
                        bound_debits: Default::default(),
                        id: b"seat".to_vec(),
                        place: b"home".to_vec(),
                        units: Default::default(),
                        valid_from: None,
                        valid_to: None,
                        expires: None,
                        columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                    },
                },
            ],
        }, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        let cold = writer.park_cold().await.unwrap();
        let parked = writer.seal_parked(cold).await.unwrap();
        drop(writer);

        let timer = |role: &str, at_micros, id| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
        };
        let ready = timer("ready", 0, 18);
        let armed = timer("armed", 20_000, 19);
        let mut slots = Slots::default();
        for timer in [&ready, &armed] {
            slots.edit(&timer.role, Edit::Set { at_micros: timer.at_micros }, || timer.event_id).unwrap();
            arm(&registers, &from, db, timer, "test").await.unwrap();
        }
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &from, db);
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        from_db.compare_row_deadline_roots(parked, roots).await.unwrap();
        let timers = registers.timers();
        let ready_marker = DueMarker::of_row_deadline(from.clone(), db, &ready);
        assert!(fire(&registers, &from_log, &ready_marker).await.unwrap());
        timers.clear(&ready_marker).await.unwrap();
        let head = from_db.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let mut earlier = Vec::new();
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { earlier.push(row); Ok(true) }).await.unwrap();
        assert_eq!(earlier.len(), 1);
        assert_eq!(earlier[0].slot.armed.event_id, ready.event_id);

        let orders = DatabaseName::parse("orders").unwrap();
        let records = registers.control_records();
        let cell_name = Cell::new("cell");
        let relocation = Relocation::Balance(Uuid::from_u128(31));
        records.bind_name(&cell_name, &from, orders.as_str(), db, RouteClaim::Claim).await.unwrap();
        records.reserve_route_move(&cell_name, &from, &to, db, RouteGeneration::FIRST, &relocation).await.unwrap();
        assert!(records.holds_incoming_dues(&cell_name, &to, db).await.unwrap());
        let after = crate::due::AfterErase {
            position: 1, owed: crate::due::OwedAfterErase::RouterRetirement,
            owner: crate::due::DueTarget::Unsharded, placed: 0, database: db.0,
        };
        let payload = serde_json::to_string(&after).unwrap();
        let follow_up = DueMarker::after_erase(from.clone(), db, &after);
        timers.arm_named(&follow_up, "test", Some(&payload)).await.unwrap();
        assert!(matches!(source.move_out(db, to.clone()).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
        assert!(destination.adopt(db, Some(&orders), from.clone()).await.is_err());
        assert_eq!(to_db.head().await.unwrap().pool, from_db.db.pool);
        assert_eq!(records.read_route(&cell_name, db).await.unwrap().unwrap().value.pool, from);
        let copied_follow_up = DueMarker::after_erase(to.clone(), db, &after);
        assert_eq!(timers.marker_name(&copied_follow_up).await.unwrap(), Some(payload));
        assert!(timers.armed(&follow_up).await.unwrap());
        assert_eq!(
            registers.fired_dues().of_database(&to, db, 8).await.unwrap().iter().map(|due| due.timer.event_id).collect::<Vec<_>>(),
            vec![ready.event_id], "the destination indexes the moved pending fire before it adopts the head",
        );
        let original = DueMarker::of_row_deadline(from.clone(), db, &armed);
        let staged = DueMarker::of_row_deadline(to.clone(), db, &armed);
        assert!(timers.due(&to, &staged.prefix(), pacing_millis(armed.at_micros), 8).await.unwrap().iter().any(|work| work.marker == staged));
        assert!(!timers.armed(&DueMarker::of_row_deadline(to.clone(), db, &ready)).await.unwrap());

        monotonic.sleep(Duration::from_millis(100)).await;
        assert!(fire(&registers, &from_log, &original).await.is_err());
        assert!(fire(&registers, &to_log, &staged).await.is_err());
        assert!(timers.armed(&original).await.unwrap());
        assert!(timers.armed(&staged).await.unwrap());

        fail_adoption.store(false, Ordering::SeqCst);
        assert!(matches!(destination.adopt(db, Some(&orders), from.clone()).await.unwrap(), LifecycleOutcome::Moved { .. }));
        let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new("cell"));
        assert!(heads.fired_row_deadlines_of(from.as_str(), db, 8).await.unwrap().is_empty());
        assert!(heads.fired_row_deadlines_of(to.as_str(), db, 8).await.unwrap().is_empty());
        assert_eq!(registers.fired_dues().of_database(&from, db, 8).await.unwrap().len(), 1);
        assert_eq!(registers.fired_dues().of_database(&to, db, 8).await.unwrap().len(), 1);
        assert!(records.publish_route_move(&cell_name, &from, db, &relocation).await.unwrap());
        assert!(!records.holds_incoming_dues(&cell_name, &to, db).await.unwrap());
        let copied = timers.markers_of(&to, &db.to_string()).await.unwrap().into_iter()
            .filter(|marker| matches!(marker.kind, crate::due_queue::DueKind::AfterErase))
            .collect::<Vec<_>>();
        assert_eq!(copied, [copied_follow_up]);
        let reader = SealedChangesReader::new(to.clone(), cell.storage().clone());
        let pending = || heads.pending_row_dues(&reader, to.as_str(), db.0,
            crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), None, 4);
        let pending_before = pending().await.ok().expect("expected the adopted database's Exact pending page");
        assert!(!pending_before.terminal);
        assert!(pending_before.seal.is_some());
        assert_eq!(pending_before.rows.into_iter().map(|due| due.row).collect::<Vec<_>>(), earlier);
        assert_eq!(heads.fired_row_deadlines_of(to.as_str(), db, 8).await.unwrap().iter().map(|due| due.row.clone()).collect::<Vec<_>>(), earlier);
        assert!(heads.fired_row_deadlines_of(from.as_str(), db, 8).await.unwrap().is_empty(), "the pool it left can no longer claim it");
        assert!(registers.fired_dues().of_database(&from, db, 8).await.unwrap().is_empty(), "and forgets it");

        let (old_fire, new_fire) = tokio::join!(fire(&registers, &from_log, &original), fire(&registers, &to_log, &staged));
        assert!(old_fire.unwrap());
        assert!(new_fire.unwrap());
        for _ in 0..2 {
            source.mark_moved(db, Some(&orders), to.clone()).await.unwrap();
        }
        records.release_route_move(&cell_name, &from, db, &relocation).await.unwrap();
        timers.clear(&staged).await.unwrap();
        assert!(!timers.armed(&original).await.unwrap());
        assert!(!timers.armed(&follow_up).await.unwrap());
        assert!(!timers.armed(&staged).await.unwrap());
        let fired_head = to_db.head().await.unwrap();
        destination.adopt(db, Some(&orders), from.clone()).await.unwrap();
        assert!(fire(&registers, &to_log, &staged).await.unwrap());
        assert_eq!(to_db.head().await.unwrap(), fired_head);
        let after = pending().await.ok().expect("expected both pending dues");
        assert_eq!(after.rows.len(), 2);
        assert_eq!(after.rows[0].row, earlier[0]);
        assert_eq!(after.rows[1].row.slot.armed.event_id, armed.event_id);
        assert_eq!(after.rows[1].row.slot.armed.at_micros, armed.at_micros);
        assert!(after.rows[1].row.slot.fired_at_micros >= armed.at_micros);

        let annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
        assert!(matches!(
            crate::pool_feed::classify_head(&fired_head.value, &annex, &crate::standing::Standing::default(), None),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == annex.row_deadlines.fired
        ));
        });
    }

    #[tokio::test]
    async fn a_due_row_deadline_does_not_advance_a_suspended_parked_head() {
        use crate::records::{ScopeRef, Suspension, SuspensionRecord};
        use rtdb_value::coord::TerminalCut;

        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let db = Db(Uuid::from_u128(17));
        let registers = Registers::in_memory();
        let raw = Arc::new(logkeeper::MemoryRegisters::new());
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
            .with_scoped_heads(tier.scoped_heads());
        let log = logs.database(db.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let ready = RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(18),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut slots = Slots::default();
        slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        let parked = log.compare_row_deadline_roots(created, roots).await.unwrap();
        arm(&registers, &pool, db, &ready, "test").await.unwrap();
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &ready);

        let cell = Cell::new(cell_id.as_str());
        let suspended = SuspensionRecord::Suspended {
            suspension: Suspension {
                scope: ScopeRef { database_id: db, writer_epoch: parked.version.0 },
                retry_key: vec![9; 16],
                fence: TerminalCut { position: 0, time_micros: None },
                fence_head_version: parked.version.0,
                frame_digest: None,
                sealed: None,
            },
            verified_through: 0,
            non_erase_at: None,
            retired_through: 0,
        };
        registers.control_records().put_suspension(&cell, db, None, &suspended).await.unwrap();

        let refused = fire(&registers, &logs, &marker).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
        assert_eq!(log.head().await.unwrap(), parked);
    }

    #[test]
    fn a_due_row_deadline_is_deferred_while_suspended_reported_by_pending_row_dues_and_fires_once_after_resume() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let effects = det.effects();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        det.block_on(async move {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
        use crate::records::{Resume, ScopeRef, Suspension, SuspensionRecord};
        use rtdb_value::coord::TerminalCut;
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_typed::submit::{Mutation, PutRow, Submit, Term};
        use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            head_access::{HeadAccess, SealedChangesReader},
        };

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }

        let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let pool = Pool::new("pool");
        let cell_id = CellId::new("cell").unwrap();
        let scope = Scope { cell: cell_id.clone(), pool: logkeeper_testkit::test_pool(pool.as_str()) };
        let raw = Arc::new(logkeeper::MemoryRegisters::new());
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let writer_log = tier.log().unwrap();
        let pool_log = PoolLog::new(writer_log.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
            .with_scoped_heads(tier.scoped_heads());
        let logs = Arc::new(SinglePool(pool_log.clone()));
        let _ = wall;
        let db = Db(Uuid::from_u128(27));
        let log = pool_log.database(db.0);

        let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
        log.create(birth.root).await.unwrap();
        let writer = cell.logs().writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_value::place::row_key(b"home", b"seat");
        let row = RowAddress { table: table.table_ref(), row_key };
        writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
            within: None, retry_key: vec![9; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                    place_by: None,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
                        bound_debits: Default::default(),
                        id: b"seat".to_vec(),
                        place: b"home".to_vec(),
                        units: Default::default(),
                        valid_from: None,
                        valid_to: None,
                        expires: None,
                        columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                    },
                },
            ],
        }, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        let cold = writer.park_cold().await.unwrap();
        let parked = writer.seal_parked(cold).await.unwrap();
        drop(writer);

        let timer = |role: &str, at_micros, id| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
        };
        let earlier_fired = timer("earlier", 0, 28);
        let due_during = timer("due_during", 20_000, 29);
        let future_after = timer("future_after", 500_000_000, 30);
        let mut slots = Slots::default();
        for item in [&earlier_fired, &due_during, &future_after] {
            slots.edit(&item.role, Edit::Set { at_micros: item.at_micros }, || item.event_id).unwrap();
            arm(&registers, &pool, db, item, "test").await.unwrap();
        }
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &pool, db);
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        log.compare_row_deadline_roots(parked, roots).await.unwrap();
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &earlier_fired)).await.unwrap());
        let suspended_head = log.head().await.unwrap();

        let cell_name = Cell::new(cell_id.as_str());
        let suspension = Suspension {
            scope: ScopeRef { database_id: db, writer_epoch: suspended_head.version.0 },
            retry_key: vec![9; 16],
            fence: TerminalCut { position: suspended_head.value.recorded().0, time_micros: Some(100) },
            fence_head_version: suspended_head.version.0,
            frame_digest: None,
            sealed: None,
        };
        let suspended = SuspensionRecord::Suspending {
            scope: suspension.scope, retry_key: suspension.retry_key.clone(), retired_through: 0,
        }.suspended(suspension.clone()).unwrap();
        registers.control_records().put_suspension(&cell_name, db, None, &suspended).await.unwrap();

        let due_marker = DueMarker::of_row_deadline(pool.clone(), db, &due_during);
        monotonic.sleep(Duration::from_millis(50)).await;
        assert_eq!(fire(&registers, &pool_log, &due_marker).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
        assert_eq!(log.head().await.unwrap(), suspended_head);

        let heads = HeadAccess::new(registers.clone(), logs, None, cell_name.clone());
        let reader = SealedChangesReader::new(pool.clone(), cell.storage().clone());
        let selection = RowRange { table: None, start: b"", end: None };
        let while_suspended = heads.pending_row_dues(&reader, pool.as_str(), db.0, crate::head_access::PendingScope::of_rows(selection), None, 4)
            .await.ok().expect("pending_row_dues succeeds while suspended");
        assert!(!while_suspended.terminal);
        assert!(while_suspended.seal.is_some());
        assert_eq!(
            while_suspended.rows.iter().map(|due| (due.row.slot.armed.event_id, due.row.slot.armed.at_micros)).collect::<Vec<_>>(),
            vec![(earlier_fired.event_id, 0), (due_during.event_id, 20_000)],
        );
        let page_one = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), None, 1)
            .await.ok().expect("first suspended page");
        assert_eq!(page_one.rows.len(), 1);
        assert_eq!(page_one.rows[0].row.slot.armed.event_id, earlier_fired.event_id);
        let page_two = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), page_one.resume.map(Into::into), 1)
            .await.ok().expect("second suspended page");
        assert_eq!(page_two.rows.len(), 1);
        assert_eq!(page_two.rows[0].row.slot.armed.event_id, due_during.event_id);
        assert_eq!(page_two.rows[0].row.slot.armed.at_micros, 20_000);
        assert!(page_two.resume.is_none());
        assert_eq!(log.head().await.unwrap(), suspended_head);

        // SHARD-v2 R78 (written unrun): a watermark resumes after the last listed due at any cut, the same page a continuation
        // gives; the one owner of a database of one shard is home, whose scope lists what the unscoped read lists, and no other
        // owner lists any; a database of one shard places every row at coordinate 0.
        {
            use crate::head_access::{PendingResume, PendingScope};
            use rtdb_format::log_record::shard::ShardId;
            let everything = || RowRange { table: None, start: b"", end: None };
            let watermark = page_one.watermark.clone().expect("a page that lists a due carries its watermark");
            assert_eq!(watermark.after, page_one.rows[0].row.key());
            let resumed = heads.pending_row_dues(&reader, pool.as_str(), db.0, PendingScope::of_rows(everything()),
                Some(PendingResume::Watermark(watermark)), 1).await.ok().expect("a watermark resumes");
            assert_eq!(resumed.rows, page_two.rows);
            let at = |owner, hashes| PendingScope { owner, hashes, ..PendingScope::of_rows(everything()) };
            let home = heads.pending_row_dues(&reader, pool.as_str(), db.0, at(Some(ShardId::HOME), None), None, 4)
                .await.ok().expect("home's scope");
            assert_eq!(home.rows, while_suspended.rows);
            let other = heads.pending_row_dues(&reader, pool.as_str(), db.0, at(Some(ShardId(7)), None), None, 4)
                .await.ok().expect("another owner's scope");
            assert!(other.rows.is_empty() && other.resume.is_none() && other.watermark.is_none());
            let window = |start, end| rtdb_value::cell::KeyHashRange::new(start, end);
            let low = heads.pending_row_dues(&reader, pool.as_str(), db.0, at(None, window(0, 1)), None, 4)
                .await.ok().expect("the window of coordinate 0");
            assert_eq!(low.rows, while_suspended.rows);
            let high = heads.pending_row_dues(&reader, pool.as_str(), db.0, at(None, window(1, 1 << 32)), None, 4)
                .await.ok().expect("a window above coordinate 0");
            assert!(high.rows.is_empty() && high.watermark.is_none());
        }

        let current = registers.control_records().suspension(&cell_name, db).await.unwrap().unwrap();
        let resumed = current.value.resuming(Resume {
            suspension, retry_key: vec![8; 16], resumed: TerminalCut { position: suspended_head.value.recorded().0, time_micros: Some(100) }, sealed: None,
        }, suspended_head.version.0).unwrap().resumed(suspended_head.version.0 + 1).unwrap();
        registers.control_records().put_suspension(&cell_name, db, Some(&current.tag), &resumed).await.unwrap();

        assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
        registers.timers().clear(&due_marker).await.unwrap();
        let fired_head = log.head().await.unwrap();
        assert!(fired_head.version > suspended_head.version);

        assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), fired_head);

        let after_resume = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            crate::head_access::PendingScope::of_rows(selection), None, 4)
            .await.ok().expect("pending_row_dues after resume");
        assert_eq!(after_resume.rows.len(), 2);
        assert_eq!(after_resume.rows[0].row.slot.armed.event_id, earlier_fired.event_id);
        assert_eq!(after_resume.rows[1].row.slot.armed.event_id, due_during.event_id);
        assert_eq!(after_resume.rows[1].row.slot.armed.at_micros, 20_000);
        assert!(after_resume.rows[1].row.slot.fired_at_micros >= 20_000);

        let before_annex = rtdb_log::head_annex::HeadAnnex::decode(&suspended_head.annex).unwrap();
        let after_annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
        assert_ne!(before_annex.row_deadlines.fired, after_annex.row_deadlines.fired);
        assert!(matches!(
            crate::pool_feed::classify_head(&fired_head.value, &after_annex, &crate::standing::Standing::default(), before_annex.row_deadlines.fired),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == after_annex.row_deadlines.fired
        ));
        });
    }

    #[test]
    fn in_place_restore_reconciles_due_timers_refires_with_new_event_id_and_reports_discontinuity() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let effects = det.effects();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        det.block_on(async move {
        use std::sync::atomic::AtomicI64;
        use rtdb_fold_persisted::{
            meta::DEFAULT_HISTORY_WINDOW,
            durable_roots::{ColdImage, put_birth_root},
        };
        use rtdb_history::row_deadline::{Armed, Slot, restored_deadline_event_id};
        use crate::test_support::hosted_cell::HostedCell;
        use rtdb_typed::submit::{self as adapter, Evidence, Key, Mutation, PutRow, Submit, Term};
        use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            head_access::{HeadAccess, PendingRowDuesError, SealedChangesReader},
            lifecycle::restore_points::RestoreMark,
            due_runner::CellDueReporter,
        };

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }

        let now = Arc::new(AtomicI64::new(10_000));
        let clock = {
            let now = Arc::clone(&now);
            Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
        };
        let cell = HostedCell::new(clock);
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let pool = Pool::new("pool");
        let cell_id = CellId::new("cell").unwrap();
        let scope = Scope { cell: cell_id.clone(), pool: logkeeper_testkit::test_pool(pool.as_str()) };
        let raw = Arc::new(logkeeper::MemoryRegisters::new());
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let writer_log = tier.log().unwrap();
        let pool_log = PoolLog::new(writer_log.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
            .with_scoped_heads(tier.scoped_heads());
        let logs = Arc::new(SinglePool(pool_log.clone()));
        let _ = wall;
        let db = Db(Uuid::from_u128(41));
        let log = pool_log.database(db.0);

        let storage = cell.storage().reattached(|ports| {
            ports.due_reporter = Some(CellDueReporter::new(registers.clone(), pool.clone(), "test"));
            ports.row_deadline_store = Some(registers.shared().objects().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        });
        let writer_logs = cell.logs().with_storage(storage.clone());

        let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
        log.create(birth.root).await.unwrap();
        let writer = writer_logs.writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_value::place::row_key(b"home", b"seat");
        let key = Key { table: table.table_ref(), bytes: Bytes::from(row_key.clone()) };
        let row = RowAddress { table: table.table_ref(), row_key };
        let edit_op = |role: &str, edit: Edit<i64>| Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: key.clone(), role: role.into() },
            edit,
        });

        // Batch 1 at cap (10 ms): arm keep (900 ms) and fire_above (20 ms).
        monotonic.sleep(Duration::from_millis(10)).await;
        let (r1, _) = writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
            within: None, retry_key: vec![1; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                    place_by: None,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
                        bound_debits: Default::default(),
                        id: b"seat".to_vec(),
                        place: b"home".to_vec(),
                        units: Default::default(),
                        valid_from: None,
                        valid_to: None,
                        expires: None,
                        columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                    },
                },
                edit_op("keep", Edit::Set { at_micros: 900_000 }),
                edit_op("fire_above", Edit::Set { at_micros: 20_000 }),
            ],
        }, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        let Some(Evidence::Applied { row_deadlines: cap_receipts, .. }) = &r1.adapter else { panic!("expected applied receipt"); };
        let keep_id = cap_receipts[0].armed.unwrap().event_id;
        let fire_above_id = cap_receipts[1].armed.unwrap().event_id;

        // Batch 2 above cap (50 ms): cancel keep, arm armed_above (30 ms) and stale_above (800 ms), then park.
        now.store(50_000, Ordering::SeqCst);
        monotonic.sleep(Duration::from_millis(40)).await;
        let (r2, _) = writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
            within: None, retry_key: vec![2; 16], guards: vec![], alternative: None,
            ops: vec![
                edit_op("keep", Edit::Cancel { event_id: keep_id }),
                edit_op("armed_above", Edit::Set { at_micros: 30_000 }),
                edit_op("stale_above", Edit::Set { at_micros: 800_000 }),
            ],
        }, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
        let Some(Evidence::Applied { row_deadlines: above_receipts, .. }) = &r2.adapter else { panic!("expected applied receipt"); };
        let armed_above_id = above_receipts[1].armed.unwrap().event_id;
        let cold = writer.park_cold().await.unwrap();
        writer.seal_parked(cold).await.unwrap();
        drop(writer);

        // Fire both fire_above and armed_above while parked at 50 ms (> cap 10 ms).
        let timer = |role: &str, at_micros, event_id| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id,
        };
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("fire_above", 20_000, fire_above_id))).await.unwrap());
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("armed_above", 30_000, armed_above_id))).await.unwrap());

        let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new(cell_id.as_str()));
        let reader = SealedChangesReader::new(pool.clone(), storage.clone());
        let selection = || crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None });
        let pre_restore_page = heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), None, 1)
            .await.ok().expect("pre-restore pending_row_dues page 1");
        assert!(pre_restore_page.last_restore.is_none());
        let pre_restore_cursor = pre_restore_page.resume.expect("page 1 leaves a continuation cursor");

        // Cold in-place restore back to Batch 1 at 60 ms, then reconcile external due registers (d).
        now.store(60_000, Ordering::SeqCst);
        monotonic.sleep(Duration::from_millis(10)).await;
        let parked_before_restore = log.head().await.unwrap();
        let restorer = storage.reader_database(db.0).await.unwrap();
        let (restored_head, _) = restorer.restore_cold(&log, r1.system_time, parked_before_restore.version).await.unwrap();
        let restore_at = restored_head.value.recorded().0;
        let RowDeadlineHead::Open(restored_roots) = log.read_row_deadline_head(&restored_head).await.unwrap()
            else { panic!("expected open head after cold restore"); };
        reconcile_restored(&registers, &pool, db, restored_roots, "test").await.unwrap();

        let expected_rekeyed = restored_deadline_event_id(fire_above_id, restore_at, r1.basis.position());
        assert_ne!(expected_rekeyed, fire_above_id);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &pool, db);
        let restored_slots = index.slots(restored_roots, &row).await.unwrap();
        assert_eq!(restored_roots.fired, None);
        assert_eq!(restored_slots.get("armed_above"), None);
        assert_eq!(restored_slots.get("stale_above"), None);
        assert_eq!(restored_slots.get("keep"), Some(Slot::Armed(Armed { at_micros: 900_000, event_id: keep_id })));
        assert_eq!(restored_slots.get("fire_above"), Some(Slot::Armed(Armed { at_micros: 20_000, event_id: expected_rekeyed })));

        // (d) Cell due registers outside the fold contain ONLY the restored armed timers (no stale_above, no old fire_above_id).
        let mut due_ids = Vec::new();
        for (marker, _) in registers.timers().row_deadline_markers_of(&pool, db).await.unwrap() {
            assert_eq!(marker.kind, crate::due_queue::DueKind::RowDeadline);
            let payload = registers.timers().marker_name(&marker).await.unwrap().expect("row deadline payload");
            let row_timer: RowDeadlineTimer = serde_json::from_str(&payload).unwrap();
            due_ids.push((row_timer.role, row_timer.at_micros, row_timer.event_id));
        }
        due_ids.sort();
        assert_eq!(due_ids, vec![
            ("fire_above".to_owned(), 20_000, expected_rekeyed),
            ("keep".to_owned(), 900_000, keep_id),
        ]);

        // (c) Pre-restore pending_row_dues continuation receives Restored discontinuity.
        let expected_mark = RestoreMark {
            cap: r1.basis.version(), at: rtdb_value::coord::Version(restore_at), cap_time_micros: Some(r1.system_time.0),
        };
        assert!(matches!(
            heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), Some(pre_restore_cursor.into()), 4).await,
            Err(PendingRowDuesError::Restored(mark)) if mark == expected_mark
        ));

        // Fire the restored fire_above deadline -> publishes NEW event_id and no stale FiredPending survives.
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("fire_above", 20_000, expected_rekeyed))).await.unwrap());
        let post_restore = heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), None, 4)
            .await.ok().expect("post-restore pending_row_dues succeeds");
        assert_eq!(post_restore.last_restore, Some(expected_mark));
        assert_eq!(post_restore.rows.len(), 1);
        assert_eq!(post_restore.rows[0].row.role, "fire_above");
        assert_eq!(post_restore.rows[0].row.slot.armed.event_id, expected_rekeyed);
        assert_ne!(post_restore.rows[0].row.slot.armed.event_id, fire_above_id);

        let refired_head = log.head().await.unwrap();
        let refired_annex = rtdb_log::head_annex::HeadAnnex::decode(&refired_head.annex).unwrap();
        assert!(matches!(
            crate::pool_feed::classify_head(&refired_head.value, &refired_annex, &crate::standing::Standing::default(), None),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == refired_annex.row_deadlines.fired
        ));
        });
    }

    /// A provider leaf that records every prefix it lists.
    struct Listings {
        inner: Arc<dyn rtdb_blob::BlobStore>,
        listed: Arc<std::sync::Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl rtdb_blob::BlobStore for Listings {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> StoreResult<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &BlobTag, bytes: Bytes) -> StoreResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &BlobTag) -> StoreResult<bool> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> StoreResult<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<Option<(Bytes, BlobTag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(
            &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
        ) -> StoreResult<ListPage> {
            self.listed.lock().unwrap().push(prefix.map(ToString::to_string).unwrap_or_default());
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> StoreResult<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> StoreResult<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> StoreResult<()> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> StoreResult<Option<BlobMeta>> { self.inner.completed(token).await }
    }

    #[tokio::test]
    async fn the_pool_lists_fired_unclaimed_deadlines_by_table_purpose_and_prefix_until_claimed_or_rearmed() {
        use crate::due::DueReporter;
        use crate::fired_dues::{FiredDue, FiredSelection, FiredTables};
        use crate::head_access::HeadAccess;
        use rtdb_log::deadline::RowDeadlineHead;

        struct SinglePool(PoolLog);
        #[async_trait::async_trait]
        impl crate::PoolLogs for SinglePool {
            async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }

        let listed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("ns-fired")
            .open_decorated(&rtdb_blob::StorageRoot::root(), |inner| Arc::new(Listings { inner, listed: Arc::clone(&listed) }))
            .unwrap();
        let registers = Registers::new(opened.registers);
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool(pool.as_str()));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let raw = Arc::new(logkeeper::MemoryRegisters::new());
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
            .with_scoped_heads(tier.scoped_heads());
        let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
        let db = Db(Uuid::from_u128(7));
        let log = logs.database(db.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();

        let table = TableRef::new("app", "ranges");
        let timer = |row_key: &[u8], role: &str, id| RowDeadlineTimer {
            target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
            table: table.clone(), row_key: row_key.to_vec(), role: role.into(), at_micros: 0, event_id: Uuid::from_u128(id),
        };
        let fired = [
            timer(b"range/a", "owner", 1), timer(b"range/b", "owner", 2), timer(b"range/c", "owner", 3),
            timer(b"other/d", "owner", 4), timer(b"range/e", "lease", 5),
        ];
        let armed = timer(b"range/f", "owner", 6);
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let row_of = |timer: &RowDeadlineTimer| RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
        let mut rows = BTreeMap::new();
        for timer in fired.iter().chain([&armed]) {
            let mut slots = Slots::default();
            slots.edit(&timer.role, Edit::Set { at_micros: 0 }, || timer.event_id).unwrap();
            rows.insert(row_of(timer), slots);
            arm(&registers, &pool, db, timer, "test").await.unwrap();
        }
        let roots = index.stage_rows(RowDeadlineRoots::default(), rows).await.unwrap();
        log.compare_row_deadline_roots(created, roots).await.unwrap();
        for timer in &fired {
            assert!(fire(&registers, &logs, &DueMarker::of_row_deadline(pool.clone(), db, timer)).await.unwrap());
        }
        // A fire recorded before its head CAS, which has not landed: the slot still holds the event armed.
        let in_flight = FiredDue { db, timer: armed.clone() };
        registers.fired_dues().record(&pool, &in_flight).await.unwrap();

        struct AdmitAll;
        #[async_trait::async_trait]
        impl crate::head_access::FiredDueGate for AdmitAll {
            async fn admits(&mut self, _: &FiredDue) -> Result<bool> { Ok(true) }
        }
        let page_all = async |table: FiredTables<'_>, purpose: &str, prefix: &[u8], limit: usize| {
            let mut keys = Vec::new();
            let mut resume = None;
            loop {
                let selection = FiredSelection { table, purpose, row_key_prefix: prefix };
                let page = heads.fired_row_deadlines(pool.as_str(), &selection, resume.as_ref(), limit, AdmitAll)
                    .await.unwrap();
                assert!(page.dues.len() <= limit);
                keys.extend(page.dues.into_iter().map(|due| due.row.row.row_key));
                match page.resume { Some(next) => resume = Some(next), None => return keys }
            }
        };

        listed.lock().unwrap().clear();
        assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"range/", 1).await, vec![b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()],
            "pages of one cover every fired, unclaimed deadline of the selection once, in row-key order, and never the armed one");
        assert!(listed.lock().unwrap().iter().all(|prefix| prefix.contains("/row-due-fired/row/")),
            "a page lists only its selection's part of the fired index, never the due queue or another database: {:?}", listed.lock().unwrap());
        assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"", 64).await,
            vec![b"other/d".to_vec(), b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()]);
        assert_eq!(page_all(FiredTables::Exact(&table), "lease", b"", 64).await, vec![b"range/e".to_vec()]);
        listed.lock().unwrap().clear();
        let family = TableRef::new("app", "range");
        assert_eq!(page_all(FiredTables::Prefix(&family), "owner", b"range/", 1).await,
            vec![b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()]);
        assert!(listed.lock().unwrap().iter().all(|prefix| prefix.contains("/row-due-fired/family/owner/app/")));
        assert!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&in_flight),
            "an entry whose fire may still land is kept");

        // A claim (a cancel) whose writer never forgot its entry: a reader finds it spurious and forgets it.
        // A re-arm whose writer told the pool: the entry is gone before any reader looks.
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head") };
        let (claimed, rearmed) = (&fired[0], &fired[1]);
        let mut claim = index.slots(roots, &row_of(claimed)).await.unwrap();
        claim.edit("owner", Edit::Cancel { event_id: claimed.event_id }, || unreachable!()).unwrap();
        let mut rearm = index.slots(roots, &row_of(rearmed)).await.unwrap();
        rearm.edit("owner", Edit::Set { at_micros: 90_000_000_000 }, || Uuid::from_u128(20)).unwrap();
        let (next, ended) = index.stage_rows_ending(
            roots, BTreeMap::from([(row_of(claimed), claim), (row_of(rearmed), rearm)]),
            rtdb_fold_persisted::row_deadlines::DeadlineTransition::Transaction,
        ).await.unwrap();
        assert_eq!(ended.len(), 2);
        log.compare_row_deadline_roots(head, next).await.unwrap();
        let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), "test");
        reporter.row_deadlines_ended(db.0, &[crate::due::RowDeadlineDue::from(rearmed)]).await.unwrap();
        let indexed = |due: &RowDeadlineTimer| FiredDue { db, timer: due.clone() };
        assert!(!registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed(rearmed)));
        assert!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed(claimed)));

        assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"range/", 64).await, vec![b"range/c".to_vec()]);
        assert!(!registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed(claimed)),
            "the claimed entry a reader verified is forgotten");
        assert_eq!(
            heads.fired_row_deadlines_of(pool.as_str(), db, 16).await.unwrap().iter().map(|due| due.row.slot.armed.event_id).collect::<Vec<_>>(),
            vec![fired[2].event_id, fired[3].event_id, fired[4].event_id],
            "the pool watch reads the same index by database",
        );
    }
}
