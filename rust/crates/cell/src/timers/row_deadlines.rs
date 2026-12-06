use logkeeper_contract::{Head, Refusal, WriteError};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::row_deadlines::{RowAddress, RowDeadlineIndex};
use rtdb_log::{PoolLog, WitnessSource, deadline::RowDeadlineHead, head_feed::RowDueNotice, signed_time::KeeperWitness};
use rtdb_store::directory::{Db, Pool, obligations::RowDeadlineTimer};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::registers::{Registers, due::DueMarker};

pub(super) async fn arm(registers: &Registers, pool: &Pool, db: Db, row: &RowDeadlineTimer, armed_by: &str) -> Result<()> {
    let payload = serde_json::to_string(row).map_err(|error| invalid(error.to_string()))?;
    registers.timers().arm_named(&DueMarker::of_row_deadline(pool.clone(), db, row), armed_by, Some(&payload)).await
}

pub(super) async fn fire(registers: &Registers, logs: &PoolLog, marker: &DueMarker) -> Result<bool> {
    if marker.pool.as_str() != logs.scope.pool.as_str() { return Err(invalid("The deadline marker is outside this pool")); }
    let (db, event_id) = marker.row_deadline_subject().ok_or_else(|| invalid("Malformed row deadline marker"))?;
    let Some(payload) = registers.timers().marker_name(marker).await? else { return Ok(true); };
    let due: RowDeadlineTimer = serde_json::from_str(&payload).map_err(|error| invalid(error.to_string()))?;
    if due.event_id != event_id || due.at_millis < 0 || due.at_millis > marker.at {
        return Err(invalid("The row deadline payload does not match the marker"));
    }
    let log = logs.database(db.0);
    let mut observed = match log.head().await {
        Ok(head) => head,
        Err(Refusal::NotFound) => return Ok(true),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
    if matches!(observed.value, Head::End { .. }) { return Ok(true); }

    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &marker.pool, db);
    let row = RowAddress { table: due.table, row_key: due.row_key };
    let now = KeeperWitness::new(&log).bounded_time().await?.lower.0.div_euclid(1_000);
    if now < due.at_millis {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.cell/row-deadline-early",
            "The witnessed lower bound has not reached the row deadline"));
    }

    for _ in 0..8 {
        if matches!(observed.value, Head::End { .. }) { return Ok(true); }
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
        let Some((next, fired)) = index.stage_fire(roots, row.clone(), &due.role, event_id, now).await? else {
            return Ok(true);
        };
        let notice = RowDueNotice { fired_at_millis: fired.slot.fired_at_millis, event_id };
        match log.publish_row_deadline_fire(observed, next, notice).await {
            Ok(_) => return Ok(true),
            Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                observed = *current,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.cell/row-deadline-timer", message) }

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

    use bytes::Bytes;
    use logkeeper::{Condition, LogConfig, RegisterError, RegisterStore, Tag};
    use logkeeper_contract::{BoxFuture, CellId, DbRef, Ending, Lsn, Next, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use rtdb_log::{
        deadline::{RowDeadlineRoots, row::{Edit, Slots}},
        head_feed::{FeedRegisters, HeadFeed, TaggedSummary},
        keeper::{LogTier, Placement},
    };
    use rtdb_testkit::{TestHostClock, memory_store::MemoryStore};
    use rtdb_value::id::TableRef;
    use uuid::Uuid;

    use super::*;
    use crate::registers::log::LogRegisters;

    struct FireStore {
        inner: LogRegisters,
        fail_publication: Arc<AtomicBool>,
    }

    type RegisterResult<T> = std::result::Result<T, RegisterError>;

    impl RegisterStore for FireStore {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, RegisterResult<Option<(Bytes, Tag)>>> {
            self.inner.get(key)
        }
        fn put<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, RegisterResult<Tag>> {
            if key.starts_with("headfeed/") && self.fail_publication.load(Ordering::SeqCst) {
                return Box::pin(async { Err(RegisterError::Ambiguous) });
            }
            self.inner.put(key, value, condition)
        }
    }

    impl FeedRegisters for FireStore {
        fn runtime_now(&self) -> std::time::Instant { self.inner.runtime_now() }
        fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a Tag) -> BoxFuture<'a, RegisterResult<TaggedSummary>> {
            self.inner.read_tagged(key, tag)
        }
        fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, RegisterResult<()>> { self.inner.delete(key) }
        fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, RegisterResult<Vec<u8>>> { self.inner.feed_key(db) }
        fn list_heads<'a>(&'a self, prefix: &'a str, after: &'a str, limit: usize) -> BoxFuture<'a, RegisterResult<Vec<String>>> {
            self.inner.list_heads(prefix, after, limit)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_cold_timer_owner_reads_the_fired_index_and_split_retires_the_remaining_armed_slot() {
        let objects = Arc::new(MemoryStore::default());
        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), PoolId::new(pool.as_str()).unwrap());
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let db = Db(Uuid::from_u128(7));
        let fail_publication = Arc::new(AtomicBool::new(false));
        let fresh_owner = || {
            let registers = Registers::new(objects.clone());
            let raw = Arc::new(FireStore {
                inner: LogRegisters::new(registers.shared().objects().clone(), &TestHostClock),
                fail_publication: fail_publication.clone(),
            });
            let tier = LogTier::new(
                keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
                Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
            ).unwrap().with_head_feed(Arc::new(HeadFeed::new(raw)), || 1_000);
            let log = PoolLog::new(tier.log(&pool_id).unwrap(), keepers.identities(), None, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
                .with_scoped_heads(tier.scoped_heads());
            (registers, log)
        };
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let timer = |role: &str, id| RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_millis: 0, event_id: Uuid::from_u128(id),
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
            slots.edit(&ready.role, Edit::Set { at_millis: 0 }, || ready.event_id).unwrap();
            slots.edit(&armed.role, Edit::Set { at_millis: 0 }, || armed.event_id).unwrap();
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
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut pending = Vec::new();
        index.visit_fired(roots.fired, None, |row| { pending.push(row); Ok(true) }).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].slot.armed.event_id, ready.event_id);
        assert!(fire(&registers, &logs, &marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), head);

        log.seal(head.version, Next::End(Ending::Split {
            successors: vec![(logs.database(Uuid::from_u128(10)).db, [4; 32]), (logs.database(Uuid::from_u128(11)).db, [5; 32])],
            expected_end: Lsn(0),
        })).await.unwrap();
        let sealed = log.head().await.unwrap();
        assert!(fire(&registers, &logs, &other_marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), sealed);
        let RowDeadlineHead::Frozen { through, fired } = RowDeadlineHead::from_head(&sealed).unwrap() else { panic!("expected a terminal head"); };
        assert_eq!(through, Lsn(0));
        let mut frozen = Vec::new();
        index.visit_fired(fired, None, |row| { frozen.push(row); Ok(true) }).await.unwrap();
        assert_eq!(frozen, pending);
    }
}
