use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_log::{KeeperTime, PoolLog, Verdict, WitnessedDeadline, log_error};
use rtdb_store::directory::{Cell, Db, Domain, Millis, Pool, log_ended::LogEnded};
use {rtdb_effects::WallClock, rtdb_value::{coord::DatabaseId, error::Result, timestamp::Timestamp}};
use rtdb_writer::domain::DisposalStep;

use crate::{databases::WriterDatabases, registers::{Registers, due::{DueKind, DueMarker}}, seam::{DisposalStorage, Fut}};

pub(super) struct DisposalRunner {
    wall: Arc<dyn WallClock>,
    cell: Cell,
    pool: Pool,
    registers: Registers,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
}

impl DisposalRunner {
    pub(super) fn new(
        wall: Arc<dyn WallClock>, cell: Cell, pool: Pool, registers: Registers,
        log: PoolLog, databases: Arc<dyn WriterDatabases>,
    ) -> Self {
        Self { wall, cell, pool, registers, log, databases }
    }

    pub(super) async fn audit(&self, db: DatabaseId) {
        let storage = self.databases.storage();
        let domain = Domain::new(storage.domain().as_str());
        let time = KeeperTime::new(&self.log.database(db.uuid()));
        if let Err(error) = storage.audit_collection(&time, db.uuid()).await {
            tracing::warn!(domain = domain.as_str(), database = %db.uuid(), code = %error.code, "A collection audit failed");
        }
    }

    /// Advances disposal and then expiry of the drop record, as the `dispose` timer asks.
    /// `Some(at)` asks the timer to fire again at `at` (milliseconds).
    async fn dispose_until(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let db = Db(ended.db());
        if self.registers.shared().quarantines().quarantine(&self.cell, db).await?.is_some_and(|record| record.active())
            && matches!(self.log.database(db.0).head().await.map_err(log_error)?.value, Head::End { root: None, .. })
        {
            self.page_unfinished_drop(db.0).await;
            return Ok(Some(crate::wall_millis(self.wall.as_ref()) + DISPOSAL_RETRY_MS));
        }
        let step = self.dispose_step(ended).await;
        if !matches!(step, Ok(None)) {
            self.page_unfinished_drop(ended.db()).await;
            return step;
        }
        let now = crate::wall_millis(self.wall.as_ref());
        let storage = self.databases.storage();
        if storage.disposed(ended.db()).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let domain = Domain::new(storage.domain().as_str());
        forget_disposed_registers(&self.registers, &self.cell, &self.pool, &domain, db).await?;
        let time = KeeperTime::new(&self.log.database(ended.db()));
        collect_drop_record(&self.registers, &self.pool, db, now, &time).await
    }

    /// Pages `db`'s unfinished disposal against the deadline its drop act recorded in this pool, or unconditionally where
    /// that record cannot be read.
    async fn page_unfinished_drop(&self, db: uuid::Uuid) {
        let storage = self.databases.storage();
        let time = KeeperTime::new(&self.log.database(db));
        match self.registers.control_records().dropped(&self.pool, Db(db)).await {
            Ok(Some(record)) => {
                storage.page_unfinished_drop(&time, db, Some(Timestamp(record.unreadable_by_micros))).await;
            }
            Ok(None) => tracing::warn!(%db, "A disposal runs for a database whose drop records no deadline in this pool"),
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "A drop's deadline is unread; the unfinished disposal pages");
                storage.page_unfinished_drop(&time, db, None).await;
            }
        }
    }

    async fn dispose_step(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let step = self.databases.storage().dispose(&self.log, ended).await?;
        let now = crate::wall_millis(self.wall.as_ref());
        let next = disposal_retry(step, now);
        // A whole-database destroy can lift the hold before the expiry in the terminal register.
        if let DisposalStep::Remaining { until } = step
            && ended.retain_until() == Some(until)
        {
            return Ok(next.map(|next| next.min(now + DISPOSAL_RETRY_MS)));
        }
        Ok(next)
    }
}

async fn forget_disposed_registers(registers: &Registers, cell: &Cell, pool: &Pool, domain: &Domain, db: Db) -> Result<()> {
    let shared = registers.shared();
    registers.control_records().forget_parked_seal(cell, db).await?;
    registers.control_records().forget_census_fence(cell, db).await?;
    rtdb_fold_persisted::ledger::masking_mark::MaskingMarkRegisters::new(shared.objects()).forget(domain.as_str(), db).await?;
    shared.suspensions().forget(cell, db).await?;
    shared.quarantines().forget(cell, db).await?;
    shared.terminals().forget_seal(cell, db).await?;
    let timers = registers.timers();
    for marker in timers.markers_of(pool, &db.to_string()).await? {
        if marker.db() == Some(db) && !matches!(marker.kind, DueKind::Dispose | DueKind::RegisterDisposal | DueKind::ForkEdge | DueKind::ForkStaging) {
            timers.clear_disposed(&marker).await?;
        }
    }
    Ok(())
}

impl DisposalStorage for DisposalRunner {
    fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> {
        Box::pin(self.dispose_until(ended))
    }

    fn dispose_fork(&self, ended: LogEnded) -> Fut<'_, bool> {
        Box::pin(async move { Ok(self.dispose_step(ended).await?.is_none()) })
    }

    fn disposed(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(self.databases.storage().disposed(db.0))
    }

    fn collect(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(self.databases.storage().collect_parked(&self.log, db.0))
    }

    fn erase(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let time = KeeperTime::new(&self.log.database(db.0));
            self.databases.storage().run_erasures(&time, db.0).await
        })
    }
}

/// How long a disposal deferred for an owed custody key destroy or a predicate erase's pending resolution waits before
/// its `dispose` marker fires again.
pub(super) const DISPOSAL_RETRY_MS: Millis = 30_000;

/// Collects the deadline after the completed drop's final retry window, as judged by the keepers.
pub(super) async fn collect_drop_record(
    registers: &Registers, pool: &Pool, db: Db, now: Millis, time: &KeeperTime,
) -> Result<Option<Millis>> {
    let drops = registers.control_records();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    if registers.shared().named_records().fork_disposition(pool, db).await?.is_some_and(|state| {
        matches!(state.value, rtdb_store::directory::registers::named::ForkDisposition::Discarding { fence: None, .. })
    }) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let retain_through = crate::timers::drop_deadline_retained_through(&record);
    let next = crate::timers::drop_expiry_at(&record);
    if now < next { return Ok(Some(next)); }
    let witnessed = time.bounded().await?;
    if !matches!(WitnessedDeadline::from_micros(retain_through.saturating_add(1)).judge(witnessed), Verdict::Past) {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "disposal").await?;
    drops.forget_drop(pool, db).await?;
    Ok(None)
}

pub(super) fn disposal_retry(step: DisposalStep, now: Millis) -> Option<Millis> {
    match step {
        DisposalStep::Gone => None,
        DisposalStep::Deferred => Some(now + DISPOSAL_RETRY_MS),
        DisposalStep::Remaining { until } => Some(until.0.div_euclid(1_000).max(now + 1_000)),
    }
}

#[cfg(test)]
#[test]
fn disposal_retry_uses_the_collection_outcome() {
    assert_eq!(disposal_retry(DisposalStep::Gone, 1_000), None);
    assert_eq!(disposal_retry(DisposalStep::Deferred, 1_000), Some(31_000));
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(900_000) }, 1_000), Some(2_000));
    assert_eq!(disposal_retry(DisposalStep::Remaining { until: Timestamp(9_000_000) }, 1_000), Some(9_000));
}

#[cfg(test)]
#[tokio::test]
async fn completed_storage_disposal_retires_timers_and_marks() {
    use crate::registers::due::DueMarker;
    use rtdb_fold_persisted::ledger::masking_mark::{MaskingMark, MaskingMarkRegisters};
    use crate::records::ParkedSeal;
    use rtdb_store::directory::registers::{quarantine::{QuarantineRecord, QuarantineStatus}, suspension::SuspensionRegisters, terminal::TerminalRegisters};
    use rtdb_testkit::memory_store::MemoryStore;

    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let domain = Domain::new("d");
    let db = Db(uuid::Uuid::from_u128(1));
    let other = Db(uuid::Uuid::from_u128(2));
    let token = uuid::Uuid::from_u128(3);
    let parks = registers.control_records();
    let marks = MaskingMarkRegisters::new(registers.shared().objects());
    let suspensions = registers.shared().suspensions();
    let quarantines = registers.shared().quarantines();
    let objects = registers.shared().objects();
    for db in [db, other] {
        parks.keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] })
            .await.unwrap().applied().unwrap();
        marks.advance_masking_mark(domain.as_str(), db, MaskingMark { erase: Some(1), revocation: None }).await.unwrap();
        objects.put_if(&SuspensionRegisters::suspension_key(&cell, db).unwrap(), Vec::new(), rtdb_store::Condition::Absent).await.unwrap();
        objects.put_if(&TerminalRegisters::terminal_seal_key(&cell, db).unwrap(), Vec::new(), rtdb_store::Condition::Absent).await.unwrap();
        quarantines.record(&cell, db, &QuarantineRecord {
            genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending,
        }).await.unwrap();
        registers.timers().arm(&DueMarker {
            pool: pool.clone(), at: 20, kind: DueKind::RetryExpiry,
            id: format!("{db}.{}", token.simple()),
        }, "node").await.unwrap();
    }
    let dispose = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
    registers.timers().arm(&dispose, "node").await.unwrap();

    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    assert!(parks.parked_seal(&cell, db).await.unwrap().is_none());
    assert!(parks.parked_seal(&cell, other).await.unwrap().is_some());
    assert!(marks.masking_mark(domain.as_str(), db).await.unwrap().is_none());
    assert!(marks.masking_mark(domain.as_str(), other).await.unwrap().is_some());
    assert!(suspensions.suspension(&cell, db).await.unwrap().is_none());
    assert!(quarantines.quarantine(&cell, db).await.unwrap().is_none());
    assert!(quarantines.quarantine(&cell, other).await.unwrap().is_some());
    for (db, retained) in [(db, false), (other, true)] {
        for key in [SuspensionRegisters::suspension_key(&cell, db), TerminalRegisters::terminal_seal_key(&cell, db)] {
            assert_eq!(objects.get_tagged(&key.unwrap()).await.unwrap().is_some(), retained);
        }
    }
    let timers = registers.timers();
    assert_eq!(timers.markers_of(&pool, &db.to_string()).await.unwrap(), vec![dispose.clone()]);
    timers.clear(&dispose).await.unwrap();
    assert!(timers.markers_of(&pool, &db.to_string()).await.unwrap().is_empty());
}

#[cfg(test)]
mod tests;
