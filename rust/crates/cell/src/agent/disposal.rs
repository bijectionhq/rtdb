use std::sync::Arc;

use logkeeper_contract::{Head, Refusal};
use rtdb_erasure::{Audit, Collector, DisposalProgress, Reclamation};
use rtdb_identity::Clock as _;
use rtdb_log::{KeeperWitness, PoolLog, WitnessSource, log_error};
use rtdb_store::directory::{Cell, Db, Domain, Millis, Pool, log_ended::LogEnded, registers::dropped::DropRecord};
use rtdb_types::{HostClock, Result, Timestamp, lineage::LineageDbId};

use crate::{databases::WriterDatabases, lifecycle::checked, registers::{Registers, due::DueKind}, seam::{DisposalStorage, Fut}};

pub(super) struct DisposalRunner {
    clock: &'static dyn HostClock,
    cell: Cell,
    pool: Pool,
    registers: Registers,
    log: PoolLog,
    databases: Arc<dyn WriterDatabases>,
}

impl DisposalRunner {
    pub(super) fn new(
        clock: &'static dyn HostClock, cell: Cell, pool: Pool, registers: Registers,
        log: PoolLog, databases: Arc<dyn WriterDatabases>,
    ) -> Self {
        Self { clock, cell, pool, registers, log, databases }
    }

    pub(super) async fn audit(&self, db: LineageDbId) {
        let storage = self.databases.storage();
        let domain = Domain::new(storage.domain().as_str());
        match Reclamation::over(storage).audit(db.0).await {
            Ok(audit) => report(&domain, db.0, &audit),
            Err(error) => tracing::warn!(domain = domain.as_str(), database = %db.0, code = %error.code,
                "A collection audit failed"),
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
            return Ok(Some(self.clock.unix_millis() + DISPOSAL_RETRY_MS));
        }
        let step = self.dispose_step(ended).await;
        if !matches!(step, Ok(None)) {
            self.page_unfinished_drop(ended.db()).await;
            return step;
        }
        let now = self.clock.unix_millis();
        let storage = self.databases.storage();
        if storage.disposed(ended.db()).await? {
            return Ok(Some(now + DISPOSAL_RETRY_MS));
        }
        let domain = Domain::new(storage.domain().as_str());
        forget_disposed_registers(&self.registers, &self.cell, &self.pool, &domain, db).await?;
        let witnesses = KeeperWitness::new(&self.log.database(ended.db()));
        collect_drop_record(&self.registers, &self.pool, Db(ended.db()), now, &witnesses).await
    }

    /// Pages `db`'s unfinished disposal against the deadline its drop act recorded in this pool, or unconditionally where
    /// that record cannot be read.
    async fn page_unfinished_drop(&self, db: uuid::Uuid) {
        let collector = Collector::over(&self.databases.storage());
        match self.registers.shared().drops().dropped(&self.pool, Db(db)).await {
            Ok(Some(record)) => {
                collector.page_unfinished_drop(db, Some(Timestamp(record.unreadable_by_micros))).await;
            }
            Ok(None) => tracing::warn!(%db, "A disposal runs for a database whose drop records no deadline in this pool"),
            Err(error) => {
                tracing::warn!(%db, code = %error.code, "A drop's deadline is unread; the unfinished disposal pages");
                collector.page_unfinished_drop(db, None).await;
            }
        }
    }

    async fn dispose_step(&self, ended: LogEnded) -> Result<Option<Millis>> {
        let reclamation = Reclamation::over(self.databases.storage());
        let disposed = async {
            if let Some(predecessor) = reclamation.lost_predecessor(ended.db()).await?
                && let Some(lost) = lost_end(&self.log, predecessor).await?
            {
                reclamation.release_lost_to_dropped(lost, ended).await?;
            }
            self.databases.dispose(ended).await
        }.await;
        let now = self.clock.unix_millis();
        if let Some(retry) = disposal_deferred(disposed, now)? {
            return Ok(Some(retry));
        }
        match reclamation.collect_disposed(ended.db()).await {
            Ok(DisposalProgress::Gone) => Ok(None),
            Ok(DisposalProgress::Remaining { until }) => Ok(Some(until.0.div_euclid(1_000).max(now + 1_000))),
            Err(error) if error.code == "rtdb/not-disposed" || error.code == rtdb_erasure::DISPOSAL_AWAITS_DESTROY => Ok(Some(now + DISPOSAL_RETRY_MS)),
            Err(error) => Err(error),
        }
    }
}

async fn forget_disposed_registers(registers: &Registers, cell: &Cell, pool: &Pool, domain: &Domain, db: Db) -> Result<()> {
    let shared = registers.shared();
    shared.parked_seals().forget(cell, db).await?;
    shared.masking_marks().forget(domain.as_str(), db).await?;
    shared.deadlines().forget(cell, pool, db).await?;
    shared.source_watches().forget(pool, db).await?;
    shared.suspensions().forget(cell, db).await?;
    shared.quarantines().forget(cell, db).await?;
    shared.terminals().forget_seal(cell, db).await?;
    let timers = registers.timers();
    for marker in timers.markers_of(pool, &db.to_string()).await? {
        if marker.db() == Some(db) && !matches!(marker.kind, DueKind::Dispose | DueKind::ForkEdge) {
            timers.clear(&marker).await?;
        }
    }
    Ok(())
}

/// The witness of `db`'s declared loss, from its checked head: `None` unless its `End` names a successor.
pub(super) async fn lost_end(pool: &PoolLog, db: uuid::Uuid) -> Result<Option<rtdb_types::lost_end::LostEnd>> {
    let log = pool.database(db);
    let head = match log.head().await {
        Ok(versioned) => versioned.value,
        Err(Refusal::NotFound) => return Ok(None),
        Err(error) => return Err(log_error(error)),
    };
    checked(&log, &head)?;
    Ok(rtdb_types::lost_end::LostEnd::checked(db, &head).ok())
}

impl DisposalStorage for DisposalRunner {
    fn dispose(&self, ended: LogEnded) -> Fut<'_, Option<Millis>> {
        Box::pin(self.dispose_until(ended))
    }

    fn disposed(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(self.databases.storage().disposed(db.0))
    }

    fn collect(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            let reclamation = Reclamation::over(self.databases.storage());
            reclamation.collect_db(&self.log.database(db.0)).await?;
            let Some(lost) = reclamation.lost_predecessor(db.0).await? else { return Ok(()) };
            let Some(ended) = lost_end(&self.log, lost).await? else { return Ok(()) };
            match reclamation.release_lost(ended).await {
                Ok(_) => Ok(()),
                Err(error) if error.code == rtdb_erasure::LOSS_SUCCESSOR_UNROOTED => Ok(()),
                Err(error) => Err(error),
            }
        })
    }

    fn erase(&self, db: Db) -> Fut<'_, ()> {
        Box::pin(async move { Collector::over(self.databases.storage()).run_erasures(db.0).await.map(drop) })
    }
}

/// How long a disposal deferred for an owed custody key destroy or a predicate erase's pending resolution waits before
/// its `dispose` marker fires again.
pub(super) const DISPOSAL_RETRY_MS: Millis = 30_000;

/// Collects the deadline after the completed drop's final retry window, as judged by the keepers.
pub(super) async fn collect_drop_record(
    registers: &Registers, pool: &Pool, db: Db, now: Millis, witnesses: &dyn WitnessSource,
) -> Result<Option<Millis>> {
    let drops = registers.shared().drops();
    let Some(record) = drops.dropped(pool, db).await? else { return Ok(None) };
    let retain_through = drop_deadline_retained_through(record);
    let next = retain_through.div_euclid(1_000) + 1;
    if now < next { return Ok(Some(next)); }
    if witnesses.bounded_time().await?.lower.0 <= retain_through {
        return Ok(Some(now + DISPOSAL_RETRY_MS));
    }
    drops.forget_drop(pool, db).await?;
    Ok(None)
}

pub(super) fn drop_deadline_retained_through(record: DropRecord) -> i64 {
    let retry_micros = i64::try_from(crate::control::RETRY_FOR.as_micros()).unwrap_or(i64::MAX);
    record.unreadable_by_micros.saturating_add(retry_micros)
}

/// When the `dispose` marker fires again after storage's disposal answered `disposed` at `now`: `Some` while it waits for
/// a destroy or a resolution, `None` once it went ahead. Only the disposal waits; the erase's other obligations run on
/// their own timers.
pub(super) fn disposal_deferred(disposed: Result<()>, now: Millis) -> Result<Option<Millis>> {
    match disposed {
        Ok(()) => Ok(None),
        Err(error) if error.code == rtdb_erasure::DISPOSAL_AWAITS_RESOLUTION || error.code == rtdb_erasure::DISPOSAL_AWAITS_DESTROY => {
            Ok(Some(now + DISPOSAL_RETRY_MS))
        }
        Err(error) => Err(error),
    }
}

fn report(domain: &Domain, db: uuid::Uuid, audit: &Audit) {
    tracing::info!(domain = domain.as_str(), database = %db, members = audit.members.len(),
        retirements = audit.retirements.values().sum::<usize>(), retiring_databases = audit.retirements.len(),
        tagged = audit.tagged.values().sum::<usize>(), tagging_databases = audit.tagged.len(),
        disposed = audit.disposed, strays = audit.strays.len(), "Audited database collection");
    for member in &audit.unreadable {
        tracing::warn!(domain = domain.as_str(), database = %member,
            "The audit could not read a database's collection state, and names no stray until it can");
    }
    for stray in &audit.strays {
        tracing::error!(domain = domain.as_str(), key = %stray,
            "A stored object has no upload tag, no record names it and no root reaches it");
    }
}

#[cfg(test)]
#[test]
fn a_disposal_waiting_for_resolution_retries_and_other_failures_surface() {
    use rtdb_types::{Anomaly, AnomalyCategory};

    let waiting = Anomaly::new(AnomalyCategory::Busy, rtdb_erasure::DISPOSAL_AWAITS_RESOLUTION, "Erase resolution is owed");
    assert_eq!(disposal_deferred(Err(waiting), 1_000).unwrap(), Some(31_000));
    let failure = Anomaly::fault("rtdb.test/disposal", "Disposal failed");
    assert_eq!(disposal_deferred(Err(failure), 1_000).unwrap_err().code, "rtdb.test/disposal");
}

#[cfg(test)]
#[tokio::test]
async fn completed_storage_disposal_retires_deadlines_timers_and_marks() {
    use crate::registers::due::DueMarker;
    use rtdb_store::directory::registers::{
        deadline::{DeadlineCommand, DeadlineDecision, DeadlineEdit, DeadlineReceipt},
        masking_mark::MaskingMark,
        parked_seal::ParkedSeal,
        quarantine::{QuarantineRecord, QuarantineStatus},
        suspension::SuspensionRegisters,
        terminal::TerminalRegisters,
    };
    use rtdb_testkit::memory_store::MemoryStore;

    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    let domain = Domain::new("d");
    let db = Db(uuid::Uuid::from_u128(1));
    let other = Db(uuid::Uuid::from_u128(2));
    let token = uuid::Uuid::from_u128(3);
    let receipt = DeadlineReceipt {
        command: DeadlineCommand { role: "expiry".into(), token, edit: DeadlineEdit::Set(50) },
        decision: DeadlineDecision::Accepted, expires_at: 20,
    };
    let deadlines = registers.shared().deadlines();
    let parks = registers.shared().parked_seals();
    let marks = registers.shared().masking_marks();
    let suspensions = registers.shared().suspensions();
    let quarantines = registers.shared().quarantines();
    let objects = registers.shared().objects();
    for db in [db, other] {
        deadlines.swap(&pool, db, None, &Default::default()).await.unwrap();
        deadlines.record_receipt(&cell, db, &receipt).await.unwrap();
        parks.keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] })
            .await.unwrap().applied().unwrap();
        marks.advance_masking_mark(domain.as_str(), db, MaskingMark { erase: Some(1), revocation: None }).await.unwrap();
        objects.put_if(&SuspensionRegisters::suspension_key(&cell, db).unwrap(), Vec::new(), rtdb_store::Condition::Absent).await.unwrap();
        objects.put_if(&TerminalRegisters::terminal_seal_key(&cell, db).unwrap(), Vec::new(), rtdb_store::Condition::Absent).await.unwrap();
        quarantines.record(&cell, db, &QuarantineRecord {
            genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending,
        }).await.unwrap();
        registers.timers().arm(&DueMarker {
            pool: pool.clone(), at: 20, kind: DueKind::DeadlineReceiptExpiry,
            id: format!("{db}.{}", token.simple()),
        }, "node").await.unwrap();
    }
    let dispose = DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db);
    registers.timers().arm(&dispose, "node").await.unwrap();

    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    forget_disposed_registers(&registers, &cell, &pool, &domain, db).await.unwrap();
    assert!(deadlines.state(&pool, db).await.unwrap().is_none());
    assert!(deadlines.receipt(&cell, db, token).await.unwrap().is_none());
    assert!(deadlines.state(&pool, other).await.unwrap().is_some());
    assert!(deadlines.receipt(&cell, other, token).await.unwrap().is_some());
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
