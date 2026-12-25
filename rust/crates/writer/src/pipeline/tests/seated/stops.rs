//! What stands after an act of the writer stops between two durable steps. Each case runs one act over the same database,
//! stops one of its services at one step, and opens the database again on another node.

use std::fmt::Debug;
use std::sync::atomic::AtomicU64;

use rtdb_history::frame_header::{FrameAddress, FrameCoordinates, FrameHeader, FrameOpening, RestoredRecordOpening};
use rtdb_keys::{
    DataKey, GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, ServiceId,
    database_keys::DatabaseKeys, memory::LocalKeyService, names::KeyName,
};
use rtdb_log::segment_log::commitment::{OpeningPurpose, RecordProtection, SealHeader};

use super::*;

/// Why an act gave up. The cases ask only whether it did.
type Stopped = std::result::Result<(), String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Flush,
    /// The writer reseals its segment, and the next writer opens on the new one.
    Roll,
    /// The flush after a roll. Its root covers the older segment, which then goes.
    Drop,
    Park,
    Wake,
    /// A wake from a park that sealed its head and stored no root object.
    WakeAfterHalfAPark,
    Restore,
    FloorRaise,
    /// The collector's pass on another node, over three roots and a raised floor.
    Collect,
}

/// Calls of the log that change something, other than an append.
const CALLS: [LogCall; 5] = [LogCall::Seal, LogCall::SetAnnex, LogCall::DropSegment, LogCall::Reseal, LogCall::Fence];

/// More steps than an act has. An act that passes this many never ends.
const MOST_STEPS: u64 = 2_000;
/// More appends than any act makes. An act that fails for another reason than the stop would else never end the search.
const MOST_APPENDS: u64 = 64;

fn told(error: impl Debug) -> String { format!("{error:?}") }

/// The record keys of a writer that lets `left` more of them be destroyed and refuses the rest.
struct StoppedKeys {
    keys: Arc<dyn RecordProtection>,
    left: AtomicU64,
    refused: AtomicU64,
}

#[async_trait::async_trait]
impl RecordProtection for StoppedKeys {
    fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> { self.keys.coordinates(header) }

    fn validate_retained_operation(
        &self, record: &rtdb_format::log_record::Record, header: &FrameHeader, at: logkeeper_contract::Lsn,
    ) -> Result<()> {
        self.keys.validate_retained_operation(record, header, at)
    }

    async fn seal(
        &self, at: logkeeper_contract::Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, bytes::Bytes, Option<RestoredRecordOpening>)> {
        self.keys.seal(at, address, header, plain).await
    }

    async fn open(
        &self, at: logkeeper_contract::Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
        facts: &dyn rtdb_format::log_record::RecordFacts, purpose: OpeningPurpose,
    ) -> Result<Option<bytes::Bytes>> {
        self.keys.open(at, opening, commit, sealed, facts, purpose).await
    }

    async fn open_restore_opening(
        &self, at: logkeeper_contract::Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8],
        facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<Option<RestoredRecordOpening>> {
        self.keys.open_restore_opening(at, opening, commit, sealed, facts).await
    }

    async fn puncture(
        &self, released: rtdb_log::ReleasedRecord, opening: &FrameOpening, sealed: &[u8],
        facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<()> {
        if self.left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err() {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(rtdb_log::log_error(Refusal::Unreachable));
        }
        self.keys.puncture(released, opening, sealed, facts).await
    }

    async fn fault(&self, segment: &SegmentRef, at: logkeeper_contract::Lsn, seal: BatchSeal) {
        self.keys.fault(segment, at, seal).await;
    }

    async fn split_history(&self, at: logkeeper_contract::Lsn, found: &rtdb_history::frame_header::SplitHistory) {
        self.keys.split_history(at, found).await;
    }
}

/// A key service that lets `left` more keys be destroyed and refuses the rest.
struct StoppedKeyService {
    keys: LocalKeyService,
    left: AtomicU64,
    refused: AtomicU64,
}

impl StoppedKeyService {
    fn after(keys: &LocalKeyService, left: u64) -> (Arc<Self>, KeyRetirement) {
        KeyRetirement::for_provider(
            Self { keys: keys.clone(), left: AtomicU64::new(left), refused: AtomicU64::new(0) },
            |service, generation| Box::pin(service.destroy(generation)),
        )
    }

    async fn destroy(&self, generation: KeyName) -> Result<()> {
        if self.left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err() {
            self.refused.fetch_add(1, Ordering::SeqCst);
            return Err(rtdb_log::log_error(Refusal::Unreachable));
        }
        self.keys.destroy_fixture_generation(generation).await
    }
}

#[async_trait::async_trait]
impl KeyService for StoppedKeyService {
    fn service_id(&self) -> ServiceId { self.keys.service_id() }

    fn entropy(&self) -> &dyn logkeeper_contract::effects::Entropy { self.keys.entropy() }

    fn qualification(&self) -> Qualification { self.keys.qualification() }

    async fn create(&self, generation: KeyName) -> Result<()> { self.keys.create(generation).await }

    async fn wrap(&self, generation: KeyName, key: &DataKey, context: &[u8]) -> Result<Vec<u8>> {
        self.keys.wrap(generation, key, context).await
    }

    async fn unwrap(&self, generation: KeyName, wrapped: &[u8], context: &[u8]) -> std::result::Result<DataKey, KeyFailure> {
        self.keys.unwrap(generation, wrapped, context).await
    }

    async fn unwrap_to_lease(
        &self, generation: KeyName, wrapped: &[u8], context: &[u8],
    ) -> std::result::Result<(DataKey, std::time::Duration), KeyFailure> {
        self.keys.unwrap_to_lease(generation, wrapped, context).await
    }

    async fn state(&self, generation: KeyName) -> Result<GenerationState> { self.keys.state(generation).await }
}

/// Three committed rows, of which a root holds the first at least, and what an [`Act`] needs before it begins.
struct World {
    cell: Cell,
    log: Mem,
    faults: Arc<FaultLog<MemoryLog>>,
    handle: DatabaseLog,
    writer: Option<WriterCore>,
    receipts: Vec<Receipt>,
}

impl World {
    async fn before(act: Act) -> Self {
        let cell = Cell::new();
        let log = Mem::new();
        let (_, cold) = born(&cell, &log).await;
        let faults = Arc::new(FaultLog::new(log.handle(&cell, KEY)));
        let (keys, verifier) = log.roles();
        let handle = DatabaseLog::over(
            rtdb_effects::system::monotonic(), Arc::clone(&faults), keys, verifier, rtdb_log::CellLimits::TEST_DEFAULT, &scope(), DATABASE,
        );
        let mut writer = wake(&cell, &handle, cold).await;
        let mut receipts = Vec::new();
        for row in 1..=3_u8 {
            log.set_time(i64::from(row) * 1_000_000);
            if row == 3 && act == Act::Drop { writer = resealed(&cell, &log, &handle, writer).await.0; }
            receipts.push(writer.apply_transaction(&put(row, i64::from(row), "committed")).await.unwrap());
            if row == 1 || matches!(act, Act::FloorRaise | Act::Collect) { writer.flush_writer().flush().await.unwrap().expect("live rows are due"); }
        }
        let mut world = Self { cell, log, faults, handle, writer: Some(writer), receipts };
        match act {
            Act::Wake | Act::Restore => world.park().await.unwrap(),
            Act::WakeAfterHalfAPark => world.seal_without_an_object().await,
            Act::Collect => world.raise_floor().await.unwrap(),
            Act::Flush | Act::Roll | Act::Drop | Act::Park | Act::FloorRaise => {}
        }
        world
    }

    async fn run(&mut self, act: Act) -> Stopped {
        match act {
            Act::Flush | Act::Drop => self.seated().flush_writer().flush().await.map(drop).map_err(told),
            Act::Roll => self.roll().await,
            Act::Park => self.park().await,
            Act::Wake | Act::WakeAfterHalfAPark => self.wake().await,
            Act::Restore => self.restore().await,
            Act::FloorRaise => {
                self.raise_floor().await?;
                self.seated().flush_read().collect().await.map_err(told)
            }
            Act::Collect => self.collect(&self.cell.faulted_passes, &self.handle).await,
        }
    }

    fn seated(&mut self) -> &mut WriterCore { self.writer.as_mut().expect("the act begins with a writer") }

    /// Lets the seated writer destroy `keys` more record keys.
    fn stop_keys_after(&mut self, keys: u64) -> Arc<StoppedKeys> {
        let writer = self.seated();
        let stopped = Arc::new(StoppedKeys {
            keys: writer.db_log.protection().expect("a writer protects its records"), left: AtomicU64::new(keys), refused: AtomicU64::new(0),
        });
        writer.db_log = writer.db_log.clone().with_record_protection(stopped.clone());
        stopped
    }

    async fn roll(&mut self) -> Stopped {
        self.log.lose_member(segment(&self.handle).await.id);
        let withdrawn = self.seated().seat_lifecycle().withdraw().await.ok_or("the writer kept its capability")?;
        let won = withdrawn.reseal(self.cell.store.as_ref()).await.map_err(|refused| told(refused.anomaly))?;
        self.open(won).await
    }

    async fn park(&mut self) -> Stopped {
        let mut lifecycle = self.seated().seat_lifecycle();
        let parked = lifecycle.park_cold().await.map_err(told)?;
        lifecycle.seal_parked(parked).await.map(drop).map_err(told)
    }

    async fn seal_without_an_object(&mut self) {
        let parked = self.seated().seat_lifecycle().park_cold().await.unwrap();
        let version = self.handle.head().await.unwrap().version;
        self.handle.seal_parked(version, parked.root.park(parked.end).unwrap(), parked.recorded).await.unwrap();
        self.writer = None;
    }

    async fn wake(&mut self) -> Stopped {
        let parked = self.handle.head().await.unwrap();
        let units = self.cell.storage.writer_state(DATABASE).await.map_err(told)?.store.clone();
        crate::recovery::keep_parked_root(units.as_ref(), DATABASE, &parked).await.map_err(told)?;
        self.remember_root(&self.handle, &parked);
        let next = Next::Hot { checkpoint: None, last_allowed: None };
        let envelope = logkeeper_contract::SealEnvelope::new(&self.handle.db, parked.version, next);
        let Sealed::Hot { head, writer } = self.handle.heads.seal(envelope).await.map_err(told)? else {
            panic!("a seal to Hot installs a writer")
        };
        let won = woken(&self.handle, writer, head.version, &parked.value);
        self.open(won).await
    }

    /// Gives the log the root bytes that a parked head names, as a wake does before its seal.
    fn remember_root(&self, handle: &DatabaseLog, parked: &Versioned<Head>) {
        self.cell.storage.parent_roots().remember(handle.db.clone(), &parked.value, handle.verifier.as_ref());
    }

    async fn open(&mut self, won: Won) -> Stopped {
        let mut next = self.cell.storage.writer_state(DATABASE).await.map_err(told)?;
        next.seat_lifecycle().open_writer(won).await.map_err(told)?;
        self.writer = Some(next);
        Ok(())
    }

    /// Restores the parked database to the second row.
    async fn restore(&mut self) -> Stopped {
        let base = self.handle.head().await.unwrap();
        let kept = &self.receipts[1];
        let to = rtdb_value::coord::TerminalCut { position: kept.basis.position(), time_micros: Some(kept.system_time.0) };
        let scope = rtdb_history::lineage::restore::RestoreScopeChange {
            database: DATABASE.into_bytes(), retry_digest: [7; 32], kept_database: None,
            predecessor_epoch: base.version.0, successor_epoch: base.version.0 + 1,
            pool: self.handle.db.pool.name.to_string(), cell: self.handle.db.cell.to_string(), cut_time_micros: None, proof: None,
        };
        let mut restorer = self.cell.storage.reader_state(DATABASE).await.map_err(told)?;
        restorer.forks().restore_cold_cut(&self.handle, to, base.version, scope, None, None).await.map(drop).map_err(told)
    }

    async fn collect(&self, passes: &rtdb_erasure::ErasureStorage, log: &DatabaseLog) -> Stopped {
        rtdb_erasure::Reclamation::over(passes, self.cell.keeper_time(DATABASE)).with_retirement(&self.cell.key_retirement)
            .collect_db(log).await.map(drop).map_err(told)
    }

    /// Raises the restorable floor to the second row.
    async fn raise_floor(&mut self) -> Stopped {
        let kept = &self.receipts[1];
        let floor = rtdb_log::restorable_floor::RestorableFloor {
            position: kept.basis.position(), time_micros: Some(kept.system_time.0),
        };
        let observed = self.handle.observe_head().await.unwrap();
        self.handle.raise_restorable_floor(observed, floor, logkeeper_contract::Lsn(floor.position)).await.map(drop).map_err(told)
    }

    /// Ends the node that ran the act, brings its services back, and opens the database on another node. Then compares the
    /// rows and the receipts, and commits and flushes once more. `finished` says whether the act answered that it was done.
    async fn check(mut self, act: Act, finished: bool, case: &str) {
        drop(self.writer.take());
        self.cell.faults.resume_writes();
        self.log.limit_appends(KEY, usize::MAX);
        let handle = self.log.log(&self.cell, [2; 32], DATABASE);
        let head = handle.head().await.unwrap();
        let mut writer = if matches!(head.value, Head::Cold(_)) {
            crate::recovery::keep_parked_root(self.cell.store.as_ref(), DATABASE, &head).await.unwrap();
            self.remember_root(&handle, &head);
            super::wake(&self.cell, &handle, head).await
        } else {
            fail_over(&self.cell, &self.log, [2; 32]).await.0
        };

        let rows = super::super::visible_docs(&writer).await;
        let whole = self.receipts.len() as u64;
        match act {
            Act::Restore if finished => assert_eq!(rows, whole - 1, "{case}: the restore was answered"),
            Act::Restore => assert!(rows == whole || rows == whole - 1, "{case}: {rows} rows are neither state"),
            _ => assert_eq!(rows, whole, "{case}: a committed row is gone"),
        }
        for committed in self.receipts.iter().take(rows as usize) {
            let recorded = writer.writes().tx_status(&committed.key).await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!((&recorded.basis, &recorded.system_time, &recorded.outcome),
                (&committed.basis, &committed.system_time, &committed.outcome), "{case}: a receipt changed");
        }

        writer.apply_transaction(&put(9, 9, "after the stop")).await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        writer.flush_writer().flush().await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(super::super::visible_docs(&writer).await, rows + 1, "{case}");
        if act == Act::Collect {
            self.collect(&self.cell.passes, &handle).await.unwrap_or_else(|error| panic!("{case}: the next pass: {error}"));
            assert_eq!(super::super::visible_docs(&writer).await, rows + 1, "{case}: the next pass");
        }
    }
}

/// The bucket stops at each write of an act in turn, then the log at each append, then at each other call that changes it.
/// Each stop lasts until the node is gone, except that of a single call. A stop after a call of the log is the stop at the
/// next write of the bucket.
async fn stops_after_every_durable_step(act: Act) {
    for step in 0.. {
        let case = format!("{act:?}, the bucket stops after {step} writes");
        assert!(step < MOST_STEPS, "{case}");
        let mut world = World::before(act).await;
        world.cell.faults.stop_writes_after(step);
        let ended = world.run(act).await;
        let stopped = world.cell.faults.failures() > 0;
        assert!(stopped || ended.is_ok(), "{case}: nothing stopped it, but {ended:?}");
        world.check(act, ended.is_ok(), &case).await;
        if !stopped {
            assert!(step > 0 || act != Act::Collect, "the pass has nothing to collect");
            break;
        }
    }
    for step in 0.. {
        let case = format!("{act:?}, the log stops after {step} appends");
        assert!(step < MOST_APPENDS, "{case}, and still it fails");
        let mut world = World::before(act).await;
        world.log.limit_appends(KEY, step as usize);
        let ended = world.run(act).await;
        world.check(act, ended.is_ok(), &case).await;
        if ended.is_ok() { break; }
    }
    for call in CALLS {
        let mut world = World::before(act).await;
        world.faults.inject(call, WriteError::unknown(UnknownCause::Keepers));
        let ended = world.run(act).await;
        world.check(act, ended.is_ok(), &format!("{act:?}, the log does not answer {call:?}")).await;
    }
}

/// One test for each act: an act opens the database anew for each of its steps, and the acts share nothing.
macro_rules! an_act_that_stops_after_any_durable_step_loses_no_row_and_no_receipt {
    ($($name:ident: $act:ident,)*) => { mod an_act_that_stops_after_any_durable_step_loses_no_row_and_no_receipt {
        use super::{Act, stops_after_every_durable_step};

        $(#[tokio::test]
        async fn $name() { stops_after_every_durable_step(Act::$act).await; })*
    } };
}

an_act_that_stops_after_any_durable_step_loses_no_row_and_no_receipt! {
    flush: Flush, roll: Roll, drop: Drop, park: Park, wake: Wake, wake_after_half_a_park: WakeAfterHalfAPark,
    restore: Restore, floor_raise: FloorRaise, collect: Collect,
}

/// A drop destroys the keys of a segment's records one by one, oldest first. It stops before each of them in turn, so the log
/// begins at every record of the segment once.
#[tokio::test]
async fn a_drop_that_stops_between_any_two_record_keys_loses_no_row_and_no_receipt() {
    for step in 0.. {
        let case = format!("the drop stops after {step} record keys");
        assert!(step < MOST_STEPS, "{case}");
        let mut world = World::before(Act::Drop).await;
        let keys = world.stop_keys_after(step);
        let ended = world.run(Act::Drop).await;
        let stopped = keys.refused.load(Ordering::SeqCst) > 0;
        assert!(stopped || ended.is_ok(), "{case}: nothing stopped it, but {ended:?}");
        world.check(Act::Drop, ended.is_ok(), &case).await;
        if !stopped {
            assert!(step > 1, "the drop destroyed fewer than two record keys");
            break;
        }
    }
}

/// The disposal of an ended database destroys its key series one by one, first the generation that a writer would need to
/// mint another. It stops before each of them in turn. No stop is told as the end, and the next passes destroy the rest.
#[tokio::test]
async fn a_disposal_that_stops_between_any_two_key_series_is_finished_by_the_next_passes() {
    const SERIES: u64 = 3;
    for step in 0..=SERIES {
        let case = format!("the disposal stops after {step} keys");
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "disposed")).await.unwrap();
        drop(writer);
        let keys = DatabaseKeys::new(cell.keys.clone(), DATABASE, rtdb_fold_persisted::catalog::database_id(DATABASE));
        for generation in 1..=SERIES { keys.create(generation).await.unwrap(); }
        let log = cell.logs.observer(DATABASE);
        let ended = cell.end(DATABASE).await;
        let (service, stopped) = StoppedKeyService::after(&cell.keys, step);
        let refused = || service.refused.load(Ordering::SeqCst) > 0;

        let mut now = 100_000_000_000;
        let mut pass = async |retirement: &KeyRetirement| {
            now += 100_000_000_000;
            cell.at(now);
            cell.past_lease();
            rtdb_erasure::Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).with_retirement(retirement)
                .collect_disposed(&log).await
        };
        let first = rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).dispose(&stopped, &log, ended).await;
        assert!(first.is_ok() || refused(), "{case}: nothing stopped it, but {first:?}");
        for _ in 0..4 {
            if refused() { break; }
            let ended = pass(&stopped).await;
            assert!(ended.is_ok() || refused(), "{case}: nothing stopped it, but {ended:?}");
        }
        assert_eq!(refused(), step < SERIES, "{case}");
        for generation in 1..=SERIES {
            let expected = if generation <= step { GenerationState::Destroyed } else { GenerationState::Live };
            assert_eq!(keys.state(generation).await.unwrap(), expected, "{case}: key {generation}");
        }
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref());
        assert!(step == SERIES || records.finish_disposal(DATABASE, cell.passes.object_retirement()).await.unwrap().is_none(), "{case}: told as the end");

        let mut gone = false;
        for _ in 0..8 {
            gone = matches!(pass(&cell.key_retirement).await.unwrap_or_else(|error| panic!("{case}: {error:?}")),
                rtdb_erasure::DisposalProgress::Gone(_));
            if gone { break; }
        }
        assert!(gone, "{case}: the disposal never ends");
        for generation in 1..=SERIES {
            assert_eq!(keys.state(generation).await.unwrap(), GenerationState::Destroyed, "{case}: key {generation}");
        }
    }
}
