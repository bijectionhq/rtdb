//! What stands after an act of the writer stops between two durable steps. Each case runs one act over the same database,
//! stops one of its services at one step, and opens the database again on another node.

use std::fmt::Debug;
use std::sync::atomic::AtomicU64;

use rtdb_keys::{
    DataKey, GenerationState, KeyFailure, KeyRetirement, KeyService, Qualification, ServiceId,
    database_keys::DatabaseKeys, memory::LocalKeyService, names::KeyName,
};
use rtdb_value::error::{Anomaly, Result};

use super::*;

/// Why an act gave up. The cases ask only whether it did.
type Stopped = std::result::Result<(), String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Act {
    Flush,
    Park,
    Wake,
    FloorRaise,
    /// The collector's pass on another node, over three roots and a raised floor.
    Collect,
}

/// More steps than an act has. An act that passes this many never ends.
const MOST_STEPS: u64 = 2_000;

fn told(error: impl Debug) -> String { format!("{error:?}") }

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
            return Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.test/stopped", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Unavailable)), "stopped"));
        }
        self.keys.destroy_fixture_generation(generation).await
    }
}

#[async_trait::async_trait]
impl KeyService for StoppedKeyService {
    fn service_id(&self) -> ServiceId { self.keys.service_id() }

    fn entropy(&self) -> &dyn bijection_effects::Entropy { self.keys.entropy() }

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
    writer: Option<WriterCore>,
    receipts: Vec<Receipt>,
}

impl World {
    async fn before(act: Act) -> Self {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let mut receipts = Vec::new();
        for row in 1..=3_u8 {
            cell.at(i64::from(row) * 1_000_000);
            receipts.push(writer.apply_transaction(&put(row, i64::from(row), "committed")).await.unwrap());
            if row == 1 || matches!(act, Act::FloorRaise | Act::Collect) {
                writer.flush_writer().flush().await.unwrap().expect("live rows are due");
            }
        }
        let mut world = Self { cell, writer: Some(writer), receipts };
        match act {
            Act::Wake => {
                world.park().await.unwrap();
                drop(world.writer.take());
            }
            Act::Collect => world.raise_floor().await.unwrap(),
            Act::Flush | Act::Park | Act::FloorRaise => {}
        }
        world
    }

    async fn run(&mut self, act: Act) -> Stopped {
        match act {
            Act::Flush => self.seated().flush_writer().flush().await.map(drop).map_err(told),
            Act::Park => self.park().await,
            Act::Wake => self.wake().await,
            Act::FloorRaise => {
                self.raise_floor().await?;
                self.seated().flush_read().collect().await.map_err(told)
            }
            Act::Collect => self.collect(&self.cell.faulted_passes).await,
        }
    }

    fn seated(&mut self) -> &mut WriterCore { self.writer.as_mut().expect("the act begins with a writer") }

    async fn park(&mut self) -> Stopped {
        self.seated().seat_lifecycle().park_cold().await.map(drop).map_err(told)
    }

    async fn wake(&mut self) -> Stopped {
        self.writer = Some(self.cell.logs.writer(DATABASE, 1).await.map_err(told)?);
        Ok(())
    }

    async fn collect(&self, passes: &rtdb_erasure::ErasureStorage) -> Stopped {
        rtdb_erasure::Reclamation::over(passes, self.cell.observer_log()).with_retirement(&self.cell.key_retirement)
            .collect_db(DATABASE).await.map(drop).map_err(told)
    }

    /// Raises the restorable floor to the second row.
    async fn raise_floor(&mut self) -> Stopped {
        let kept = self.receipts[1].basis.position();
        self.seated().raise_floor(kept).await.map(drop).map_err(told)
    }

    /// Ends the node that ran the act, brings its services back, and opens the database on another node. Then compares the
    /// rows and the receipts, and commits and flushes once more.
    async fn check(mut self, act: Act, case: &str) {
        drop(self.writer.take());
        self.cell.faults.resume_writes();
        let mut writer = self.cell.writer(DATABASE, 2).await;

        let rows = super::super::visible_docs(&writer).await;
        let whole = self.receipts.len() as u64;
        assert_eq!(rows, whole, "{case}: a committed row is gone");
        for committed in self.receipts.iter().take(rows as usize) {
            let recorded = writer.writes().tx_status(&committed.key).await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
            assert_eq!((&recorded.basis, &recorded.system_time, &recorded.outcome),
                (&committed.basis, &committed.system_time, &committed.outcome), "{case}: a receipt changed");
        }

        self.cell.at(9_000_000);
        writer.apply_transaction(&put(9, 9, "after the stop")).await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        writer.flush_writer().flush().await.unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(super::super::visible_docs(&writer).await, rows + 1, "{case}");
        if act == Act::Collect {
            self.collect(&self.cell.passes).await.unwrap_or_else(|error| panic!("{case}: the next pass: {error}"));
            assert_eq!(super::super::visible_docs(&writer).await, rows + 1, "{case}: the next pass");
        }
    }
}

/// The bucket stops at each write of an act in turn until the act finishes without hitting the stop.
async fn stops_after_every_durable_step(act: Act) {
    for step in 0.. {
        let case = format!("{act:?}, the bucket stops after {step} writes");
        assert!(step < MOST_STEPS, "{case}");
        let mut world = World::before(act).await;
        world.cell.faults.stop_writes_after(step);
        let ended = world.run(act).await;
        let stopped = world.cell.faults.failures() > 0;
        assert!(stopped || ended.is_ok(), "{case}: nothing stopped it, but {ended:?}");
        world.check(act, &case).await;
        if !stopped {
            assert!(step > 0 || act != Act::Collect, "the pass has nothing to collect");
            break;
        }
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
    flush: Flush, park: Park, wake: Wake, floor_raise: FloorRaise, collect: Collect,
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
        let keys = DatabaseKeys::new(cell.keys.clone(), DATABASE, rtdb_catalog::page_names::database_id(DATABASE));
        for generation in 1..=SERIES { keys.create(generation).await.unwrap(); }
        let ended = cell.end(DATABASE).await;
        let (service, stopped) = StoppedKeyService::after(&cell.keys, step);
        let refused = || service.refused.load(Ordering::SeqCst) > 0;

        let mut now = 100_000_000_000;
        let mut pass = async |retirement: &KeyRetirement| {
            now += 100_000_000_000;
            cell.at(now);
            cell.past_lease();
            rtdb_erasure::Reclamation::over(&cell.passes, cell.observer_log()).with_retirement(retirement)
                .collect_disposed(DATABASE).await
        };
        let first = rtdb_erasure::Collector::over(&cell.passes, cell.observer_log()).dispose(&stopped, ended).await;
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
