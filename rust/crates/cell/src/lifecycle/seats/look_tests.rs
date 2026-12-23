//! A seat reads the way to its records before its seal replaces the head.

use std::sync::atomic::{AtomicI64, Ordering};

use logkeeper_contract::effects::Tick;
use rtdb_cell_due::due_store::DueStore;
use rtdb_effects::{Effects, deterministic::{DeterministicEffects, FaultPlan, Seed}};
use rtdb_fold_persisted::{BaseHead, HeadExtension, history::DbHead};
use rtdb_history::admission::SchemaInventory;
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{OpenerInterpreters, errors::GENESIS_MISSING};
use uuid::Uuid;

use super::{*, loss::tests::acknowledge, movement::tests::TestDatabases};
use crate::{residency::Residency, test_support::hosted_cell::HostedCell};

/// The pinned Logkeeper gives an empty copy up by age, also where it is the only way to records that no root covers. Set this to
/// `false` with the pin that keeps such a copy until its key is retired.
const EMPTY_COPY_EXPIRES: bool = true;

/// The keepers' default.
const EXPIRY: Duration = Duration::from_secs(6 * 60 * 60);

const DB: Db = Db(Uuid::from_u128(0x70c));

fn seats(cell: &HostedCell, databases: TestDatabases) -> Seats {
    Seats::new(SeatsParts {
        cell: Cell::new("cell"), pool: Pool::new("pool"), node: NodeId::new("node-2"), me: [2; 32],
        own: cell.logs().observer_pool(), databases: Arc::new(databases),
        registers: DueStore::in_memory(), residency: Arc::new(Residency::new(8, 4)),
    })
}

fn absent(hot: &Versioned<Head>) -> Permit {
    let Head::Hot { writer, .. } = &hot.value else { panic!("the head is Hot") };
    Permit::Absent { version: hot.version.0, writer: *writer }
}

/// A database whose one commit no root covers, on keepers in simulated time.
struct Simulated {
    effects: Effects,
    start: Tick,
    wall: Arc<AtomicI64>,
    cell: HostedCell,
    log: DatabaseLog,
    seats: Seats,
}

impl Simulated {
    async fn acknowledged(effects: Effects) -> Self {
        let (start, wall) = (effects.monotonic().now(), Arc::new(AtomicI64::new(1)));
        let clock = Arc::clone(&wall);
        let cell = HostedCell::simulated(Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))), &effects).with_scoped_heads();
        cell.create(DB.0).await;
        let writer = cell.writer(DB.0, 1).await;
        acknowledge(&writer).await;
        drop(writer);
        let (log, seats) = (cell.logs().observer(DB.0), seats(&cell, TestDatabases::of(&cell)));
        Self { effects, start, wall, cell, log, seats }
    }

    async fn pass(&self, time: Duration) {
        self.effects.monotonic().sleep(time).await;
        let elapsed = self.effects.monotonic().now().saturating_duration_since(self.start);
        let at = i64::try_from(elapsed.as_micros()).unwrap();
        self.wall.store(at, Ordering::SeqCst);
        self.cell.set_keeper_interval(at, at + 1);
    }

    /// Repeats `attempt` until the keepers judge the last writer silent. A missing genesis is an answer.
    async fn settled<T>(&self, attempt: impl AsyncFn() -> Result<T>) -> Result<T> {
        let mut last = None;
        for _ in 0..100 {
            match attempt().await {
                Err(refused) if refused.code != GENESIS_MISSING => last = Some(refused),
                answer => return answer,
            }
            self.pass(Duration::from_millis(50)).await;
        }
        panic!("the last writer never fell silent: {last:?}")
    }

    /// An open that stops between its seal and its first record.
    async fn stopped_open(&self) -> Result<u64> {
        self.settled(async || {
            let hot = self.log.observe_head().await.unwrap().head;
            let standing = Standing::read_live(&self.log, &hot).await?;
            self.seats.seal_unopened(DB, hot.version.0, absent(&hot), &standing).await
        }).await
    }

    async fn open(&self) -> Result<SealOutcome> {
        self.settled(async || {
            let hot = self.log.observe_head().await.unwrap().head;
            let standing = Standing::read_live(&self.log, &hot).await?;
            self.seats.seat(DB, hot.version.0, absent(&hot), 0, &standing).await
        }).await
    }

    fn assert_opened(&self, opened: Result<SealOutcome>, acknowledged: Lsn) {
        let SealOutcome::Sealed { lsn, .. } = opened.expect("the database opens") else { panic!("the seat is sealed") };
        assert!(lsn >= acknowledged.0, "the commit is below the new segment");
        assert!(self.seats.held(DB).is_some());
    }

    /// Every open above `acknowledged` is refused with the head as it is, for as long as an empty copy expires.
    async fn assert_kept(&self, acknowledged: Lsn) {
        let before = self.log.observe_head().await.unwrap().head;
        let opened = self.open().await;
        if !EMPTY_COPY_EXPIRES { return self.assert_opened(opened, acknowledged); }
        assert_eq!(opened.err().expect("the way down is gone").code, GENESIS_MISSING);
        assert_eq!(self.stopped_open().await.unwrap_err().code, GENESIS_MISSING);
        assert_eq!(self.log.observe_head().await.unwrap().head, before, "the head is untouched");
        assert!(self.seats.held(DB).is_none());
    }
}

fn simulate(seed: u64, case: impl AsyncFnOnce(Simulated)) {
    let runtime = DeterministicEffects::new(Seed(seed), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async { case(Simulated::acknowledged(effects).await).await });
}

#[test]
fn an_open_after_one_that_stopped_before_its_first_record_reads_every_commit() {
    simulate(0x15a1, async |database| {
        database.stopped_open().await.unwrap();
        let acknowledged = database.log.observe_head().await.unwrap().head.value.recorded();
        assert!(acknowledged >= Lsn(1));
        let opened = database.open().await;
        database.assert_opened(opened, acknowledged);
    });
}

#[test]
fn a_head_with_the_last_copy_of_a_genesis_is_not_replaced() {
    simulate(0x15a2, async |database| {
        database.stopped_open().await.unwrap();
        let acknowledged = database.log.observe_head().await.unwrap().head.value.recorded();
        database.pass(EXPIRY + Duration::from_secs(60)).await;
        database.assert_kept(acknowledged).await;
    });
}

#[test]
fn opens_that_stop_for_longer_than_an_empty_copy_lives_end_in_a_refusal() {
    for seed in 0x15a3..0x15a7 {
        simulate(seed, async |database| {
            database.stopped_open().await.unwrap();
            let acknowledged = database.log.observe_head().await.unwrap().head.value.recorded();
            for _ in 0..6 {
                database.pass(EXPIRY / 3).await;
                let stopped = database.stopped_open().await;
                if !EMPTY_COPY_EXPIRES { stopped.unwrap(); }
            }
            database.assert_kept(acknowledged).await;
        });
    }
}

/// A build that reads none of the schemas that the database has admitted.
struct OlderBuild;

impl HeadExtension for OlderBuild {
    fn inventory(&self) -> Result<SchemaInventory> { Ok(SchemaInventory::default()) }

    fn open(&self, snapshots: &rtdb_history::Entry, inventory: &SchemaInventory, frontier: rtdb_value::coord::Version) -> Result<DbHead> {
        BaseHead.open(snapshots, inventory, frontier)
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<rtdb_history::Entry> {
        BaseHead.checkpoint(head, inventory)
    }
}

#[tokio::test]
async fn a_build_that_cannot_read_the_schemas_leaves_the_head_to_another_node() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
    cell.create(DB.0).await;
    let writer = cell.writer(DB.0, 1).await;
    acknowledge(&writer).await;
    drop(writer);
    let older = OpenerInterpreters { head: &OlderBuild, ..OpenerInterpreters::aligned() };
    let seats = seats(&cell, TestDatabases::of(&cell).with_interpreters(older));
    let log = cell.logs().observer(DB.0);
    let before = log.observe_head().await.unwrap().head;
    let standing = Standing::read_live(&log, &before).await.unwrap();
    let refused = seats.seat(DB, before.version.0, absent(&before), 0, &standing).await.err().expect("the build reads no schema");
    assert_eq!(refused.code, rtdb_value::errors::BEHIND_SCHEMA, "{refused}");
    assert_eq!(log.observe_head().await.unwrap().head, before, "the head is untouched");
    assert!(seats.held(DB).is_none());
}
