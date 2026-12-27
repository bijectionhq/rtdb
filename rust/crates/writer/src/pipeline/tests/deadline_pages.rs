//! The sweep of the superseded pages of the deadline index, over a seated writer's head.

use std::{collections::BTreeMap, sync::atomic::{AtomicU64, Ordering}, time::Duration};

use logkeeper_effects::{Monotonic, Pause, Tick};
use logkeeper_contract::{Lsn};
use rtdb_history::row_deadline::{Edit, RowAddress, Slots};
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_log::deadline::{RowDeadlineAppend};
use rtdb_row_deadline_store::{PageSweep, RowDeadlineIndex};
use rtdb_store::register::Db;
use rtdb_value::{coord::Version, error::{Result, Retry}, id::TableRef};
use uuid::Uuid;

use super::*;

struct Clock { origin: Tick, minutes: AtomicU64 }

impl Clock {
    fn new() -> Self { Self { origin: Tick::from_std(tokio::time::Instant::now().into_std()), minutes: AtomicU64::new(0) } }

    fn pass(&self, minutes: u64) { self.minutes.fetch_add(minutes, Ordering::Relaxed); }
}

impl Monotonic for Clock {
    fn now(&self) -> Tick { self.origin.saturating_add(Duration::from_secs(60 * self.minutes.load(Ordering::Relaxed))) }
    fn sleep_until(&self, _: Tick) -> Pause<'_> { Box::pin(std::future::ready(())) }
    fn yield_now(&self) -> Pause<'_> { Box::pin(std::future::ready(())) }
    fn cooperate(&self) -> Pause<'_> { Box::pin(std::future::ready(())) }
}

fn row(key: &[u8]) -> RowAddress { RowAddress { table: TableRef::new("public", "holds"), row_key: key.to_vec() } }

fn armed(event: u128) -> Slots {
    let mut slots = Slots::default();
    slots.edit("expire", Edit::Set { at_micros: 5_000 }, || Uuid::from_u128(event)).unwrap();
    slots
}

/// The roots of one row armed again and again, with a checkpoint of the first state.
struct History { superseded: RowDeadlineRoots, live: RowDeadlineRoots }

async fn history(index: &RowDeadlineIndex<'_>) -> History {
    let set = |event| BTreeMap::from([(row(b"a"), armed(event))]);
    let first = index.stage_rows(RowDeadlineRoots::default(), set(1)).await.unwrap();
    let checkpointed = index.record_interest_cut(first, Version(3)).await.unwrap();
    let superseded = index.stage_rows(checkpointed, set(2)).await.unwrap();
    let live = index.stage_rows(superseded, set(3)).await.unwrap();
    History { superseded, live }
}

async fn checkpoint(index: &RowDeadlineIndex<'_>, live: RowDeadlineRoots) -> Result<Slots> {
    let (at, roots) = index.interest_cut(live, Version(9)).await?.unwrap();
    assert_eq!(at, Version(3));
    index.slots(roots, &row(b"a")).await
}

#[tokio::test]
async fn the_sweep_frees_a_superseded_page_and_keeps_the_head_and_its_checkpoint() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let index = RowDeadlineIndex::new(&objects, &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let History { superseded, live } = history(&index).await;
    log.compare_row_deadline_roots(log.head().await.unwrap(), live).await.unwrap();

    let (sweep, clock) = (PageSweep::default(), Clock::new());
    sweep.beat(&index, &log, &clock).await.unwrap();
    clock.pass(4);
    sweep.beat(&index, &log, &clock).await.unwrap();
    assert_eq!(index.slots(superseded, &row(b"a")).await.unwrap(), armed(2), "a reader of an older head has its time");
    // Staged after the listing, so this round does not know it.
    let staged = index.stage_rows(live, BTreeMap::from([(row(b"b"), armed(4))])).await.unwrap();
    clock.pass(2);
    sweep.beat(&index, &log, &clock).await.unwrap();

    // A slower reader is told to come again, and never that the row has no deadline.
    let slow = index.slots(superseded, &row(b"a")).await.unwrap_err();
    assert_eq!(slow.code.name, rtdb_row_deadline_store::errors::PAGE_MISSING.name);
    assert!(matches!(slow.retry(), Retry::Later));
    assert_eq!(index.slots(live, &row(b"a")).await.unwrap(), armed(3));
    assert_eq!(index.slots(staged, &row(b"b")).await.unwrap(), armed(4));
    assert_eq!(checkpoint(&index, live).await.unwrap(), armed(1));
}

/// A page missing under the head that the reader took is lost, and a repeat does not help. Once the head moved, the reader comes
/// again.
#[tokio::test]
async fn a_page_missing_under_an_unmoved_head_is_damage() {
    use rtdb_row_deadline_store::errors::{PAGE_LOST, PAGE_MISSING};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let index = || RowDeadlineIndex::new(&objects, &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let lost = RowDeadlineRoots { slots: Some([9; 32]), fired: None };
    let seen = log.compare_row_deadline_roots(log.head().await.unwrap(), lost).await.unwrap().version;

    let damaged = index().over(&log, seen.into()).slots(lost, &row(b"a")).await.unwrap_err();
    assert_eq!(damaged.code, PAGE_LOST);
    assert!(!matches!(damaged.retry(), Retry::Later));
    assert!(damaged.context.contains_key("key"), "the error names the object");
    assert_eq!(PageSweep::default().beat(&index(), &log, &Clock::new()).await.unwrap_err().code, PAGE_LOST);

    log.compare_row_deadline_roots(log.head().await.unwrap(), RowDeadlineRoots::default()).await.unwrap();
    let superseded = index().over(&log, seen.into()).slots(lost, &row(b"a")).await.unwrap_err();
    assert_eq!(superseded.code, PAGE_MISSING);
    assert!(matches!(superseded.retry(), Retry::Later));
}

#[tokio::test]
async fn an_undecided_append_or_an_unread_root_deletes_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let log = cell.logs.observer(DATABASE);
    let objects = writer.options.row_deadline_store.clone().unwrap();
    let index = RowDeadlineIndex::new(&objects, &writer.options.memory, log.db.cell.as_str(), Db(DATABASE));
    let History { superseded, live } = history(&index).await;
    log.compare_row_deadline_roots(log.head().await.unwrap(), live).await.unwrap();

    let (sweep, clock) = (PageSweep::default(), Clock::new());
    sweep.beat(&index, &log, &clock).await.unwrap();
    clock.pass(6);
    let next = index.stage_rows(live, BTreeMap::from([(row(b"b"), armed(4))])).await.unwrap();
    let append = RowDeadlineAppend::new(Lsn(u64::MAX), [1; 32], next).unwrap();
    let reserved = log.reserve_row_deadline_append(log.head().await.unwrap(), append).await.unwrap();
    sweep.beat(&index, &log, &clock).await.unwrap();
    assert_eq!(index.slots(superseded, &row(b"a")).await.unwrap(), armed(2));

    log.cancel_unwritten_row_deadline_append(reserved, append).await.unwrap();
    // The head names a root that is not stored. The next owner knows nothing of the round.
    let (next_owner, unread) = (PageSweep::default(), RowDeadlineRoots { slots: live.slots, fired: Some([9; 32]) });
    log.compare_row_deadline_roots(log.head().await.unwrap(), unread).await.unwrap();
    assert!(next_owner.beat(&index, &log, &clock).await.is_err());
    assert!(sweep.beat(&index, &log, &clock).await.is_err(), "the first round holds its listing and deletes nothing");
    assert_eq!(index.slots(superseded, &row(b"a")).await.unwrap(), armed(2));

    log.compare_row_deadline_roots(log.head().await.unwrap(), live).await.unwrap();
    next_owner.beat(&index, &log, &clock).await.unwrap();
    clock.pass(6);
    next_owner.beat(&index, &log, &clock).await.unwrap();
    assert!(index.slots(superseded, &row(b"a")).await.is_err(), "the next owner frees what the last one left");
    assert_eq!(checkpoint(&index, live).await.unwrap(), armed(1));
}
