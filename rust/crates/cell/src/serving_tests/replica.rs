use std::time::Duration;

use rtdb_effects::system::monotonic;
use rtdb_domain::scope::ScopeTagColumn;
use rtdb_tx::transact::{CatalogEffect, Cell as TxCell, Declaration, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{id::{EntityId, TableRef}, timestamp::Timestamp, value::Value};
use rtdb_writer::WriterHandle;
use rtdb_erase_ledger::{erase_ledger::MaskingMarks, masking_mark::MaskingMarkRegisters};
use uuid::Uuid;

use std::sync::Arc;

use rtdb_database::replica::ReplicaHandle;
use logkeeper_effects::{Monotonic, Tick};
use crate::test_support::hosted_cell::{HostedCell, lose_erase_entry};

const DATABASE: Uuid = Uuid::from_u128(7);

fn notes() -> TableRef {
    TableRef::new("public", "notes")
}

fn request(key: u8, then: impl Into<Effects>) -> GuardedWrite {
    GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(), key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
        require: vec![], window: Window::default(), guards: vec![], then: then.into(), otherwise: Effects::default(),
        requires: vec![],
    }
}

fn put(key: u8, id: i64, label: u8) -> GuardedWrite {
    request(key, RowEffect::Put {
        table: notes(),
        rows: vec![Row {
            id: EntityId::Integer(id), valid: None,
            cells: [
                ("title".into(), TxCell::Value(Value::Utf8(format!("note {id}")))),
                ("label".into(), TxCell::Value(Value::Binary(vec![label]))),
            ].into(),
        }],
        if_absent: false,
    })
}

async fn cell() -> HostedCell {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    cell.create(DATABASE).await;
    cell
}

/// A replica following `DATABASE` from a read-only seat of `cell`, which it drives itself.
async fn follow(cell: &HostedCell) -> (WriterHandle, Arc<()>, ReplicaHandle) {
    let reader = cell.reader(DATABASE).await;
    let owner = Arc::new(());
    let seed = reader.assign_follower(&owner).await.unwrap();
    (reader, owner, ReplicaHandle::spawn(seed, monotonic()).await.unwrap())
}

fn within(duration: Duration) -> Tick {
    monotonic().now().saturating_add(duration)
}

/// The process's clock, which a test sets ahead.
struct Ahead(Arc<dyn Monotonic>, std::sync::atomic::AtomicU64);

impl Monotonic for Ahead {
    fn now(&self) -> Tick {
        self.0.now().saturating_add(Duration::from_secs(self.1.load(std::sync::atomic::Ordering::SeqCst)))
    }
    fn sleep_until(&self, until: Tick) -> logkeeper_effects::Pause<'_> {
        Box::pin(async move { while self.now() < until { self.0.sleep(Duration::from_millis(5)).await; } })
    }
    fn yield_now(&self) -> logkeeper_effects::Pause<'_> { self.0.yield_now() }
    fn cooperate(&self) -> logkeeper_effects::Pause<'_> { self.0.cooperate() }
    fn through_suspend(&self) -> Option<Duration> { self.0.through_suspend() }
}

#[tokio::test]
async fn a_replica_that_reads_no_log_drops_its_rows_in_ten_minutes_however_often_it_is_asked() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, 0)).await.unwrap();
    let clock = Arc::new(Ahead(monotonic(), Default::default()));
    let reader = cell.reader(DATABASE).await;
    let owner = Arc::new(());
    let seed = reader.assign_follower(&owner).await.unwrap();
    let replica = ReplicaHandle::spawn(seed, Arc::clone(&clock) as Arc<dyn Monotonic>).await.unwrap();

    let _successor = cell.writer(DATABASE, 2).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        while !replica.applied().ended { tokio::time::sleep(Duration::from_millis(5)).await; }
    }).await.expect("the fenced replica ends");
    assert!(replica.progress().await.expect("it still answers the prefix it holds").ended, "which is no head of the writer");

    clock.1.store(601, std::sync::atomic::Ordering::SeqCst);
    let closed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Err(error) = replica.progress().await { return error; }
        }
    }).await.expect("commands do not keep the rows");
    assert_eq!(closed.code.name, "rtdb/replica-closed");
    assert!(replica.applied().ended && replica.head().is_err());
}

/// Marks of `DATABASE` that stand at no erase, beside the ones that its writer raises.
async fn unraised(cell: &HostedCell) -> rtdb_store::register::RegisterStore {
    let marks = rtdb_store::register::RegisterStore::in_memory();
    MaskingMarkRegisters::new(&marks)
        .open_masking_mark(cell.storage().domain_name(), rtdb_store::register::Db(DATABASE)).await.unwrap();
    marks
}

/// A read-only seat that reads `marks`: an erase is unpublished for it until the test marks it there.
async fn reader_of(cell: &HostedCell, marks: &rtdb_store::register::RegisterStore) -> WriterHandle {
    let masking = MaskingMarks::new(
        marks.clone(), cell.storage().domain_name().to_owned(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
    );
    let storage = cell.storage().reattached(|ports| ports.masking_marks = Some(masking));
    cell.logs().with_storage(storage).reader(DATABASE).await.unwrap()
}

async fn follow_marks(cell: &HostedCell, marks: &rtdb_store::register::RegisterStore, clock: Arc<dyn Monotonic>) -> (WriterHandle, Arc<()>, ReplicaHandle) {
    let reader = reader_of(cell, marks).await;
    let owner = Arc::new(());
    let seed = reader.assign_follower(&owner).await.unwrap();
    (reader, owner, ReplicaHandle::spawn(seed, clock).await.unwrap())
}

fn erase(key: u8, id: i64) -> GuardedWrite {
    request(key, RowEffect::Erase { table: notes(), ids: vec![EntityId::Integer(id)], permit_digest: None })
}

#[tokio::test]
async fn a_replica_answers_at_its_cut_before_an_erase_until_its_masks_hold_the_erase() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, 0)).await.unwrap();
    let marks = unraised(&cell).await;
    let (_reader, _owner, replica) = follow_marks(&cell, &marks, monotonic()).await;

    cell.pass_writes();
    let erased = writer.transact(erase(2, 1)).await.unwrap().basis.position();
    let folded = replica.progress().await.unwrap().cut;
    assert_eq!(folded.position(), erased, "it folded the erase");
    let before = replica.applied().cut_position();
    assert!(0 < before && before < erased, "and shows no cut that holds it: {before}");
    assert_eq!(replica.admitted(erased, within(Duration::from_millis(200))).await.err().unwrap().code.name, "rtdb/basis-ahead");
    replica.admitted(before, within(Duration::from_millis(200))).await.unwrap();

    lose_erase_entry(&marks, cell.storage().domain_name(), DATABASE, erased).await;
    let head = replica.admitted(erased, within(Duration::from_secs(20))).await.expect("no reader and no record wakes it");
    assert!(head.snapshot().lineage_erasures().hold_erase_at(&[], erased));
}

#[tokio::test]
async fn a_replica_that_opens_over_an_erase_without_a_mask_shows_no_cut() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, 0)).await.unwrap();
    cell.pass_writes();
    let erased = writer.transact(erase(2, 1)).await.unwrap().basis.position();
    let marks = unraised(&cell).await;
    let (_reader, _owner, replica) = follow_marks(&cell, &marks, monotonic()).await;
    assert_eq!(replica.head().err().unwrap().code.name, "rtdb/follower-unavailable");
    let reader = reader_of(&cell, &marks).await;
    assert_eq!(reader.replayed_head().await.err().unwrap().code, rtdb_writer::errors::ERASE_UNFINISHED);

    lose_erase_entry(&marks, cell.storage().domain_name(), DATABASE, erased).await;
    replica.admitted(erased, within(Duration::from_secs(20))).await.unwrap();
    reader.replayed_head().await.unwrap();
}

/// The cut before the erase holds rows that the erase took. Reads of the log make it no younger.
#[tokio::test]
async fn a_replica_that_waits_for_the_mask_of_an_erase_drops_its_rows_in_ten_minutes() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    writer.transact(put(1, 1, 0)).await.unwrap();
    let clock = Arc::new(Ahead(monotonic(), Default::default()));
    let (_reader, _owner, replica) = follow_marks(&cell, &unraised(&cell).await, Arc::clone(&clock) as Arc<dyn Monotonic>).await;
    cell.pass_writes();
    let erased = writer.transact(erase(2, 1)).await.unwrap().basis.position();
    assert_eq!(replica.progress().await.unwrap().cut.position(), erased);

    clock.1.store(400, std::sync::atomic::Ordering::SeqCst);
    replica.progress().await.expect("it still reads its log");
    clock.1.store(601, std::sync::atomic::Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), async {
        while !replica.applied().ended { tokio::time::sleep(Duration::from_millis(5)).await; }
    }).await.expect("the replica ends");
    assert!(replica.head().is_err());
}

#[tokio::test]
async fn promote_ends_the_replica_and_returns_the_follower_by_value() {
    let cell = cell().await;
    let (_reader, _owner, handle) = follow(&cell).await;
    let sibling = handle.clone();

    let follower = handle.promote().await.unwrap();
    assert_eq!(follower.position(), sibling.applied().position);

    let err = sibling.progress().await.unwrap_err();
    assert_eq!(err.code.name, "rtdb/replica-closed");
}

#[tokio::test]
async fn a_follower_serves_a_read_at_its_admitted_cut_once_it_applied_the_min_cut() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(put(1, 1, 0)).await.unwrap();
    let (_reader, _owner, replica) = follow(&cell).await;

    let second = writer.transact(put(2, 2, 0)).await.unwrap();
    // No reader drives the replica: it follows the log itself, and admits the read once it applied the min cut.
    let head = replica.admitted(second.basis.position(), within(Duration::from_secs(10))).await.unwrap();
    assert!(head.cut().basis.position() >= second.basis.position());
    assert!(head.cut().basis.position() > first.basis.position());
    assert!(replica.applied().admits(second.basis.position()));
}

#[tokio::test]
async fn a_follower_serves_a_database_with_visibility_history() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    let declared = request(1, CatalogEffect::Declare {
        table: notes(), change: Declaration::Visibility(ScopeTagColumn { column: "label".into() }),
    });
    writer.transact(declared).await.unwrap();
    let labelled = writer.transact(put(2, 1, 7)).await.unwrap();
    let (_reader, _owner, replica) = follow(&cell).await;

    let head = replica.admitted(labelled.basis.position(), within(Duration::from_secs(10))).await.unwrap();
    assert!(head.meta.has_visibility_history(), "the follower folds the table's visibility rule");
    assert!(head.cut().basis.position() >= labelled.basis.position());
    assert!(replica.head().is_ok(), "a labelled database is served, not refused");
}

#[tokio::test]
async fn a_follower_refuses_a_read_whose_min_cut_lies_above_its_admitted_cut() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    let written = writer.transact(put(1, 1, 0)).await.unwrap();
    let (_reader, _owner, replica) = follow(&cell).await;
    let applied = replica.admitted(written.basis.position(), within(Duration::from_secs(10))).await.unwrap();

    let unwritten = applied.cut().basis.position() + 1;
    let refused = replica.admitted(unwritten, monotonic().now()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::errors::BASIS_AHEAD);
    assert_eq!(refused.retry(), rtdb_value::error::Retry::Later, "a follower behind the min cut is retried, never answered below it");
    assert_eq!(refused.context.get("min-cut").and_then(|cut| cut.as_u64()), Some(unwritten));
}

/// A pool node that keeps claims until it is told to refuse them.
struct Claims(std::sync::atomic::AtomicBool);

impl rtdb_log::served::PoolClaims for Claims {
    fn keep(
        &self, _: Uuid, _: logkeeper_contract::SegmentId, _: logkeeper_contract::Lsn,
    ) -> logkeeper_contract::BoxFuture<'_, rtdb_value::error::Result<()>> {
        Box::pin(async move {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::SERVED_CLAIMS, "refused"));
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn a_replica_never_shows_a_position_whose_claim_was_refused_even_once_it_ended() {
    let cell = cell().await;
    let writer = cell.writer(DATABASE, 1).await;
    let first = writer.transact(put(1, 1, 0)).await.unwrap();
    let claims = Arc::new(Claims(std::sync::atomic::AtomicBool::new(false)));
    let observer = cell.logs().observer_pool();
    let log = rtdb_log::PoolLog::new(
        Arc::new(cell.logs().handle(9)), cell.logs().verifier(), observer.limits, observer.scope.clone(),
    ).with_claims(
        rtdb_log::served::ClaimKeeper::Pool(Arc::clone(&claims) as Arc<dyn rtdb_log::served::PoolClaims>),
    ).database(DATABASE);
    let head = log.head().await.unwrap();
    let reader = Arc::new(cell.storage().reader_at_head(log, head, cell.store().as_ref()).await.unwrap());
    let handle = rtdb_database::DatabaseHandle::follow(reader).await.unwrap();
    assert!(handle.caught_up_follower_head().await.unwrap().cut().basis.position() >= first.basis.position());

    claims.0.store(true, std::sync::atomic::Ordering::SeqCst);
    let second = writer.transact(put(2, 2, 0)).await.unwrap();
    let folded = handle.follower_progress().await.unwrap().cut;
    assert!(folded.position() >= second.basis.position(), "the replica folded the commit");
    assert!(handle.follower_head().unwrap().cut().basis.position() < second.basis.position());
    let stale = handle.caught_up_follower_head().await.unwrap_err();
    assert_eq!(stale.code, rtdb_value::errors::BASIS_AHEAD, "a read of the log head is refused, not answered below it");

    let _successor = cell.writer(DATABASE, 2).await;
    tokio::time::timeout(Duration::from_secs(30), handle.follower_end()).await.expect("the fenced replica ends");
    assert!(handle.follower_ended());
    assert!(handle.follower_head().unwrap().cut().basis.position() < second.basis.position(), "the end shows no unclaimed position");
}
