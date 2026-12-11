//! SHARD-v2 R60 guard, lifted path by path (UNRUN; the fixtures follow `shard_erase.rs` and are guesses where marked): fork, restore and
//! declared loss of a database of more than one shard are refused, finally, with `rtdb.shard/restore-unsupported-sharded`,
//! until R60 wires the real path. At N = 1 the same calls are unchanged.
#![cfg(feature = "hosted")]

mod fixtures;

use std::{num::NonZeroU32, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName}};
use rtdb_value::{labels::DecisionVisibility, timestamp::Timestamp};
use uuid::Uuid;

use fixtures::placed_cell::PlacedCell;

const DATABASE: Uuid = Uuid::from_u128(0x5348_4152_4452_3630);
const CHILD: Uuid = Uuid::from_u128(0x5348_4152_4452_3631);
const REFUSED: &str = "rtdb.shard/restore-unsupported-sharded";

fn define() -> adapter::Mutation {
    adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "rows").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    })
}

/// A database with one flushed definition (guess: enough for a root a fork can inherit), at N = 1.
async fn flushed(clock: &Arc<AtomicI64>) -> (PlacedCell, rtdb_writer::WriterHandle, Timestamp) {
    let cell = PlacedCell::new({
        let clock = Arc::clone(clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.store(105, Ordering::SeqCst);
    let (receipt, _) = writer.adapter_submit(
        epoch, [4; 32], adapter::Submit {
            database_id, retry_key: vec![1; 16], guards: vec![], ops: vec![define()], alternative: None, within: None,
        },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    writer.flush().await.unwrap();
    (cell, writer, receipt.system_time)
}

fn refused<T: std::fmt::Debug>(result: rtdb_value::error::Result<T>) {
    let error = result.unwrap_err();
    assert_eq!(error.code.name, REFUSED, "{error:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_restore_and_declared_loss_of_a_database_of_shards_are_refused() {
    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, defined) = flushed(&clock).await;

    // N = 1 is unchanged: the fork root is chosen, and its checkpoint is the durable point a loss would continue.
    let basis = writer.fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let durable = basis.parent.clone();

    // A database of one shard holds no shard record past its durable point (guess: the fixture's tail is readable).
    writer.refuse_sharded_since(logkeeper_contract::Lsn(durable.through.0)).await.expect("N = 1 has no shard record in its tail");

    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
        start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
    }]).await.unwrap();

    refused(writer.fork_root(CHILD, ForkFrom::Head).await);
    refused(writer.fork_point(defined).await);
    // SHARD-v2 R60 §4: a restore in place now runs across every owner. Nothing is later than the definition, so it undoes nothing
    // (guess: the split's records take no time). Keeping the undone head is a fork of a database of shards: still refused.
    let restored = writer.restore_to(defined, None).await.expect("a restore of a database of shards runs through its runtime");
    assert_eq!(restored.cap, defined);
    refused(writer.restore_to(defined, Some("kept".to_owned())).await);
    refused(writer.fork_lost(&durable, CHILD, defined).await);
    // G1: a retained root flushes and publishes on the one appender's own writer, so it refuses at N > 1 too.
    refused(writer.retained_root(None).await);
    // G2: the durable point `durable` is the N = 1 checkpoint taken before the split, whose root names no placement. The
    // split's `Place` is in the log past it, so the tail scan alone refuses the loss that would orphan the shard databases.
    refused(writer.refuse_sharded_since(logkeeper_contract::Lsn(durable.through.0)).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_of_a_database_of_one_shard_is_unchanged() {
    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, defined) = flushed(&clock).await;
    // Guess: a restore to the definition's own time is accepted at N = 1, as `host/tests/cell.rs` restores are.
    let restored = writer.restore_to(defined, None).await.unwrap();
    assert_eq!(restored.cap, defined);
}


/// The last restore marker `DATABASE`'s head publishes, by its marker position: the low word of the named incarnation generation a
/// head read reports (round 54). `None` before any restore.
async fn last_marker(cell: &PlacedCell) -> Option<u64> {
    let log = cell.logs().observer(DATABASE);
    let observed = log.observe_head().await.unwrap();
    observed.last_restore(&log.db).unwrap().map(|restore| restore.marker_position())
}

/// SHARD-v2 R60 §4, round 54 (UNRUN; fixture guessed: a second definition at a later time is a batch the restore undoes): a restore
/// of a database of shards that undoes a batch publishes the restore marker of home's `Restored`, as N = 1's does, so the named
/// incarnation generation's low word advances.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_of_a_database_of_shards_publishes_its_marker_and_advances_the_incarnation() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.store(300, Ordering::SeqCst);
    let later = adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "later").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    writer.adapter_submit(
        epoch, [5; 32], adapter::Submit { database_id, retry_key: vec![2; 16], guards: vec![], ops: vec![later], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    let before = last_marker(&cell).await;

    let restored = writer.restore_to(defined, None).await.expect("a restore of a database of shards runs through its runtime");
    assert_eq!(restored.cap, defined);
    let after = last_marker(&cell).await.expect("the restore of shards publishes its marker");
    assert!(before.is_none_or(|before| after > before), "the incarnation's low word advances");
}

/// SHARD-v2 R60 §2 L1–L6, S4, S7, round 54 (UNRUN; fixture guessed: replacing the keepers leaves the shard database's segment
/// without a quorum, which a declared loss requires, while home's writer reseats; the evidence names the replaced keepers): an owner
/// declared lost while home survives restores the whole database in place to the loss's cut, its successor continues the shard
/// under a new epoch, the receipt names the cut, the undone interval and the cause, and the incarnation generation advances.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_owner_loss_restores_the_database_in_place_and_advances_the_incarnation() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, _defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    writer.flush().await.unwrap();
    let before = last_marker(&cell).await;
    cell.logs().replace_keepers(200);
    let successor = Uuid::from_u128(0x5348_4152_4452_3632);
    let evidence = logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
        statement: bytes::Bytes::from_static(b"terminated by the operator"),
    };

    let restored = writer.declare_owners_lost(vec![rtdb_shard::OwnerLoss { shard: ShardId(1), successor, evidence }]).await
        .expect("an owner's loss restores the database of shards in place");
    let (cut, _) = restored.cut.expect("the receipt names the cut");
    let (after_cut, through, _) = restored.undone.clone().expect("the receipt names the undone interval");
    assert_eq!(after_cut, cut);
    assert!(through > cut, "the Restored record lies above the cut");
    assert!(matches!(restored.causes.as_slice(), [rtdb_history::lineage::Cause::OwnerLost { shard: 1, successor: named, .. }] if *named == successor));
    let after = last_marker(&cell).await.expect("the loss's restore publishes its marker");
    assert!(before.is_none_or(|before| after > before), "the incarnation's low word advances");
}
