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
