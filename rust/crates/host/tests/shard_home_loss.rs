//! SHARD-v2 R60 §2 H1–H5, §6 RV2, S5; R60 P1 §4 "D′: u = C" (UNRUN; the fixtures follow `shard_lifecycle_guard.rs` and are guesses
//! where marked): the declared loss of the home of a database of two shards composes its successor `D′` at one shard, at the cut
//! `C` of home's durable checkpoint.
#![cfg(feature = "hosted")]

mod fixtures;

use std::{num::NonZeroU32, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_fold_persisted::placed_roots::{ColdRoot, ForkCut};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName}};
use rtdb_value::{labels::DecisionVisibility, timestamp::Timestamp};
use uuid::Uuid;

use fixtures::placed_cell::PlacedCell;

const DATABASE: Uuid = Uuid::from_u128(0x5348_4152_4452_3730);
const SUCCESSOR: Uuid = Uuid::from_u128(0x5348_4152_4452_3731);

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

/// A database of two shards, shard 1 holding the second quarter of the cells, flushed and checkpointed with home's root of roots
/// listing shard 1's root (guess: `flush` publishes the root of roots and its checkpointed root object).
async fn split_and_flushed(clock: &Arc<AtomicI64>) -> (PlacedCell, rtdb_writer::WriterHandle) {
    let cell = PlacedCell::new({
        let clock = Arc::clone(clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(
        epoch, [4; 32], adapter::Submit { database_id, retry_key: vec![1; 16], guards: vec![], ops: vec![define()], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]).await.unwrap();
    writer.flush().await.unwrap();
    (cell, writer)
}

/// H1–H5 end to end: the lost home's reader composes `D′` from home's checkpoint and the surviving shard 1, which a transient seat
/// fenced and flushed to `C`. `D′` is born on its own catalog, cut `DeclaredLoss` naming the lost home, so the cell finds it, and
/// its line starts at `F′` above `C`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_home_of_two_shards_is_succeeded_by_one_composed_at_its_cut() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = split_and_flushed(&clock).await;
    let durable = rtdb_fold_persisted::placed_roots::newest_checkpoint(cell.store().as_ref(), DATABASE).await.unwrap()
        .expect("the flush checkpointed home's root of roots");
    // Home is lost: its writer is gone and its keepers are replaced (guess: as the owner-loss test replaces them).
    drop(writer);
    cell.logs().replace_keepers(200);
    let log = cell.logs().observer(DATABASE);

    let reader = cell.reader(DATABASE).await;
    let (cold, _, sources) = reader.fork_lost(&log, &durable, SUCCESSOR, Timestamp(300)).await.expect("a lost home of shards is succeeded by D′");
    // Seam D: D′'s deadline state is composed at u = C from the owners' roots the composition flushed, never at `fork.at`, the lost
    // checkpoint's log position, nor from home's checkpoint alone.
    let sources = sources.expect("a placed lost home's successor answers its deadline sources");
    let cut = sources.cut.basis.version();
    assert!(sources.roots.iter().any(|(_, root)| root.shard == ShardId(1) && root.frontier >= cut),
        "the surviving shard's root at C is a listing of D′'s deadline state");
    let ColdRoot::Fork(fork) = cold.decode().unwrap() else { panic!("D′ is born on a fork root") };
    assert_eq!(fork.parent, DATABASE);
    assert_eq!(fork.cut, ForkCut::DeclaredLoss { lost: DATABASE }, "the cell finds the lost home on D′'s birth root");
    assert_eq!(fork.shared.as_ref().map(|shared| shared.owner), Some(SUCCESSOR), "D′ owns the composed catalog it is born on");
    assert_eq!(fork.at, durable.through.0, "D′ is born on the lost checkpoint's root of roots");

    // RV2, H4: D′ is born and parks on its root; its line starts at F′ above C (the succession and the `feed-restored` interval are
    // checked on the head in `rtdb-fold-persisted`'s restore tests; here, guess: a bear of the birth root is accepted).
    cell.logs().bear(SUCCESSOR, &cold).await.expect("D′'s birth root is a root a head is born on");
}

/// RV2, engine audit A9 (UNRUN; fixture as above, and guesses: `D′` is seated from its birth root at epoch 1 and serves a definition
/// at a later time): `D′`'s first restore names `F′`, the first mark its birth records, as its predecessor, and the signed birth
/// places its own line at exactly that version, which is how a restore chain reader authenticates the link no `Restored` frame holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_of_the_loss_successor_names_the_first_version_its_signed_birth_places() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = split_and_flushed(&clock).await;
    let durable = rtdb_fold_persisted::placed_roots::newest_checkpoint(cell.store().as_ref(), DATABASE).await.unwrap().unwrap();
    drop(writer);
    cell.logs().replace_keepers(200);
    let log = cell.logs().observer(DATABASE);
    let reader = cell.reader(DATABASE).await;
    let (cold, _, _) = reader.fork_lost(&log, &durable, SUCCESSOR, Timestamp(300)).await.unwrap();
    cell.logs().bear(SUCCESSOR, &cold).await.unwrap();

    let successor = cell.writer(SUCCESSOR, 1).await;
    let epoch = successor.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(successor.database_id())).bytes();
    clock.store(400, Ordering::SeqCst);
    let later = adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "later").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    let (written, _) = successor.adapter_submit(
        epoch, [7; 32], adapter::Submit { database_id, retry_key: vec![7; 16], guards: vec![], ops: vec![later], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    clock.store(500, Ordering::SeqCst);
    successor.restore_to(Timestamp(written.system_time.0 - 1), None).await.expect("D′ restores in place");

    let successor_log = cell.logs().observer(SUCCESSOR);
    let observed = successor_log.observe_head().await.unwrap();
    let birth = observed.fork_birth(&successor_log.db).unwrap().expect("D′ carries its signed birth");
    let first = birth.frame.opening.header.succession_first(birth.witness.genesis.base).expect("D′'s birth places its line at F′");
    let restore = observed.last_restore(&successor_log.db).unwrap().expect("D′'s restore publishes its marker");
    assert_eq!(restore.previous_marker(), Some(first), "D′'s first restore names F′, which its signed birth authenticates");
    assert!(restore.marker_version() > first);
}

/// H2 (guess: a write through the lost home's survivor after the successor's birth is refused by the takeover's fence): the
/// transient seat fences the surviving shard's orphaned writer, so nothing it acknowledges lands after `D′` was composed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_seat_fences_the_survivors_orphaned_writer() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = split_and_flushed(&clock).await;
    let durable = rtdb_fold_persisted::placed_roots::newest_checkpoint(cell.store().as_ref(), DATABASE).await.unwrap().unwrap();
    let log = cell.logs().observer(DATABASE);
    let reader = cell.reader(DATABASE).await;
    reader.fork_lost(&log, &durable, SUCCESSOR, Timestamp(300)).await.unwrap();
    // The orphaned writer's next flush of shard 1 appends to a fenced segment.
    assert!(writer.flush().await.is_err(), "the survivor's own log was taken over by the transient seat");
}
