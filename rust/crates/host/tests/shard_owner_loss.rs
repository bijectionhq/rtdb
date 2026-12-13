#![cfg(feature = "shard")]
//! SHARD-v2 R60 at N > 1, end to end (UNRUN; the fixtures follow `placed_typed.rs`, `shard_erase.rs` and `shard_lifecycle_guard.rs`
//! and are guesses where marked, see VERIFY-DEBT): a merged giver's disposal waits on P2′ and on every referrer while its rows stay
//! readable at home (R60 P1 §6, P2′), and the declared loss of an owner while home survives restores the database in place for a
//! receiver lost before any root of it was listed, alone or with its giver lost too (R60 L8).
#![cfg(feature = "hosted")]
#![recursion_limit = "256"]

mod fixtures;

use std::{collections::BTreeSet, num::NonZeroU32, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_database::{DatabaseHandle, feeds::AdapterReadEvidence::None as NoEvidence, serving::HostedDatabase};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{
    filter::{Column, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName, Value},
    query::{Answer, Projection, Query, Shape},
    submit::{self as adapter, Mutation, PutRow, Term},
};
use rtdb_unit_store::reclaim_ledger::CollectionRecords;
use rtdb_value::{labels::{DecisionVisibility, ReaderScope}, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

const DATABASE: Uuid = Uuid::from_u128(0x5348_4152_444c_4f53);
const PLACES: u8 = 48;

fn placed() -> TableName { TableName::new("app", "placed").unwrap() }

fn definition() -> Mutation {
    Mutation::Define(TableDef {
        table: placed(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: false,
        place_by: Some(PlaceBy::place()),
    })
}

fn put(place: &[u8], text: &str) -> Mutation {
    Mutation::Put {
        table: placed(),
        row: PutRow {
            bound_debits: Default::default(),
            id: b"r".to_vec(), place: place.to_vec(), units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
            columns: [("text".to_owned(), Term::Value(Value::Utf8(text.to_owned())))].into(),
        },
    }
}

fn places() -> Vec<Vec<u8>> { (0..PLACES).map(|index| format!("place-{index}").into_bytes()).collect() }

/// The second quarter of the cell space, which shard 1 takes.
fn second_quarter() -> Vec<PlaceRange> { vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }] }

/// A placed cell, its writer at `shards` shards, the table defined at 105.
async fn sharded(clock: &Arc<AtomicI64>, shards: u32) -> (HostedCell, Arc<rtdb_writer::WriterHandle>) {
    let cell = HostedCell::new({
        let clock = Arc::clone(clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    cell.create(DATABASE).await;
    let writer = Arc::new(cell.writer(DATABASE, 1).await);
    writer.start_shards_with(NonZeroU32::new(shards).unwrap()).await.unwrap();
    clock.store(105, Ordering::SeqCst);
    submit(&writer, 1, vec![definition()]).await;
    (cell, writer)
}

async fn submit(writer: &rtdb_writer::WriterHandle, retry: u8, ops: Vec<Mutation>) {
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let request = adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
    writer.adapter_submit(epoch, [4; 32], request, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await
        .unwrap_or_else(|error| panic!("submission {retry} is decided: {error:?}"));
}

/// One row at each of the places, each submitted alone so its place's owner decides it, at times after `clock`'s.
async fn write_places(clock: &Arc<AtomicI64>, writer: &rtdb_writer::WriterHandle, first_retry: u8, text: &str) {
    for (index, place) in places().iter().enumerate() {
        clock.fetch_add(10, Ordering::SeqCst);
        submit(writer, first_retry + u8::try_from(index).unwrap(), vec![put(place, text)]).await;
    }
}

/// How many rows a scan of every place answers, read across every owner at one cut.
async fn rows_read(cell: &HostedCell, writer: &Arc<rtdb_writer::WriterHandle>) -> usize {
    // GUESS: a database handle over the writer's shared handle reads its placed rows as `placed_typed.rs`'s driver does.
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(writer)), Arc::clone(&cell.memory));
    let (cancel, scope) = (CancellationToken::new(), ReaderScope::Unrestricted);
    let scan = Query {
        predicate: Predicate { table: placed(), places: places().into_iter().collect(), families: BTreeSet::new(), valid: ValidSelect::All, filter: None },
        shape: Shape::Rows { project: Projection::All, order: vec![OrderKey { column: Column::Id, descending: false }], limit: 0, after: None },
        staged: Default::default(), section_after: None,
    };
    let (read, _) = driver.adapter_read(vec![scan], None, NoEvidence, &scope, &cancel, false).await.unwrap();
    match &read.answers[..] {
        [rtdb_typed::read::TypedAnswer { answer: Answer::Rows { rows, .. }, .. }] => rows.len(),
        other => panic!("expected one rows answer: {other:?}"),
    }
}

async fn placement(writer: &rtdb_writer::WriterHandle) -> rtdb_fold_persisted::history::ShardPlacement {
    writer.shard_reads().await.unwrap().expect("the database runs shards").placement
}

fn evidence() -> logkeeper_contract::LossEvidence {
    logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
        statement: bytes::Bytes::from_static(b"terminated by the operator"),
    }
}

/// SHARD-v2 R60 P1 §11 GC "merged-giver disposal", P2′ (4ceae4d92a), §6 references (92a65f880d). Split, write on shard 1, merge back:
/// the retired giver is kept, undisposed, while P2′ does not hold, though home's composed files are the only catalog naming its
/// objects; once a later write at a later time roots home and every owner past v_m⁺ (GUESS: two flush rounds after it, as
/// `shard_erase.rs` takes), the retired-database pass drives its disposal, and home's composed files, the referrer, keep every object
/// they reach. Every row stays readable at home throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merged_giver_is_kept_until_p2_prime_and_disposed_after_while_its_rows_stay_readable_at_home() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = sharded(&clock, 2).await;
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    write_places(&clock, &writer, 2, "before the merge").await;
    writer.flush().await.unwrap();
    let giver = placement(&writer).await.stream_of(ShardId(1)).expect("shard 1 writes a database of its own").database();
    assert_eq!(rows_read(&cell, &writer).await, usize::from(PLACES), "both owners answer before the merge");

    let merge = writer.merge_shard(ShardId(1)).await.unwrap();
    writer.flush().await.unwrap();
    let records = CollectionRecords::new(cell.store().as_ref());
    let merged = placement(&writer).await;
    let stream = merged.merged_stream(giver).expect("the merge records its giver at its Place");
    assert!(stream.ended().is_some(), "the merge finished: its Stream{{-> nil}} retired the giver");
    assert!(merged.retired().any(|(_, database)| database == giver), "the giver is retired, kept seatable");
    assert!(records.disposal_settled(giver).await.unwrap().is_none(), "P2′ does not hold on v_m⁺ yet: the giver is not disposed of");
    assert_eq!(rows_read(&cell, &writer).await, usize::from(PLACES), "home answers the moved cells from the giver's composed files");
    assert!(merge.0 >= stream.place(), "the merge's version lies at or above its Place");

    // P2′ on v_m⁺: a later write at a later time, then flush rounds that root home and every owner past it.
    clock.store(10_000, Ordering::SeqCst);
    submit(&writer, 100, vec![put(b"after", "after the merge")]).await;
    writer.flush().await.unwrap();
    writer.flush().await.unwrap();
    // GUESS: a keeper interval far past the giver's lease lets the disposal's witnessed deadline pass on the next pass.
    cell.set_keeper_interval(4_000_000, 4_000_001);
    writer.flush().await.unwrap();
    assert!(records.disposal_settled(giver).await.unwrap().is_some(), "once P2′ holds, the retired giver's disposal settles");
    // The referrer: home's composed files still name objects the giver's collection governs, which its disposal left in place.
    assert_eq!(rows_read(&cell, &writer).await, usize::from(PLACES), "every moved row is still read at home after the disposal");
}

/// SHARD-v2 R60 §2 L8, the receiver's side, end to end (GUESS: a split to a named node in a hosted runtime naming none leaves the
/// receiver placed, started nowhere, and with no root listed, as a receiver lost before its first root reached home; replacing the
/// keepers leaves its database without a quorum). Its successor re-adopts the moved rows from home's retained tail, lists its root
/// above the Place, and every row is read again after the restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receiver_lost_before_its_first_root_re_adopts_from_home_and_every_row_is_read_after_the_restore() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = sharded(&clock, 2).await;
    write_places(&clock, &writer, 2, "at home before the split").await;
    writer.flush().await.unwrap();
    let handoff = writer.split_shard_to(ShardId::HOME, ShardId(1), second_quarter(), Some("node-b".to_owned()), NonZeroU32::new(2).unwrap()).await.unwrap();

    cell.logs().replace_keepers(200);
    let successor = Uuid::from_u128(0x5348_4152_444c_4f54);
    let restored = writer.declare_owners_lost(vec![rtdb_shard::OwnerLoss { shard: ShardId(1), successor, evidence: evidence() }]).await.unwrap().into_restore()
        .expect("a receiver lost before its first root is succeeded and the database restores in place");
    assert!(matches!(restored.causes.as_slice(),
        [rtdb_history::lineage::Cause::OwnerLost { shard: 1, frontier, .. }] if *frontier == handoff.place.0), "f_s is the Place");
    let after = placement(&writer).await;
    assert_eq!(after.stream_of(ShardId(1)).map(|stream| stream.database()), Some(successor));
    assert!(after.adopted(ShardId(1), handoff.place.0), "home recorded the successor's Adoption");
    assert_eq!(rows_read(&cell, &writer).await, usize::from(PLACES), "the rows the successor re-adopted are read across both owners");
}

/// SHARD-v2 R60 §2 L8, the giver's side, end to end at three shards (GUESS: shard 1's split to a named node leaves shard 2 unstarted
/// and unrooted, as above; both shard databases lose their quorum together). Shard 1 gives a quarter to shard 2 and both are lost
/// before shard 2's first root: shard 1's successor opens from its listed root, and shard 2's adopts the base alone, never reading
/// the lost giver's log above its root. The restore's cut lies at or below shard 1's durable frontier, and the rows shard 1 held
/// at its root are read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receiver_and_its_giver_lost_together_restore_from_the_giver_s_durable_root() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer) = sharded(&clock, 3).await;
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    write_places(&clock, &writer, 2, "on shard 1").await;
    writer.flush().await.unwrap();
    let eighth = vec![PlaceRange::Prefixes { start: [0x60, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let handoff = writer.split_shard_to(ShardId(1), ShardId(2), eighth, Some("node-b".to_owned()), NonZeroU32::new(3).unwrap()).await.unwrap();

    cell.logs().replace_keepers(200);
    let losses = vec![
        rtdb_shard::OwnerLoss { shard: ShardId(1), successor: Uuid::from_u128(0x5348_4152_444c_4f55), evidence: evidence() },
        rtdb_shard::OwnerLoss { shard: ShardId(2), successor: Uuid::from_u128(0x5348_4152_444c_4f56), evidence: evidence() },
    ];
    let batch = writer.declare_owners_lost(losses).await.unwrap();
    assert!(matches!(batch.owners[&ShardId(1)], rtdb_shard::OwnerLossOutcome::Declared { .. }));
    assert!(matches!(batch.owners[&ShardId(2)], rtdb_shard::OwnerLossOutcome::Declared { .. }));
    let restored = batch.into_restore().expect("a receiver and its giver lost together restore in place");
    let (cut, _) = restored.cut.expect("the receipt names the cut");
    assert!(cut <= handoff.place, "the cut lies at or below the receiver's Place");
    assert_eq!(restored.causes.len(), 2, "the receipt names both owners");
    assert_eq!(rows_read(&cell, &writer).await, usize::from(PLACES), "every row flushed before the loss is read after it");
}
