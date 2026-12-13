//! Raising a database's history floor (spec/history.allium `RaiseFloor`): reads below it refused on the writer, its
//! followers and its next writer, collection below it, monotone, clamped by what still reads, one advance per raise.

use rtdb_erasure::Reclamation;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_value::coord::TimedCut;

use super::*;
use rtdb_tx::floor::{FloorClamp, FloorHolder};

/// Four writes a second apart, each flushed into its own root; returns their receipts.
async fn four_rooted_writes(cell: &Cell, writer: &mut WriterCore) -> Vec<Receipt> {
    let mut receipts = Vec::new();
    for key in 1..=4u8 {
        cell.at(i64::from(key) * 1_000_000);
        receipts.push(writer.apply_transaction(&put(key, i64::from(key), "raised over")).await.unwrap());
        writer.flush_writer().flush().await.unwrap();
    }
    receipts
}

fn cut(receipt: &Receipt) -> TimedCut { TimedCut { basis: receipt.basis, system_time: receipt.system_time } }

fn refused_below_the_floor(writer: &WriterCore, receipt: &Receipt) -> bool {
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(receipt))
        .is_err_and(|refusal| refusal.code.name == rtdb_value::error::HISTORY_WINDOW)
}

fn two_places() -> Vec<rtdb_format::log_record::shard::PlaceRange> {
    vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

/// A sharded database whose shard 1 ran in `giver`'s own database, merged away and split again onto a new database, with a
/// floor raised across both. Returns the writer, the retired database and the position the floor was raised to.
async fn raised_across_a_merge(cell: &Cell) -> (WriterCore, uuid::Uuid, u64) {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let write = |key: u8, place: Place| rtdb_tx::transact::GuardedWrite { anchor: place, ..put(key, i64::from(key), "raised over") };
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let giver = writer.sharded().unwrap().own_port(ShardId(1)).expect("the receiver has a database of its own").database();
    cell.at(1_000_000);
    writer.shard_transact(&write(1, Place::At([0x50, 0, 0, 0]))).await.unwrap();
    // The merge retires the giver's database; a second split gives the shard another one.
    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    for key in 2..=4u8 {
        cell.at(i64::from(key) * 1_000_000);
        writer.shard_transact(&write(key, if key % 2 == 0 { Place::At([0x50, 0, 0, 0]) } else { Place::Home })).await.unwrap();
    }
    writer.shard_flush().await.unwrap();
    let head = writer.shard_transact(&write(5, Place::Home)).await.unwrap();
    let raised = writer.raise_floor(head.basis.position()).await.unwrap();
    (writer, giver, raised.floor.position)
}

#[tokio::test]
async fn a_placed_floor_keeps_the_owner_batch_version_and_time() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    cell.at(1_000_000);
    let home = writer.shard_transact(&put(1, 1, "home")).await.unwrap();
    cell.at(2_000_000);
    let owner = writer.shard_transact(&rtdb_tx::transact::GuardedWrite {
        anchor: Place::At([0x50, 0, 0, 0]), ..put(2, 2, "owner")
    }).await.unwrap();
    assert!(home.system_time < owner.system_time);
    writer.shard_flush().await.unwrap();

    let raised = writer.raise_floor(owner.basis.position()).await.unwrap();
    assert_eq!(raised.raised_to, owner.basis.position());
    assert_eq!(raised.floor.position, owner.basis.position());
    assert_eq!(raised.floor.time_micros, Some(owner.system_time.0));
}

#[tokio::test]
async fn an_offset_owner_records_the_kept_frame_version_in_its_floor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let shard = rtdb_format::log_record::shard::ShardId(1);
    writer.split_shard(rtdb_format::log_record::shard::ShardId::HOME, shard, two_places(), None).await.unwrap();
    cell.at(1_000_000);
    writer.shard_transact(&put(1, 1, "home")).await.unwrap();
    cell.at(2_000_000);
    let owner = writer.shard_transact(&rtdb_tx::transact::GuardedWrite {
        anchor: rtdb_value::id::Place::At([0x50, 0, 0, 0]), ..put(2, 2, "owner")
    }).await.unwrap();
    writer.shard_flush().await.unwrap();

    let version = owner.basis.version();
    let sharded = writer.sharded_or_refuse().unwrap();
    let log = sharded.own_port(shard).unwrap().log();
    let frames = log.stream_end(shard, rtdb_value::coord::Version(version.0 - 1)).await.unwrap();
    let frame = frames.iter().find(|frame| frame.version == version).unwrap();
    assert_ne!(frame.lsn.0, version.0);
    assert!(sharded.raise_shard_floors(version).await.unwrap());
    assert_eq!(log.restorable_version().await.unwrap(), version);
}

/// SHARD-v2 R1 at N > 1, end to end at the erasure level (unrun): a floor raised across a merge certifies
/// `collected_before` only once home and every shard, the retired giver's database included, has settled. Home's own
/// collection drives the retired database to its disposal receipt (every segment dropped through the drop-intent journal,
/// cleanup finished, the receipt published): nothing but the pass home runs after a raise disposes of it. A retired database
/// whose key leases are not yet past keeps the receipt pending.
#[tokio::test]
async fn a_sharded_floor_receipt_settles_only_after_every_shard_and_every_retired_database_settled() {
    use rtdb_log::restorable_floor::RetainedHistory;

    let cell = Cell::new();
    let (writer, giver, raised) = raised_across_a_merge(&cell).await;

    let log = cell.logs.observer(DATABASE);
    let read = || async { RetainedHistory::from_head(&log.observe_head().await.unwrap().head).unwrap() };
    let evidence = writer.sharded().unwrap().collection_evidence().await;
    assert!(evidence.is_empty(), "the retired giver's disposal has not settled: its shard shows nothing, even once its database reads NotFound");

    // The first collection of home disposes of the retired database; its key leases are not past, so the receipt waits.
    writer.flush_read().fixture_collect().await.unwrap();
    assert_eq!(read().await.collected_before, 0, "a retired database whose disposal has not settled keeps the floor receipt pending");
    assert!(cell.logs.observer(giver).head().await.is_ok_and(|head| matches!(head.value, logkeeper_contract::Head::End { .. })),
        "home's collection ended and swept the retired database: no other pass was run for it");

    // Every pass runs well past the key leases: the disposal publishes its receipt and the floor receipt follows.
    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000, 360_000_000, 420_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    assert_eq!(read().await.collected_before, raised, "home and every shard settled: the receipt certifies the raise");
}

/// A shard's own database trims several times, then its shard merges away and its database is disposed of (unrun): every
/// segment its trims dropped is journalled, so the settled extents tile its log from its beginning to its end.
#[tokio::test]
async fn a_shard_that_trimmed_several_times_leaves_settled_extents_that_tile_its_log() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_unit_store::reclaim_ledger::{CollectionRecords, SegmentRetirementState};
    use rtdb_value::id::Place;

    let write = |key: u8| rtdb_tx::transact::GuardedWrite { anchor: Place::At([0x50, 0, 0, 0]), ..put(key, i64::from(key), "trimmed") };
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let database = writer.sharded().unwrap().own_port(ShardId(1)).expect("the receiver has a database of its own").database();
    // Each failover fences the shard's segment and seats a new one; the flush after it roots the shard and trims the
    // fenced segments the root covers.
    for round in 1..=3u8 {
        cell.at(i64::from(round) * 1_000_000);
        writer.shard_transact(&write(round)).await.unwrap();
        writer.shard_flush().await.unwrap();
        writer.fail_over_shard(ShardId(1), &[], "the failed node").await.unwrap();
        writer.shard_transact(&write(round + 10)).await.unwrap();
        writer.shard_flush().await.unwrap();
    }
    let records = CollectionRecords::new(cell.store.as_ref());
    let trimmed = records.segment_retirements(database).await.unwrap();
    assert!(!trimmed.is_empty(), "the trims journalled the segments they dropped");

    writer.merge_shard(ShardId(1)).await.unwrap();
    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000, 360_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    let mut extents: Vec<_> = records.segment_retirements(database).await.unwrap().into_iter().map(|(_, retirement)| {
        assert!(matches!(retirement.state, SegmentRetirementState::Settled(_)), "every drop settled");
        retirement.extent
    }).collect();
    extents.sort_by_key(|extent| extent.base);
    assert!(extents.len() > trimmed.len(), "the disposal journalled the segments still standing besides");
    assert!(extents.first().is_some_and(|first| first.begins_log), "the tile begins the log");
    assert!(extents.windows(2).all(|pair| pair[0].end + 1 == pair[1].base), "no gap and no overlap: {extents:?}");
    assert!(records.disposal_settled(database).await.unwrap().is_some(), "the tile completes the disposal receipt");
}

/// Shard 1 ran in its own database, flushed, and split `0x60..0x80` onto shard 2 by reference (its files taken over under
/// the receiver's catalog id), then merged away: the receiver's listed root is the only live reference to a file the giver's
/// catalog flushed. Returns the writer, the giver's retired database and the receiver's listed root.
async fn giver_merged_while_the_receiver_references_its_base(cell: &Cell) -> (WriterCore, uuid::Uuid, rtdb_fold_persisted::catalog::ShardRoot) {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::id::Place;

    let write = |key: u8, place: Place| rtdb_tx::transact::GuardedWrite { anchor: place, ..put(key, i64::from(key), "shared base") };
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let giver = writer.sharded().unwrap().own_port(ShardId(1)).expect("the giver has a database of its own").database();
    cell.at(1_000_000);
    writer.shard_transact(&write(1, Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&write(2, Place::At([0x70, 0, 0, 0]))).await.unwrap();
    // The giver's flush writes the base file the receiver will share.
    writer.shard_flush().await.unwrap();
    let moved = vec![PlaceRange::Prefixes { start: [0x60, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    writer.split_shard(ShardId(1), ShardId(2), moved, None).await.unwrap();
    cell.at(2_000_000);
    writer.shard_transact(&write(3, Place::At([0x70, 0, 0, 0]))).await.unwrap();
    // The receiver's root lists its base by reference (ObjectRef life edges, 252085a0ab) once home's root of roots lists it.
    writer.shard_flush().await.unwrap();
    let receiver = writer.sharded().unwrap().roots().into_iter().find(|root| root.shard == ShardId(2)).expect("home lists the receiver's root");
    writer.merge_shard(ShardId(1)).await.unwrap();
    writer.shard_flush().await.unwrap();
    (writer, giver, receiver)
}

/// SHARD-v2 R1, R5c, ix-guard R28 (unrun; fixtures guessed, see VERIFY-DEBT): the giver is disposed of through
/// `drive_disposal` (e62e048f30) while a live receiver still references a file of its flushed base. The referenced file
/// survives, and the giver's disposal receipt stays pending until no live receiver references it.
#[tokio::test]
async fn a_giver_disposed_while_its_receiver_references_a_base_file_keeps_the_file_and_its_receipt_pending() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_unit_store::reclaim_ledger::CollectionRecords;

    let cell = Cell::new();
    let (mut writer, giver, receiver) = giver_merged_while_the_receiver_references_its_base(&cell).await;
    let records = CollectionRecords::new(cell.store.as_ref());
    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000, 360_000_000, 420_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    assert!(records.disposal_settled(giver).await.unwrap().is_none(),
        "a file of the giver's catalog is still referenced by the receiver's listed root: the giver's receipt stays pending");
    assert!(writer.sharded().unwrap().roots().iter().any(|root| root.shard == ShardId(2) && root.root == receiver.root),
        "the receiver's root, which lists the shared file, is still home's listed one");
    // The receiver merges into home: nothing live references the giver's files any more, and the disposal settles.
    writer.merge_shard(ShardId(2)).await.unwrap();
    writer.shard_flush().await.unwrap();
    for at in [480_000_000, 540_000_000, 600_000_000, 660_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    assert!(records.disposal_settled(giver).await.unwrap().is_some(), "no live receiver references the base: the receipt is published");
}

/// The pool resolver of a database whose home moved A to B to C (rt-movedues 6993ff71c6, 961b5b23b8): it answers each owner
/// from the pool the move left it in, and records every lookup. UNRUN, fixture guessed: the memory cell is one pool, so every
/// stage answers that pool and the test asserts which owners were looked up, in which stage, and the disposal that follows.
struct MovedPools {
    pool: rtdb_log::PoolLog,
    stage: std::sync::atomic::AtomicUsize,
    lookups: std::sync::Mutex<Vec<(usize, rtdb_store::register::Db, uuid::Uuid)>>,
}

#[async_trait::async_trait]
impl rtdb_writer::OwnerPoolResolver for MovedPools {
    async fn owner_pool(&self, db: rtdb_store::register::Db, owner: uuid::Uuid) -> rtdb_value::error::Result<rtdb_log::PoolLog> {
        let stage = self.stage.load(std::sync::atomic::Ordering::SeqCst);
        self.lookups.lock().unwrap().push((stage, db, owner));
        Ok(self.pool.clone())
    }

    async fn bind_owner_birth(&self, db: rtdb_store::register::Db, owner: uuid::Uuid) -> rtdb_value::error::Result<rtdb_log::PoolLog> {
        self.owner_pool(db, owner).await
    }

    fn seat_pool(&self) -> rtdb_log::PoolLog { self.pool.clone() }
}

/// SHARD-v2 R1, rt-movedues R46 (unrun; fixtures guessed, see VERIFY-DEBT): a retired owner database is disposed of across
/// three stages (the home's pools A, B, C): `log_of` awaits the resolver for the owner under the logical database, and the
/// disposal driven under the R1 receipt settles in the last stage.
#[tokio::test]
async fn a_retired_owner_is_disposed_of_through_the_owner_pool_resolver_across_three_moves() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_unit_store::reclaim_ledger::CollectionRecords;
    use rtdb_value::id::Place;
    use std::sync::atomic::Ordering;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let pool = writer.segment_log().seat().expect("seated").log.pool();
    let resolver = Arc::new(MovedPools { pool, stage: 0.into(), lookups: Default::default() });
    writer.fixture_options().owner_pools = Some(Arc::clone(&resolver) as Arc<dyn rtdb_writer::OwnerPoolResolver>);
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let owner = writer.sharded().unwrap().own_port(ShardId(1)).expect("the receiver has a database of its own").database();
    cell.at(1_000_000);
    writer.shard_transact(&rtdb_tx::transact::GuardedWrite { anchor: Place::At([0x50, 0, 0, 0]), ..put(1, 1, "moved owner") }).await.unwrap();
    writer.shard_flush().await.unwrap();
    writer.merge_shard(ShardId(1)).await.unwrap();

    let records = CollectionRecords::new(cell.store.as_ref());
    for (stage, at) in [(0usize, 120_000_000i64), (1, 180_000_000), (2, 240_000_000)] {
        resolver.stage.store(stage, Ordering::SeqCst);
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
        assert!(resolver.lookups.lock().unwrap().iter().any(|(at_stage, db, looked)| *at_stage == stage && db.0 == DATABASE && *looked == owner),
            "stage {stage}: the retired owner is resolved under the logical database before it is read or disposed of");
    }
    for at in [300_000_000, 360_000_000, 420_000_000, 480_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    assert!(records.disposal_settled(owner).await.unwrap().is_some(), "the retired owner's disposal settled under the R1 receipt");
}

/// SHARD-v2 R61, R62, fd-cursor 9de1b204a9 (unrun; fixture guessed): a giver a merge retired is carried by its receiver (home), so a
/// fresh read and a cursor pin over it are no longer refused for want of its reader; a shard that still owns a range, and home, are
/// never carried.
#[tokio::test]
async fn a_merged_giver_is_read_through_its_receiver_and_a_live_owner_is_never_carried() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    cell.at(1_000_000);
    writer.shard_transact(&rtdb_tx::transact::GuardedWrite { anchor: Place::At([0x50, 0, 0, 0]), ..put(1, 1, "carried") }).await.unwrap();
    writer.shard_flush().await.unwrap();
    let reads = writer.sharded().unwrap().reads();
    assert!(!reads.history_carried(ShardId(1)), "a shard that owns a range is read through its own reader");
    assert!(!reads.history_carried(ShardId::HOME));

    writer.merge_shard(ShardId(1)).await.unwrap();
    let reads = writer.sharded().unwrap().reads();
    assert!(reads.history_carried(ShardId(1)), "the merge retired the giver's database and home adopted its tail");
    assert!(!reads.history_carried(ShardId::HOME), "home is an owner, never a carried giver");
    reads.fresh(&std::collections::BTreeSet::from([ShardId::HOME, ShardId(1)]), None).await.unwrap();
    reads.require_history_through(rtdb_value::coord::Version(0)).unwrap();
}

/// A merge retires a shard database and a crash leaves its disposal half done (unrun): a segment drop admitted and
/// recorded, its keys not settled. The next collection of home resumes it from the durable records alone and publishes the
/// receipt.
#[tokio::test]
async fn a_retired_shard_database_resumes_its_disposal_after_a_crash_and_publishes_its_receipt() {
    use logkeeper_contract::{EndCause, Head};
    use rtdb_unit_store::reclaim_ledger::{CollectionRecords, SegmentExtent, SegmentRetirementState};

    let cell = Cell::new();
    let (writer, giver, _) = raised_across_a_merge(&cell).await;
    // The merge retired the giver; home's first collection once P2′ holds (the fixture's later writes and flush root every owner
    // past the merge, GUESSED) ends it by a drop (SHARD-v2 R60 P1 §4).
    writer.flush_read().fixture_collect().await.unwrap();
    let Head::End { end, cause: EndCause::Terminal { last: Some(last), .. }, .. } = cell.logs.observer(giver).head().await.unwrap().value
        else { panic!("the retired-database pass disposes of the giver's database by a drop") };
    // The crash: the terminal segment's drop was admitted and journalled, and nothing after it ran.
    let last = logkeeper_contract::SegmentRef::new(*last);
    let segment = uuid::Uuid::from_u128(last.id.0);
    let records = CollectionRecords::new(cell.store.as_ref());
    records.record_segment_drop(giver, segment, SegmentExtent::fenced(&last.genesis, end)).await.unwrap();
    assert!(records.disposal_settled(giver).await.unwrap().is_none(), "the disposal has not settled");

    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000] {
        cell.at(at);
        writer.flush_read().fixture_collect().await.unwrap();
    }
    let retirements = records.segment_retirements(giver).await.unwrap();
    assert!(retirements.iter().all(|(_, retirement)| matches!(retirement.state, SegmentRetirementState::Settled(_))),
        "the journalled drop resumed and settled");
    assert!(records.disposal_settled(giver).await.unwrap().is_some(), "the permanent receipt is published");
}

/// SHARD-v2 R42, R66 at N > 1: a raise lapses the held answers of home and of every owner below the authoritative floor together, and a
/// set held at the floor is kept (unrun; the fixture's shard database and positions are guesses). Each owner holds a part under the
/// address of its own cut in its own database, so a raise that retired only home's would leave an owner's hold of a retired cut.
#[tokio::test]
async fn a_raise_retires_the_held_answers_of_home_and_every_owner_below_it() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_index::read_token::AnswerHandle;
    use rtdb_unit_store::held_answers::HeldAnswers;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let owner = writer.sharded().unwrap().own_port(ShardId(1)).expect("the receiver has a database of its own").database();
    let write = |key: u8, place: Place| rtdb_tx::transact::GuardedWrite { anchor: place, ..put(key, i64::from(key), "held") };
    cell.at(1_000_000);
    writer.shard_transact(&write(1, Place::At([0x50, 0, 0, 0]))).await.unwrap();
    writer.shard_transact(&write(2, Place::Home)).await.unwrap();
    let high = writer.shard_transact(&write(3, Place::Home)).await.unwrap();
    writer.shard_flush().await.unwrap();

    let floor = high.basis.position();
    let (below, at) = (AnswerHandle::from_body(floor - 1, b"below"), AnswerHandle::from_body(floor, b"at"));
    for database in [DATABASE, owner] {
        let held = HeldAnswers::new(cell.units(), database);
        held.put(below, b"below".to_vec()).await.unwrap();
        held.put(at, b"at".to_vec()).await.unwrap();
    }
    writer.raise_floor(floor).await.unwrap();
    for database in [DATABASE, owner] {
        let held = HeldAnswers::new(cell.units(), database);
        assert!(held.get(below).await.is_err(), "a hold below the raised floor lapsed at {database}");
        assert_eq!(held.get(at).await.unwrap().as_ref(), b"at", "a hold at the floor is retained at {database}");
    }
}

/// SHARD-v2 R60 RC5 (unrun; GUESS: shard 1 split in this process over its own database): a raise at N > 1 goes no higher than an
/// owner's durable root, since a declared loss of that owner may cut back to it. An owner whose writer runs here is flushed
/// first, so its root covers the raise and holds nothing back; the clamp an owner's root sets names `OwnerRoot`.
#[tokio::test]
async fn a_raise_at_more_than_one_shard_flushes_the_owners_it_runs_and_passes_no_owner_s_durable_root() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), two_places(), None).await.unwrap();
    let write = |key: u8, place: Place| rtdb_tx::transact::GuardedWrite { anchor: place, ..put(key, i64::from(key), "rooted") };
    cell.at(1_000_000);
    writer.shard_transact(&write(1, Place::At([0x50, 0, 0, 0]))).await.unwrap();
    let high = writer.shard_transact(&write(2, Place::Home)).await.unwrap();
    let requested = high.basis.position();
    let raised = writer.raise_floor(requested).await.unwrap();
    assert_eq!(raised.raised_to, requested, "the owners this process runs were flushed before the raise");
    assert!(raised.clamp.is_none_or(|clamp| clamp.holder != FloorHolder::OwnerRoot));
    let home = writer.sharded().unwrap().home();
    assert!(home.root_covers(ShardId(1), rtdb_value::coord::Version(requested)), "shard 1's durable root covers the raise");
    assert!(home.flushes_owed().is_empty(), "no owner is left owing the flush");
}

