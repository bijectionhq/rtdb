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

#[tokio::test]
async fn a_raise_refuses_reads_below_it_on_the_writer_its_followers_and_its_next_writer() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let (below, at) = (&receipts[1], &receipts[2]);
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(below)).unwrap();

    let raised = writer.raise_floor(at.basis.position()).await.unwrap();

    assert_eq!((raised.requested, raised.raised_to, raised.clamp), (at.basis.position(), at.basis.position(), None));
    assert!((below.basis.position() + 1..=at.basis.position()).contains(&raised.floor.position),
        "the restorable floor rose to the raised batch");
    assert_eq!(writer.history_floor(), at.system_time, "the catalog's read floor moved in the same act");
    assert!(refused_below_the_floor(&writer, below), "a read below the floor is refused CutRetired");
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(at)).unwrap();
    let observed = RestorableFloor::from_head(&cell.logs.observer(DATABASE).head().await.unwrap()).unwrap();
    assert_eq!(observed, raised.floor);
    assert_eq!(writer.state().newest_root().unwrap().root_publish.writer_history_floor, raised.floor.position,
        "the root the raise published records it");

    let follower = cell.reader(DATABASE).await;
    assert_eq!(follower.history_floor(), at.system_time, "replay folds the same floor");
    assert_eq!(follower.head().meta.raised_floor(), writer.head().meta.raised_floor());
    assert!(refused_below_the_floor(&follower, below));
    drop(writer);
    let next = cell.writer(DATABASE, 2).await;
    assert_eq!(next.history_floor(), at.system_time, "the next writer opens from the root at the raised floor");
    assert!(refused_below_the_floor(&next, below));
}

#[tokio::test]
async fn a_raise_is_monotone_and_a_raise_at_or_below_the_floor_logs_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    let committed = cell.committed(DATABASE).await;

    for lower in [receipts[0].basis.position(), receipts[2].basis.position()] {
        let again = writer.raise_floor(lower).await.unwrap();
        assert_eq!(again.floor, raised.floor, "the floor never falls");
    }
    assert_eq!(cell.committed(DATABASE).await, committed, "a raise at or below the floor appends nothing");
    assert_eq!(writer.history_floor(), receipts[2].system_time);
    assert!(refused_below_the_floor(&writer, &receipts[1]));

    let higher = writer.raise_floor(receipts[3].basis.position()).await.unwrap();
    assert!(higher.floor.position > raised.floor.position);
    assert_eq!(writer.history_floor(), receipts[3].system_time);
    let past_head = writer.head().cut().basis.position() + 1;
    assert_eq!(writer.raise_floor(past_head).await.unwrap_err().code.name, "rtdb.multi/floor-past-head");
}

#[tokio::test]
async fn a_raise_is_clamped_by_a_live_hold() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let held = receipts[1].basis.position();
    writer.forks().hold_feed("feed", held, longest(receipts[1].system_time)).await.unwrap();

    let raised = writer.raise_floor(receipts[3].basis.position()).await.unwrap();

    assert_eq!(raised.clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: held, shard: None }));
    assert_eq!(raised.raised_to, held);
    rtdb_fold_persisted::read::read(&writer.head(), None, cut(&receipts[1])).unwrap();
    assert!(refused_below_the_floor(&writer, &receipts[0]), "the raise went as far as the hold");

    writer.forks().release_pin("feed").await.unwrap();
    let released = writer.raise_floor(receipts[3].basis.position()).await.unwrap();
    assert_eq!(released.clamp, None, "released, the hold clamps nothing");
    assert!(refused_below_the_floor(&writer, &receipts[2]));
}

#[tokio::test]
async fn a_raise_is_clamped_by_a_fork_childs_birth_cut() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut parent = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut parent).await;
    let (at, root) = parent.forks().retained_root(None).await.unwrap();
    parent.forks().fork(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
    cell.at(5_000_000);
    parent.apply_transaction(&put(5, 5, "after the fork")).await.unwrap();
    parent.flush_writer().flush().await.unwrap();

    let pending = parent.raise_floor(parent.head().cut().basis.position()).await.unwrap();
    assert_eq!(pending.clamp, Some(FloorClamp { holder: FloorHolder::ForkBirth, at, shard: None }), "a pending fork's pin clamps the raise");

    rtdb_unit_store::crypt::lineage::open_edge(cell.store.as_ref(), DATABASE, CHILD, 0, None).await.unwrap();
    cell.child(DATABASE, at, root).await;
    let linked = parent.raise_floor(parent.head().cut().basis.position()).await.unwrap();
    assert_eq!(linked.clamp, Some(FloorClamp { holder: FloorHolder::ForkBirth, at, shard: None }), "a linked child's birth clamps it");
    assert!(linked.floor.position <= at, "the parent keeps every cut the child was born from");
    let born_over = receipts.iter().rev().find(|receipt| receipt.basis.position() <= at).unwrap();
    rtdb_fold_persisted::read::read(&parent.head(), None, cut(born_over)).unwrap();
}

#[tokio::test]
async fn collection_reaps_the_roots_below_a_raised_floor() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    for key in 1..=5 {
        publish_root(&mut writer, key).await;
    }
    let before = root_objects(&cell, DATABASE).await;
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();
    assert_eq!(root_objects(&cell, DATABASE).await, before, "under the default window every root is restorable");

    let raised = writer.raise_floor(writer.head().cut().basis.position()).await.unwrap();
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&cell.logs.observer(DATABASE)).await.unwrap();

    let after = root_objects(&cell, DATABASE).await;
    assert!(after.len() < before.len(), "the roots below the raised floor are collected");
    assert!(after.iter().filter(|(_, through, _)| *through < raised.floor.position).count() <= 1,
        "at most the newest root at or below the floor stays");
}

#[tokio::test]
async fn a_takeover_resumes_a_floor_raise_interrupted_before_collection() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let target = &receipts[2];
    let position = target.basis.position();
    let authority = writer.authority().unwrap();
    let section = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::HistoryFloorRaised {
        position: rtdb_value::coord::Version(position),
        time: target.system_time.0,
    }).unwrap();
    writer.writes().append_sections(authority, section).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    assert!(RestorableFloor::from_head(&log.head().await.unwrap()).unwrap().position < position);
    let before = root_objects(&cell, DATABASE).await.len();
    drop(writer);

    let mut successor = cell.writer(DATABASE, 2).await;
    successor.flush_writer().flush().await.unwrap();
    let floor = RestorableFloor::from_head(&log.head().await.unwrap()).unwrap();
    assert_eq!(floor.position, position);
    assert!(refused_below_the_floor(&successor, &receipts[1]));
    assert!(successor.state().newest_root().unwrap().root_publish.writer_history_floor >= position);
    assert!(root_objects(&cell, DATABASE).await.len() < before);
}

#[tokio::test]
async fn parking_preserves_the_due_for_an_unpruned_raise() {
    use crate::due::{Disposition, DueKey};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();

    let (_, due) = writer.erasure().due_report(false, Disposition::Parked).await.unwrap();
    assert!(due.by_key().contains_key(&DueKey::Collect));
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let collector = rtdb_erasure::ByReachability::without_retirement();
    assert!(collector.history_writer_needed(&cell.passes, &log, &cold).await.unwrap());
}

#[tokio::test]
async fn retained_floor_certifies_only_after_pruning_root_release_and_key_leases() {
    use rtdb_log::restorable_floor::RetainedHistory;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    let log = cell.logs.observer(DATABASE);
    let read = || async {
        RetainedHistory::from_head(&log.observe_head().await.unwrap().head).unwrap()
    };
    assert_eq!(read().await.in_force, raised.floor);
    assert_eq!(read().await.collected_before, 0);

    drop(writer);
    let mut successor = cell.writer(DATABASE, 2).await;
    cell.logs.compact_all(DATABASE, &mut successor).await.unwrap();
    let active = successor.db_log.seat().unwrap().segment();
    let parked = successor.seat_lifecycle().park_cold().await.unwrap();
    let cold = successor.seat_lifecycle().seal_parked(parked).await.unwrap();
    successor.write_view().drop_parked_history(&log, &active, cold.value.checkpoint().unwrap()).await.unwrap();
    drop(successor);
    assert_eq!(read().await.collected_before, 0);

    cell.at(120_000_000);
    Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&log).await.unwrap();
    assert_eq!(read().await.collected_before, 0);
    let roots = root_objects(&cell, DATABASE).await;
    assert!(roots.iter().all(|(_, through, _)| *through >= raised.floor.position));

    cell.at(180_000_000);
    assert_eq!(Reclamation::over(&cell.passes, cell.keeper_time(DATABASE)).collect_db(&log).await.unwrap().pending, 0);
    assert_eq!(read().await.collected_before, raised.floor.position);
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
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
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
    writer.flush_read().collect().await.unwrap();
    assert_eq!(read().await.collected_before, 0, "a retired database whose disposal has not settled keeps the floor receipt pending");
    assert!(cell.logs.observer(giver).head().await.is_ok_and(|head| matches!(head.value, logkeeper_contract::Head::End { .. })),
        "home's collection ended and swept the retired database: no other pass was run for it");

    // Every pass runs well past the key leases: the disposal publishes its receipt and the floor receipt follows.
    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000, 360_000_000, 420_000_000] {
        cell.at(at);
        writer.flush_read().collect().await.unwrap();
    }
    assert_eq!(read().await.collected_before, raised, "home and every shard settled: the receipt certifies the raise");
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
    let Head::End { end, cause: EndCause::Terminal { last: Some(last), .. }, .. } = cell.logs.observer(giver).head().await.unwrap().value
        else { panic!("a merge disposes of the giver's database by a drop") };
    // The crash: the terminal segment's drop was admitted and journalled, and nothing after it ran.
    let last = logkeeper_contract::SegmentRef::new(*last);
    let segment = uuid::Uuid::from_u128(last.id.0);
    let records = CollectionRecords::new(cell.store.as_ref());
    records.record_segment_drop(giver, segment, SegmentExtent::fenced(&last.genesis, end)).await.unwrap();
    assert!(records.disposal_settled(giver).await.unwrap().is_none(), "the disposal has not settled");

    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000] {
        cell.at(at);
        writer.flush_read().collect().await.unwrap();
    }
    let retirements = records.segment_retirements(giver).await.unwrap();
    assert!(retirements.iter().all(|(_, retirement)| matches!(retirement.state, SegmentRetirementState::Settled(_))),
        "the journalled drop resumed and settled");
    assert!(records.disposal_settled(giver).await.unwrap().is_some(), "the permanent receipt is published");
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
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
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
        writer.flush_read().collect().await.unwrap();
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

#[tokio::test]
async fn a_raise_advances_the_restorable_floor_once() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let receipts = four_rooted_writes(&cell, &mut writer).await;
    let mut floors = writer.watch_restorable_floor();
    floors.borrow_and_update();

    let raised = writer.raise_floor(receipts[2].basis.position()).await.unwrap();

    assert!(floors.has_changed().unwrap(), "the raise advances the floor");
    assert_eq!(*floors.borrow_and_update(), raised.floor.position);
    writer.raise_floor(receipts[2].basis.position()).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    assert!(!floors.has_changed().unwrap(), "a repeat raise advances nothing more");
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
    writer.start_shards_with(std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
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
    let (writer, giver, receiver) = giver_merged_while_the_receiver_references_its_base(&cell).await;
    let records = CollectionRecords::new(cell.store.as_ref());
    for at in [120_000_000, 180_000_000, 240_000_000, 300_000_000, 360_000_000, 420_000_000] {
        cell.at(at);
        writer.flush_read().collect().await.unwrap();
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
        writer.flush_read().collect().await.unwrap();
    }
    assert!(records.disposal_settled(giver).await.unwrap().is_some(), "no live receiver references the base: the receipt is published");
}
