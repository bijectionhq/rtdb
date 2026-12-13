#![cfg(feature = "shard")]
//! SHARD-v2 R60 guard, lifted path by path (UNRUN; the fixtures follow `shard_erase.rs` and are guesses where marked): fork, restore and
//! declared loss of a database of more than one shard were refused with `rtdb.shard/restore-unsupported-sharded` until
//! R60 wired each real path; every path is now lifted and the code is retired. At N = 1 the same calls are unchanged. Lifted: the restore in place (R60 §4), an owner's
//! declared loss (S4), a fork's birth, composed at one u = w through the shard runtime (R60 P1 §4), its filtered form, and the
//! fork root, fork point and retained root, home's root of roots chosen through the shard runtime (R60 S1).
#![cfg(feature = "hosted")]

mod fixtures;

use std::{num::NonZeroU32, sync::{Arc, atomic::{AtomicI64, Ordering}}};

use rtdb_fold_persisted::{persisted::history::ForkFrom, durable_roots::{ColdRoot, ForkCut}};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard::WriterShards as _;
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName}};
use rtdb_value::{labels::DecisionVisibility, timestamp::Timestamp};
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

const DATABASE: Uuid = Uuid::from_u128(0x5348_4152_4452_3630);
const CHILD: Uuid = Uuid::from_u128(0x5348_4152_4452_3631);
const WINDOW: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// The places shard 1 takes at the split: the second quarter of the cell space.
fn second_quarter() -> Vec<PlaceRange> {
    vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }]
}

/// The child's birth root of a fork of a database of shards (SHARD-v2 R60 P1 §4): a capped shared fork at an exact cut, naming a
/// catalog the child owns, so the child never reads home's root of roots.
fn assert_composed(image: &rtdb_fold_persisted::durable_roots::ColdImage, child: Uuid) {
    let ColdRoot::Fork(fork) = image.decode().unwrap() else { panic!("a fork's birth root is a fork root") };
    assert_eq!(fork.parent, DATABASE);
    assert!(matches!(fork.cut, ForkCut::Exact { .. }), "a composed birth reads its parent at one exact cut");
    assert!(fork.filtered.is_none());
    assert_eq!(fork.shared.as_ref().map(|shared| shared.owner), Some(child), "the child owns the composed catalog it is born on");
}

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
async fn flushed(clock: &Arc<AtomicI64>) -> (HostedCell, rtdb_writer::WriterHandle, Timestamp) {
    let cell = HostedCell::new({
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_restore_and_declared_loss_of_a_database_of_shards_are_refused() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, defined) = flushed(&clock).await;
    let log = cell.logs().observer(DATABASE);

    // N = 1 is unchanged: the fork root is chosen, and its checkpoint is the durable point a loss would continue.
    let basis = writer.fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let durable = basis.parent.clone();

    // A database of one shard holds no shard record past its durable point (guess: the fixture's tail is readable).
    writer.require_unplaced_since(&log, logkeeper_contract::Lsn(durable.through.0)).await.expect("N = 1 has no shard record in its tail");

    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();

    // SHARD-v2 R60 P1 §4: a fork's birth is lifted; it composes at one u = w through the shard runtime.
    let image = writer.fork_image(CHILD, ForkFrom::Head, None, WINDOW, None, None).await.expect("a fork of a database of shards composes its birth");
    assert_composed(&image, CHILD);
    // SHARD-v2 R60 S1: the bare fork root and the fork point are lifted; home's root of roots is chosen through the shard runtime,
    // every owner flushed to it, and the basis names home's checkpoint of it at an exact cut on the line.
    let other = Uuid::from_u128(0x5348_4152_4452_3633);
    let basis = writer.fork_root(other, ForkFrom::Head).await.expect("a fork root of a database of shards is home's root of roots");
    assert!(basis.exact.is_some(), "a fork root at N > 1 names an exact cut on the version line");
    let point = writer.fork_point(defined).await.expect("a fork point of a database of shards is home's root of roots");
    assert!(point.at >= basis.point.at, "the later point's root of roots is no older");
    // SHARD-v2 R60 §4: a restore in place now runs across every owner. Nothing is later than the definition, so it undoes nothing
    // (guess: the split's records take no time). Keeping the undone head is lifted too: with nothing undone it keeps no fork, as at
    // N = 1.
    let restored = writer.restore_to(defined, None).await.expect("a restore of a database of shards runs through its runtime");
    assert_eq!(restored.cap, defined);
    let kept = writer.restore_to(defined, Some("kept".to_owned())).await.expect("a restore keeping its undone head runs at N > 1");
    assert!(kept.kept.is_none(), "a restore that undoes nothing keeps no fork");
    // SHARD-v2 R60 §2 H1–H5: a declared loss of home composes D′ on a reader of the lost database; this writer is the database's live
    // home, whose runtime runs, so it is refused before any read (D′ itself: `shard_home_loss.rs`).
    let awake = writer.fork_lost(&log, &durable, CHILD, defined, None).await.unwrap_err();
    assert_eq!(awake.code, rtdb_writer::errors::RESTORE_AWAKE, "{awake:?}");
    // G1, lifted (R60 S1): a retained root flushes every owner and publishes home's root of roots through the shard runtime, the
    // one appender, never on the database's own writer.
    let (at, _) = writer.retained_root(None).await.expect("a retained root of a database of shards is home's root of roots");
    assert!(at >= point.at, "the retained root of roots is no older than the fork point's");
    // G2, R60 H3: past a durable point taken before the split, the split's `Place` is in the log: a never-flushed home with such a
    // tail is a D′ whose checkpointed root of roots is not yet its durable point, refused retryably, never as unsupported.
    let unrooted = writer.require_unplaced_since(&log, logkeeper_contract::Lsn(durable.through.0)).await.unwrap_err();
    assert_eq!(unrooted.code.name, "rtdb.shard/successor-unrooted", "{unrooted:?}");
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
async fn last_marker(cell: &HostedCell) -> Option<u64> {
    let log = cell.logs().observer(DATABASE);
    let observed = log.observe_head().await.unwrap();
    observed.last_restore(&log.db).unwrap().map(|restore| restore.marker_position().0)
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

/// SHARD-v2 R60 §4, L6, engine audit A9 (UNRUN; fixture as the test above, a definition undone by each restore): the second restore
/// of a database of shards names the first's `Restored` by its version on home's line, never by the home LSN its frame lies at, and
/// the signed opening of each binds its own version and LSN, so a chain reader resolves the predecessor through the restore index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_restore_of_shards_names_the_first_restored_version_as_its_predecessor() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let undone = |name: &str| adapter::Mutation::Define(TableDef {
        table: TableName::new("app", name).unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    let observer = cell.logs().observer(DATABASE);
    let mut markers = Vec::new();
    for (round, name) in [(0_u8, "first"), (1, "second")] {
        clock.store(300 + i64::from(round) * 100, Ordering::SeqCst);
        writer.adapter_submit(
            epoch, [6 + round; 32],
            adapter::Submit { database_id, retry_key: vec![3 + round; 16], guards: vec![], ops: vec![undone(name)], alternative: None, within: None },
            adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
        ).await.unwrap();
        writer.restore_to(defined, None).await.expect("a restore of a database of shards runs through its runtime");
        let observed = observer.observe_head().await.unwrap();
        markers.push(observed.last_restore(&observer.db).unwrap().expect("each restore of shards publishes its marker"));
    }
    let (first, second) = (&markers[0], &markers[1]);
    assert_eq!(first.previous_marker(), None);
    assert_eq!(second.previous_marker(), Some(first.marker_version()), "the predecessor is the first restore's version");
    assert!(second.marker_version() > first.marker_version() && second.marker_position() > first.marker_position());
    let head = writer.applied_head().await.unwrap();
    assert_eq!(head.meta.last_restore_marker(), Some(second.marker_version()), "home's head folds the marker by its version");
}

/// SHARD-v2 R60 §4, S7; rt-scales (UNRUN; fixture as above, guesses: each definition is a batch of its own on home's line): the
/// Rewind of a database of shards to an exact version runs in place through its runtime, and its receipt names that version, the
/// undone interval up to the `Restored` record's version, the cause, and the marker's home LSN, which the published opening binds; a
/// repeat with nothing written since answers the same receipt, and a version at the line's head undoes nothing and names no marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewind_of_shards_to_a_version_names_it_and_the_marker_home_lsn() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, _defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let defining = |name: &str| adapter::Mutation::Define(TableDef {
        table: TableName::new("app", name).unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    let mut kept = None;
    for (round, name) in [(0_u8, "kept"), (1, "undone")] {
        clock.store(300 + i64::from(round) * 100, Ordering::SeqCst);
        let (receipt, _) = writer.adapter_submit(
            epoch, [11 + round; 32],
            adapter::Submit { database_id, retry_key: vec![11 + round; 16], guards: vec![], ops: vec![defining(name)], alternative: None, within: None },
            adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
        ).await.unwrap();
        kept.get_or_insert(receipt.basis.version());
    }
    let version = kept.unwrap();

    let restored = writer.restore_shards_to(version, [0; 32], None).await.expect("a rewind of a database of shards runs in place");
    let (cut, time) = restored.cut.expect("the receipt names the version asked");
    assert_eq!(cut, version);
    assert_eq!(time, Timestamp(300), "the cut reads at its own batch's time");
    let (after, through, _owners) = restored.undone.clone().expect("the receipt names the undone interval");
    assert!(after == version && through > version);
    assert_eq!(restored.causes, vec![rtdb_history::lineage::Cause::Restore { to_micros: 300 }]);
    let marker = restored.marker.expect("the receipt names the marker's home LSN");

    let observer = cell.logs().observer(DATABASE);
    let published = observer.observe_head().await.unwrap().last_restore(&observer.db).unwrap().expect("the marker is published");
    assert_eq!(published.marker_position(), marker, "the published opening binds the receipt's home LSN");
    assert_eq!(published.marker_version(), through, "and the undone interval's end is the record's own version");

    assert_eq!(writer.restore_shards_to(version, [0; 32], None).await.unwrap(), restored, "a repeat answers the rewind it made");
    let head = writer.applied_head().await.unwrap().meta.last_restore_marker().unwrap();
    let unchanged = writer.restore_shards_to(head, [0; 32], None).await.unwrap();
    assert!(unchanged.marker.is_none() && unchanged.cut.is_none(), "a rewind to the line's head undoes nothing");

    use rtdb_history::edep::{EdepCoverStamp, EdepEntry, SurvivorPrefix};
    let cover = EdepCoverStamp::from_client(0, &[EdepEntry { prefix: SurvivorPrefix::ROOT, version: 101 }], None).unwrap();
    let stamped = writer.restore_shards_to(head, [3; 32], Some(cover.clone())).await.unwrap();
    let at = stamped.stamped_head.expect("the stamped restore appended its Beacon");
    assert!(stamped.marker.is_none() && stamped.cut.is_none());
    assert_eq!(last_marker(&cell).await, Some(marker.0));
    let state = writer.applied_head().await.unwrap();
    assert_eq!(state.meta.index().edep_cover_at(head), None);
    assert_eq!(state.meta.index().edep_cover_at(state.cut().basis.version()), Some(&cover));

    let retried = writer.restore_shards_to(head, [3; 32], Some(cover)).await.unwrap();
    assert_eq!(retried.stamped_head, Some(at));

}

/// SHARD decision 11.1 (UNRUN; fixture guessed: the flushed definition's version stays retained below the first Place on the
/// same awake writer): a rewind after the first Place to a cut before it certifies the cut with Home's own frame there, the
/// single-log opening, which the client verifies while it knows the first Place is later, and refuses once it is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rewind_across_the_first_place_certifies_its_pre_place_cut_with_homes_frame() {
    use rtdb_adapter_api::{cell::v1 as cell_proto, data::v1 as proto, evidence::certificate};
    use rtdb_history::certificate::CutOpening;

    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, _defined) = flushed(&clock).await;
    let before_place = writer.applied_head().await.unwrap().cut().basis.version();
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let placed_from = writer.applied_head().await.unwrap().meta.shard_placement().mark_fold_state().placed_from();
    assert!(placed_from > before_place.0, "the first Place follows the cut");

    let restored = writer.restore_shards_to(before_place, [0; 32], None).await.expect("a rewind across the first Place runs in place");
    let (cut, _) = restored.cut.expect("the receipt names the cut");
    let (after, through, _) = restored.undone.clone().expect("the receipt names the undone interval");
    assert_eq!((cut, after), (before_place, before_place));
    let Some(CutOpening::SingleLog(frame)) = &restored.certificate else {
        panic!("a pre-Place cut is certified with Home's frame, never R79: {:?}", restored.certificate)
    };
    assert_eq!(frame.open().unwrap().version, before_place.0);

    let database = writer.database_id();
    let opening = restored.certificate.as_ref().unwrap();
    let done = cell_proto::RestoreDone {
        cut: Some(proto::Cut { database_id: bytes::Bytes::copy_from_slice(&database), position: cut.0, time_micros: None }),
        undone: Some(cell_proto::RestoreUndone { after: after.0, through: through.0, owners: Vec::new() }),
        marker_home_lsn: restored.marker.map(|marker| marker.0),
        certificate: Some(certificate::encode_opening(cut.0, opening, Some(&rtdb_shard_proof::PlacedCutVerifier)).unwrap()),
        ..Default::default()
    };
    let knows_place = |first: u64| {
        let mut state = certificate::ClientState::default();
        state.history.placed_from = Some(first);
        state
    };
    let verified = certificate::verify_restore(&done, database, &mut knows_place(placed_from)).unwrap()
        .expect("the single-log cut verifies");
    assert_eq!(verified.version, before_place.0);

    // Mutant "accept single_log for a cut at or after the first Place": a client that knows a Place at the cut refuses it.
    let refused = certificate::verify_restore(&done, database, &mut knows_place(before_place.0)).unwrap_err();
    assert_eq!(refused.code, certificate::CERTIFICATE_INVALID);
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

    let restored = writer.declare_owners_lost(vec![rtdb_shard::OwnerLoss { shard: ShardId(1), successor, evidence }]).await.unwrap().into_restore()
        .expect("an owner's loss restores the database of shards in place");
    let (cut, _) = restored.cut.expect("the receipt names the cut");
    let (after_cut, through, _) = restored.undone.clone().expect("the receipt names the undone interval");
    assert_eq!(after_cut, cut);
    assert!(through > cut, "the Restored record lies above the cut");
    assert!(matches!(restored.causes.as_slice(), [rtdb_history::lineage::Cause::OwnerLost { shard: 1, successor: named, .. }] if *named == successor));
    let after = last_marker(&cell).await.expect("the loss's restore publishes its marker");
    assert!(before.is_none_or(|before| after > before), "the incarnation's low word advances");
}

/// SHARD-v2 R60 P1 §4, §11 "a fork after split, merge and re-split" (UNRUN; fixtures guessed: the split and merge take no write, and
/// a merged shard's id may be split to again): each birth composes at the current placement, the child born on its own root at an
/// exact cut, and a repeat at a later placement composes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_after_a_split_a_merge_and_a_re_split_composes_every_owner_at_the_current_placement() {
    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let split = Uuid::from_u128(0x5348_4152_4452_3640);
    assert_composed(&writer.fork_image(split, ForkFrom::Head, None, WINDOW, None, None).await.unwrap(), split);

    writer.merge_shard(ShardId(1)).await.unwrap();
    let merged = Uuid::from_u128(0x5348_4152_4452_3641);
    assert_composed(&writer.fork_image(merged, ForkFrom::Head, None, WINDOW, None, None).await.unwrap(), merged);

    writer.split_shard(ShardId::HOME, ShardId(2), second_quarter()).await.unwrap();
    let again = Uuid::from_u128(0x5348_4152_4452_3642);
    assert_composed(&writer.fork_image(again, ForkFrom::Head, None, WINDOW, None, None).await.unwrap(), again);

    // A cursor at p in [ρ, c]: a fork at the definition's exact time reads it as of that cut, under the cap the composed files lie in.
    let past = Uuid::from_u128(0x5348_4152_4452_3643);
    let image = writer.fork_image(past, ForkFrom::AsOf(defined), None, WINDOW, None, None).await.unwrap();
    let ColdRoot::Fork(fork) = image.decode().unwrap() else { panic!("a fork root") };
    assert!(matches!(fork.cut, ForkCut::Exact { time, .. } if time <= defined), "the child reads its parent at or below the time asked");

    // SHARD-v2 R60 P1 §4, lifted: a filtered fork of a database of shards selects over the composed head at the cut, so its birth
    // is filtered and names the root of roots it composed (guess: the earlier birth's exact cut is still retained).
    let filtered = Uuid::from_u128(0x5348_4152_4452_3644);
    let filter = rtdb_history::fork_filter::ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), &[1]).unwrap();
    let ForkCut::Exact { position, time, .. } = fork.cut else { panic!("a composed birth reads one exact cut") };
    let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(*DATABASE.as_bytes(), position), system_time: time };
    let image = writer.fork_image(filtered, ForkFrom::Exact { position, time }, None, WINDOW, Some((filter, cut)), None).await
        .expect("a filtered fork of a database of shards selects over its composed head");
    let ColdRoot::Fork(born) = image.decode().unwrap() else { panic!("a fork root") };
    assert_eq!(born.parent, DATABASE);
    assert!(born.filtered.as_ref().is_some_and(|selected| selected.position == position), "the filtered child is born at the cut");
}

/// SHARD-v2 R60 P1 §4 (UNRUN; fixtures guessed: shard 1's definition takes versions home's log never holds, so the root of roots'
/// version frontier passes home's log position; the child is borne and seated at epoch 1): a fork child of a database of shards caps
/// its inherited files at its root of roots' version frontier, never home's log position, and its own line starts above that cap,
/// so its first write is never capped as inherited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_child_of_shards_caps_at_its_root_frontier_and_writes_above_it() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, _defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.store(300, Ordering::SeqCst);
    let later = adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "later").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    writer.adapter_submit(
        epoch, [9; 32], adapter::Submit { database_id, retry_key: vec![9; 16], guards: vec![], ops: vec![later], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();

    let child = Uuid::from_u128(0x5348_4152_4452_3660);
    let image = writer.fork_image(child, ForkFrom::Head, None, WINDOW, None, None).await.expect("a fork of a database of shards composes");
    assert_composed(&image, child);
    let ColdRoot::Fork(fork) = image.decode().unwrap() else { panic!("a fork root") };
    let ForkCut::Exact { position, .. } = fork.cut else { panic!("a composed birth reads one exact cut") };
    cell.logs().bear(child, &image).await.expect("the child is born on its composed root");
    let seated = cell.writer(child, 1).await;
    let head = seated.applied_head().await.unwrap();
    let capped = head.meta.fork_caps().iter().map(|cap| cap.at).max().expect("the composed child holds its birth cap");
    assert!(capped >= position, "the cap judges inherited files through the root of roots' version frontier, at or above the cut");
    assert_eq!(head.meta.fork_line_start(rtdb_value::coord::Lsn(fork.at + 1)), (capped > fork.at).then(|| rtdb_value::coord::Version(capped + 1)));

    let child_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(seated.database_id())).bytes();
    let child_epoch = seated.adapter_writer().await.unwrap().epoch;
    clock.store(400, Ordering::SeqCst);
    let own = adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "own").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    let (written, _) = seated.adapter_submit(
        child_epoch, [10; 32], adapter::Submit { database_id: child_id, retry_key: vec![10; 16], guards: vec![], ops: vec![own], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    assert!(written.basis.position() > capped, "the child's own write lies above its birth cap");
}

/// SHARD-v2 R60 P1 §4, S1 (UNRUN; fixtures guessed: nothing is written between the retained root and the fork root, so both are
/// the same root of roots): a filtered fork of a database of shards selects over the composed head, every owner's rows read once
/// through its mask, and owns the rows it selected rather than a composed catalog.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_filtered_fork_of_a_database_of_shards_selects_over_every_owner() {
    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, _defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let (retained, _) = writer.retained_root(None).await.unwrap();
    let basis = writer.fork_root(Uuid::from_u128(0x5348_4152_4452_3650), ForkFrom::Head).await.unwrap();
    assert_eq!(basis.point.at, retained, "with nothing written since, the fork root is the retained root of roots");
    let (version, time) = basis.exact.unwrap();
    let position = version.0;
    let filter = rtdb_history::fork_filter::ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), &[1]).unwrap();
    let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(*DATABASE.as_bytes(), position), system_time: time };
    let child = Uuid::from_u128(0x5348_4152_4452_3651);
    let image = writer.fork_image(child, ForkFrom::Exact { position, time }, None, WINDOW, Some((filter, cut)), None).await.unwrap();
    let ColdRoot::Fork(born) = image.decode().unwrap() else { panic!("a fork root") };
    assert!(born.filtered.is_some() && born.shared.is_none(), "a filtered child owns the rows it selected, never a composed catalog");
}

/// SHARD-v2 R60 P1 §8 (UNRUN; fixtures guessed: a reader opened on the database loads its newest root object, the root of roots the
/// flush published, with the shard plane): a fork read from a root of roots no shard runtime here runs, whose placement still places
/// shard 1, composes every owner's root it lists, its cut resolved on the line, and the child is born on its own composed root at an
/// exact cut, never on home's root alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_fork_of_a_root_of_roots_composes_the_owners_it_lists() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, _defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    writer.flush().await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let child = Uuid::from_u128(0x5348_4152_4452_3660);
    let origin = reader.cold_fork_point(child, ForkFrom::Head).await.expect("a cold fork of a root of roots resolves its cut on the line");
    assert!(origin.exact.is_some(), "a root placing owners forks at an exact cut on the version line");
    let image = reader.shared_birth(child, &origin, WINDOW, None).await.expect("a cold fork of a root of roots composes its owners");
    assert_composed(&image, child);
}

/// SHARD-v2 R60 §4 A2, S1, P1 §6 (UNRUN; fixtures guessed: a second definition at a later time is a batch the restore undoes, and the
/// restore's flush publishes the root of roots the kept fork is pinned on): a restore of a database of shards that keeps its undone
/// head keeps a fork of the database of shards at the pre-restore root of roots, named by the `Restored` record, and a pin of a
/// child at a root of roots home published is taken through the shard runtime, a repeat answering the first pin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_of_shards_keeping_its_undone_head_and_a_pin_keep_the_root_of_roots() {
    let clock = Arc::new(AtomicI64::new(100));
    let (_cell, writer, defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();

    // The pin: home's root of roots at the retained root, every owner's root it lists protected for the child.
    let (at, root) = writer.retained_root(None).await.unwrap();
    let pinned = rtdb_value::coord::DatabaseId::from(Uuid::from_u128(0x5348_4152_4452_3670));
    assert_eq!(writer.fork_at(pinned, at).await.expect("a pin of a database of shards is taken through its runtime"), (at, root));
    assert_eq!(writer.fork_at(pinned, at).await.unwrap(), (at, root), "a repeat answers the first pin");

    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    clock.store(300, Ordering::SeqCst);
    let later = adapter::Mutation::Define(TableDef {
        table: TableName::new("app", "kept").unwrap(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
    });
    writer.adapter_submit(
        epoch, [6; 32], adapter::Submit { database_id, retry_key: vec![3; 16], guards: vec![], ops: vec![later], alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();

    let restored = writer.restore_to(defined, Some("before".to_owned())).await.expect("a restore of shards keeps its undone head");
    let kept = restored.kept.expect("a restore that undoes a batch keeps its fork");
    assert_eq!(kept.name, "before");
    assert!(restored.at >= at, "the kept fork is pinned on the pre-restore root of roots, at or above the earlier one");
}

/// Unrun fixture assumption: the local split can merge during the same cold park (SHARD-v2 §2, R60 P1 §8).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parked_database_that_merged_every_owner_back_forks_and_restores_cold_as_one_shard() {
    let clock = Arc::new(AtomicI64::new(100));
    let (cell, writer, defined) = flushed(&clock).await;
    writer.start_shards_with(NonZeroU32::new(2).unwrap()).await.unwrap();
    writer.split_shard(ShardId::HOME, ShardId(1), second_quarter()).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let sealed = writer.seal_parked(parked).await.unwrap();
    assert!(matches!(sealed.value, logkeeper_contract::Head::Cold(_)));

    let reader = cell.reader(DATABASE).await;
    let folded = reader.applied_head().await.unwrap();
    assert!(folded.meta.shard_placement().held_by_home());
    assert!(folded.catalog().shard_roots().is_empty());
    let child = Uuid::from_u128(0x5348_4152_4452_3680);
    let origin = reader.cold_fork_point(child, ForkFrom::Head).await.expect("a parked database merged back forks cold");
    assert!(origin.exact.is_none(), "a root home holds whole forks at its head as one shard's, its cut resolved over its own root");
    let image = reader.shared_birth(child, &origin, WINDOW, None).await.expect("its child clones the parked root, masks included");
    let ColdRoot::Fork(fork) = image.decode().unwrap() else { panic!("a fork root") };
    assert_eq!(fork.parent, DATABASE);
    assert!(fork.shared.is_none(), "a fork at the head of a root home holds whole composes nothing");

    let log = cell.logs().observer(DATABASE);
    let head = log.head().await.unwrap();
    let (_, restored) = reader.restore_cold(&log, defined, head.version).await.expect("a parked database merged back restores cold");
    assert!(restored.cap <= defined, "the restore reads its root at or below the time asked");
}
