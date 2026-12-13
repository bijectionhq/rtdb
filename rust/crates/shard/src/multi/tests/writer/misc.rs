use super::*;

#[tokio::test]
async fn r87_rewind_waits_for_homes_granted_work_before_resting() {
    use crate::{Ask, FrameBatch, GrantAsk, OwnerPort as _};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let home = Arc::clone(writer.sharded().unwrap().home());
    let home_epoch = home.home_epoch();
    let granted = home.grant(GrantAsk {
        shard: ShardId::HOME, epoch: home_epoch.0, home_epoch, globals_through: home.last_global(),
        applied_through: home.stream_head(ShardId::HOME).unwrap_or(Version(0)),
        asks: vec![Ask { floor: Timestamp(10), time: rtdb_tx::system_time::TimeReq::Observed(10),
            window: rtdb_tx::time_window::TimeWindow::OPEN, global: false }],
        vector_seen: 0,
    }).await.unwrap();
    let mut rewinding = Box::pin(writer.restore_shards_to(Version(u64::MAX), [0; 32], None));
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            result = rewinding.as_mut() => panic!("Rewind answered before Home settled: {result:?}"),
            () = async {
                while home.restoring_cut().is_none() { tokio::task::yield_now().await; }
            } => {}
        }
    }).await.unwrap();
    assert!(futures::poll!(rewinding.as_mut()).is_pending());
    home.submit(FrameBatch {
        terms: Default::default(), shard: ShardId::HOME, epoch: home_epoch.0, home_epoch,
        frames: Vec::new(), released: vec![granted.grants[0].version],
    }).await.unwrap();
    let restored = tokio::time::timeout(Duration::from_secs(5), rewinding).await.unwrap().unwrap();
    assert_eq!(restored.marker, None);
    assert_eq!(home.restoring_cut(), None);
}

/// At N = 2 a scoped transaction is refused definitely before any shard decides it: its receipt is
/// projected by counting the `rtdb$batches` rows that write a label the scope reads up to its cut, which at N > 1 are
/// every shard's, so it is never inside one place, and §6, which reads rows rather than batches, does not count them
/// across streams. Nothing reaches home's log, and the shards go on writing.
#[tokio::test]
async fn a_database_of_two_shards_refuses_a_scoped_transaction_definitely_and_appends_nothing() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "row")).await.unwrap();
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let log = writer.segment_log().clone();
    let before = log.head().await.unwrap();
    let pipeline = rtdb_writer::WriterHandle::fixture(writer);
    let labels = || rtdb_value::labels::LabelScope { read: BTreeSet::new(), write: BTreeSet::new() };

    let scoped = pipeline.transact_scoped(put(2, 2, "scoped"), labels(), [7; 32], rtdb_value::labels::ReaderScope::scoped(labels()).for_decision()).await.unwrap_err();
    assert_eq!(scoped.code, crate::SHARD_UNSUPPORTED, "{scoped:?}");

    assert_eq!(log.head().await.unwrap(), before);

    // A restricted decision reaches the shard writer (SHARD-v2 §4): the table is ungoverned, so nothing it reads is hidden.
    let mut guarded = put(3, 3, "restricted decision");
    guarded.guards.push(rtdb_tx::transact::Guard::Version {
        table: rtdb_value::id::TableRef::new("public", "notes"),
        id: rtdb_value::id::EntityId::Integer(3),
        valid_at: None,
        expect: rtdb_tx::transact::Version::Absent,
    });
    pipeline.transact_admitted(guarded, rtdb_value::labels::ReaderScope::PublicOnly.for_decision(), None).await.unwrap();

    let unscoped = pipeline.transact(put(4, 4, "unscoped")).await.unwrap();
    assert!(unscoped.basis.position() > 0, "the refusal left the shards writing");
}

/// SHARD-v2 R62 (unrun; the fixture times are guesses): a cursor pin on a database of shards is ordered by the writer and held by home on
/// every owner, with the same enrollment, acknowledgement and refusal rules as at N = 1, and a consumer near its lapse enrolls again at its
/// current cursor without the floor ever moving down or a gap opening.
#[tokio::test]
async fn a_cursor_pin_on_a_sharded_database_is_held_by_home_and_re_enrolled_before_its_lapse() {
    use rtdb_history::history_pin::CursorPinCommand::{Acknowledge, Enroll};
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut positions = Vec::new();
    for key in 1..=3u8 {
        cell.at(i64::from(key) * 1_000_000);
        positions.push(Version(writer.apply_transaction(&put(key, i64::from(key), "held")).await.unwrap().basis.position()));
    }
    let [first, second, third] = [positions[0], positions[1], positions[2]];
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let floor = |writer: &WriterCore| writer.sharded().unwrap().home().cursor_floor();

    let grant = writer.forks().update_cursor_pin("feed".into(), Enroll { after: first }).await.expect("a sharded database enrolls a cursor pin");
    assert_eq!(floor(&writer), Some(first), "home holds the enrolled cut on every owner");
    let ack = Acknowledge { enrollment: grant.enrollment, after: second };
    writer.forks().update_cursor_pin("feed".into(), ack).await.unwrap();
    writer.forks().update_cursor_pin("feed".into(), ack).await.unwrap();
    assert_eq!(floor(&writer), Some(second), "an acknowledgement moves the hold up, and a repeat changes nothing");

    // Near the lapse the consumer enrolls again at its current cursor: a new hold that supersedes the old.
    cell.at(grant.window.warn_at.0 + 1);
    let lower = writer.forks().update_cursor_pin("feed".into(), Enroll { after: first }).await;
    assert!(lower.is_err(), "a re-enrollment below the held cut would move the floor down");
    assert_eq!(floor(&writer), Some(second));
    let renewed = writer.forks().update_cursor_pin("feed".into(), Enroll { after: second }).await.unwrap();
    assert!(renewed.enrollment > grant.enrollment && renewed.window.expires >= grant.window.expires);
    assert_eq!(floor(&writer), Some(second), "the floor did not move and no gap opened");
    assert!(writer.forks().update_cursor_pin("feed".into(), ack).await.is_err(), "the old enrollment is superseded, its deadline never extended");
    let moved = writer.forks().update_cursor_pin("feed".into(), Acknowledge { enrollment: renewed.enrollment, after: third }).await.unwrap();
    assert_eq!((moved.enrollment, moved.window), (renewed.enrollment, renewed.window));
    assert_eq!(floor(&writer), Some(third));

    // Past the new hold's fixed deadline it holds nothing, and acknowledging it is refused.
    cell.at(renewed.window.expires.0 + 1_000_000);
    assert!(writer.forks().update_cursor_pin("feed".into(), Acknowledge { enrollment: renewed.enrollment, after: third }).await.is_err());
}

/// R76 (unrun; the fixture times are guesses): a named feed hold on a database of shards is admitted only once every owner other than
/// home keeps it as a durable floor of its own, home's set holds it for the owners seated elsewhere to pull, and its release frees every
/// owner before it answers.
#[tokio::test]
async fn a_named_hold_on_a_sharded_database_is_kept_by_every_owner_and_its_release_frees_them() {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut positions = Vec::new();
    for key in 1..=2u8 {
        cell.at(i64::from(key) * 1_000_000);
        positions.push(writer.apply_transaction(&put(key, i64::from(key), "held")).await.unwrap().basis.position());
    }
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let owners = |writer: &WriterCore| {
        let sharded = writer.sharded().unwrap();
        sharded.shards().into_iter().filter(|shard| *shard != ShardId::HOME).map(|shard| sharded.named_floor(shard)).collect::<Vec<_>>()
    };

    let held = writer.forks().pin_feed("feed", positions[0], Timestamp(60_000_000_000)).await.expect("a sharded database admits a named hold");
    assert!(held.basis.position() > positions[0]);
    assert!(owners(&writer).iter().all(|floor| *floor == Some(Version(positions[0]))), "every owner keeps the hold as its own floor");
    let set = writer.sharded().unwrap().home().named_floors();
    assert!(set.floors.iter().any(|pin| pin.name == "feed" && pin.after == Some(Version(positions[0]))), "home's set holds it for the seats");

    writer.forks().release_pin("feed").await.unwrap();
    assert!(owners(&writer).iter().all(Option::is_none), "the release frees every owner before it answers");
    assert!(writer.sharded().unwrap().home().named_floors().floors.is_empty());
}

/// SHARD-v2 R60 P1 §3 L-a, §11 "a giver lost mid-merge" (unrun; GUESSED fixtures: the flush lists shard 1's root in home's root of
/// roots at or above its last adopted `Place`, and replacing the keepers leaves shard 1's database without a quorum, as the host's
/// declared-loss test assumes): home appends the merge's `Place` and crashes before its `Adopted`; shard 1 is then declared lost. The
/// owner-loss procedure completes the merge through the successor before its `Restored`: home's `Adopted` names the root its root of
/// roots listed for the shard, the giver's stream goes back to home's log, and the merge is recorded finished on the successor's
/// database, which is retired, not disposed of (P2′).
#[tokio::test]
async fn a_giver_lost_between_its_merge_place_and_its_adopted_rolls_forward_before_the_restore() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    writer.split_shard(ShardId::HOME, ShardId(1), places, None).await.unwrap();
    cell.at(1_000_000);
    let write = rtdb_tx::transact::GuardedWrite { anchor: Place::At([0x50, 0, 0, 0]), ..put(1, 1, "given back") };
    writer.shard_transact(&write).await.unwrap();
    writer.shard_flush().await.unwrap();
    let lost = writer.sharded().unwrap().own_port(ShardId(1)).expect("shard 1 writes a database of its own").database();

    // The crash point: the merge's `Place` alone is durable.
    let (home, log) = {
        let sharded = writer.sharded_or_refuse().unwrap();
        (Arc::clone(sharded.home()), Arc::clone(sharded.home_log()))
    };
    let handoff = crate::give_back_remote(&home, log.as_ref(), ShardId(1)).await.unwrap();
    assert!(home.placement().merged_stream(lost).is_some_and(|merged| merged.ended().is_none() && merged.place() == handoff.place.0),
        "the Place records the merge in flight");

    cell.logs.replace_keepers(2_000_000);
    let successor = Uuid::from_u128(0x5348_4152_4452_3633);
    let evidence = logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
        statement: bytes::Bytes::from_static(b"terminated by the operator"),
    };
    let restored = writer.declare_owners_lost(vec![crate::OwnerLoss { shard: ShardId(1), successor, evidence }]).await.unwrap().into_restore()
        .expect("a giver lost mid-merge rolls forward and the database restores in place");
    assert!(restored.cut.is_some(), "the receipt names the cut");

    let restored_at = restored.undone.as_ref().unwrap().1;
    let frames = crate::multi::own::own_log::own_tail(log.as_ref(), ShardId::HOME, handoff.place, restored_at).await.unwrap();
    let adopted = frames.iter().find(|frame| matches!(&frame.record,
        rtdb_format::log_record::ContinuingRecord::Shard(rtdb_format::log_record::shard::ShardRecord::Adopted {
            place, from: ShardId(1), root: Some(_), giver_edep: _, tail: rtdb_format::log_record::shard::AdoptedTail::Copied(_),
        }) if *place == handoff.place.0)).expect("the loss successor is adopted with a copied tail");
    assert!(adopted.version < restored_at);
    assert!(home.restoring_cut().is_none());

    let placement = writer.sharded().unwrap().home().placement();
    let merged = placement.merged_stream(successor).expect("the succession moved the merge to the successor's database");
    assert!(merged.ended().is_some(), "the successor completed the merge before the Restored");
    assert!(placement.merged_stream(lost).is_none(), "the lost database no longer carries it");
    assert!(placement.stream_of(ShardId(1)).is_none(), "the giver's stream is back in home's log");
    assert!(writer.sharded().unwrap().home_head().is_some_and(|head| head.catalog().merge_composed(handoff.place)
        || head.catalog().composed_merges().is_empty()), "home's catalog composed the merge (or a root image already pruned it)");
    assert!(writer.sharded().unwrap().roots().iter().all(|root| root.shard != ShardId(1)), "the giver's root left the root of roots");
}

/// SHARD-v2 R60 §2 "Home lost" H1 (unrun; GUESSED fixture: the refusal comes before any seal, so no keeper is replaced): home named
/// as a lost owner is a misuse, refused `TOPOLOGY_INVALID` naming the database's own declaration, before anything is sealed or
/// written; home keeps its writer and the placement is unchanged.
#[tokio::test]
async fn home_named_as_a_lost_owner_is_refused_as_the_database_s_own_loss_before_anything_is_written() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    writer.split_shard(ShardId::HOME, ShardId(1), places, None).await.unwrap();
    let placement = writer.sharded().unwrap().home().placement();
    let evidence = logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1)], statement: bytes::Bytes::from_static(b"terminated by the operator"),
    };
    let loss = crate::OwnerLoss { shard: ShardId::HOME, successor: Uuid::from_u128(0x484f_4d45), evidence };
    let refused = writer.declare_owners_lost(vec![loss]).await.unwrap_err();
    assert_eq!(refused.code.name, crate::errors::TOPOLOGY_INVALID.name, "{refused:?}");
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("DeclareLost")), "it names the database's declaration: {refused:?}");
    assert_eq!(writer.sharded().unwrap().home().placement(), placement, "nothing was declared");
    assert!(writer.sharded().unwrap().home().declared_losses().is_empty(), "home holds no declared loss");
}

/// SHARD-v2 R60 L8, the receiver's side (unrun; GUESSED fixtures: a split to a named node in a runtime that names none leaves the
/// receiver placed, seated nowhere it starts, and with no root listed, as a receiver lost before its first root reached home; the
/// replaced keepers leave its database without a quorum): the successor rebuilds the base the `Place` gives, re-adopts home's tail
/// through the `Place` (retained by the giver-trim rule), lists a root of its own above the `Place` before the `Restored`, and home
/// records the `Adoption`. The receipt names the loss with `f_s` the `Place`, and the moved row is read at the successor.
#[tokio::test]
async fn a_receiver_lost_before_any_root_of_it_was_listed_re_adopts_from_its_giver_s_retained_tail() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_value::id::Place;

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane::default().start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    cell.at(1_000_000);
    let moved = rtdb_tx::transact::GuardedWrite { anchor: Place::At([0x50, 0, 0, 0]), ..put(1, 1, "moved before the split") };
    writer.shard_transact(&moved).await.unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let handoff = writer.sharded_or_refuse().unwrap().split_to_node(ShardId::HOME, ShardId(1), places, "node-b").await.unwrap();
    assert!(writer.sharded().unwrap().roots().iter().all(|root| root.shard != ShardId(1)), "no root of the receiver is listed");
    assert!(writer.sharded().unwrap().writer(ShardId(1)).is_none(), "the receiver runs nowhere here");

    cell.logs.replace_keepers(2_000_000);
    let successor = Uuid::from_u128(0x5348_4152_4452_3638);
    let evidence = logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
        statement: bytes::Bytes::from_static(b"terminated by the operator"),
    };
    let restored = writer.declare_owners_lost(vec![crate::OwnerLoss { shard: ShardId(1), successor, evidence }]).await.unwrap().into_restore()
        .expect("a receiver lost before its first root re-adopts through its successor and the database restores in place");
    assert!(matches!(restored.causes.as_slice(),
        [rtdb_history::lineage::Cause::OwnerLost { shard: 1, successor: named, frontier, .. }] if *named == successor && *frontier == handoff.place.0),
        "f_s is the Place: {:?}", restored.causes);

    let sharded = writer.sharded().unwrap();
    let placement = sharded.home().placement();
    assert_eq!(placement.stream_of(ShardId(1)).map(|stream| stream.database()), Some(successor));
    assert!(placement.adopted(ShardId(1), handoff.place.0), "home records the successor's Adoption of the Place");
    let root = sharded.roots().into_iter().find(|root| root.shard == ShardId(1)).expect("the successor's root is listed");
    assert!(root.frontier > handoff.place, "the successor's root lies above the Place, so its re-adoption is durable");
    let successor_writer = sharded.writer(ShardId(1)).expect("the successor runs here");
    assert!(successor_writer.head().live().row_count() == 0 || successor_writer.applied_through() > handoff.place,
        "the successor holds the giver's state through the Place");
}

/// SHARD-v2 R60 L4, L5, S4, an owner seated on another node (unrun; GUESSED fixtures: a runtime on `node-a` with no peer front,
/// seat journal or candidates; a split to `node-b` leaves shard 1 seated there, started nowhere in this test, and unrooted; the
/// replaced keepers leave its database without a quorum): its loss is no longer refused. Home runs the procedure with a transient
/// successor seat, which re-adopts and lists its root, and hands it back to `node-b` once the `Restored` committed: the succession
/// raised the shard's epoch and moved its stream, its seat stays `node-b`, and no writer of it runs here.
#[tokio::test]
async fn an_owner_seated_on_another_node_is_succeeded_here_and_handed_back_to_its_seat_after_the_restore() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    ShardPlane { node: Some("node-a".to_owned()), ..ShardPlane::default() }
        .start_fixture(&mut writer, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
    let handoff = writer.sharded_or_refuse().unwrap().split_to_node(ShardId::HOME, ShardId(1), places, "node-b").await.unwrap();
    let epoch = writer.sharded().unwrap().home().placement().epoch(ShardId(1)).expect("shard 1 is placed");

    cell.logs.replace_keepers(2_000_000);
    let successor = Uuid::from_u128(0x5348_4152_4452_3639);
    let evidence = logkeeper_contract::LossEvidence {
        keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
        statement: bytes::Bytes::from_static(b"terminated by the operator"),
    };
    let restored = writer.declare_owners_lost(vec![crate::OwnerLoss { shard: ShardId(1), successor, evidence }]).await.unwrap().into_restore()
        .expect("an owner seated on another node is declared lost, never refused unsupported");
    assert!(restored.cut.is_some(), "the receipt names the cut");

    let sharded = writer.sharded().unwrap();
    let placement = sharded.home().placement();
    assert_eq!(placement.epoch(ShardId(1)), Some(epoch + 1), "the successor's authority is the next epoch");
    assert_eq!(placement.stream_of(ShardId(1)).map(|stream| stream.database()), Some(successor), "and its database");
    assert_eq!(placement.seat_of(ShardId(1)), Some("node-b"), "the seat that starts the successor is unchanged");
    assert!(sharded.writer(ShardId(1)).is_none(), "the transient successor seat was handed back to node-b");
    assert!(sharded.roots().iter().any(|root| root.shard == ShardId(1) && root.frontier > handoff.place),
        "node-b starts the successor from the root listed above its Place");
    assert!(sharded.home().declared_losses().is_empty(), "the loss ended with its Restored");
}
