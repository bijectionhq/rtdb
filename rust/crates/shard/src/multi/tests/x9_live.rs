//! Liveness of the X9 trim floor (SHARD-v2 §4 X6, X8, X9, §7): a participant's node gone for good, or a coordinator's, does
//! not stall the floor forever. The silent shard is found within one detection interval ([`Home::await_stalled`]), its
//! seat is failed over ([`fail_over_stalled`]), its successor is owed what the dead seat was owed under the new epoch and
//! writes it before it serves (X6), and the floor advances. Every fixture below is a guess, written unrun.

use std::{collections::{BTreeMap, BTreeSet}, time::Duration};

use rtdb_fold_persisted::catalog::{ShardRoot, root_name, shard_catalog_id};
use rtdb_format::log_record::shard::{HolderSlots, Share, ShareKind, XactOutcome};
use rtdb_value::object::ObjectRef;

use super::remote_topology::Loopback;
use super::*;
use crate::multi::collection_evidence::{CurrentIncarnation, ShardStorageView, home_line};
use crate::multi::failover::driver::{FailoverDriver, Intervals, SeatSource};
use crate::multi::remote::seat_candidates::Candidates;
use crate::{OwnStorage, Seat, fail_over_stalled};

const COORDINATOR: ShardId = ShardId(1);
const PARTICIPANT: ShardId = ShardId(2);
const DETECTION: Duration = Duration::from_millis(50);

/// The transaction shard 1 coordinates over itself and shard 2, granted through its own port: `(v, v + 1)`, and the slots
/// Home's take reserved for shard 2, its holder (R87 X1-S).
async fn coordinate(port: &OwnLogPort) -> (ShardGrant, HolderSlots) {
    let ask = XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: COORDINATOR, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: [9; 32], participants: BTreeSet::from([COORDINATOR, PARTICIPANT]),
        scoped: None,
    };
    let granted = port.grant_xact(ask).await.unwrap();
    let [grant] = granted.grants.as_slice() else { panic!("one grant") };
    (*grant, *granted.holders.get(&PARTICIPANT).expect("Home's take reserved the holder's slots"))
}

/// The coordinator's `Refuse` `Xact` (no acknowledgement of the hold is needed to refuse), appended through its port.
async fn refuse(port: &OwnLogPort, grant: ShardGrant, slots: HolderSlots) -> Bound {
    let record = Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction: [9; 32], coordinator: COORDINATOR, outcome: XactOutcome::Refuse,
        writes: vec![
            Share { kind: ShareKind::Coordinator, hold: None, shard: COORDINATOR, payload: Vec::new(), sections: Vec::new() },
            Share { kind: ShareKind::Holder(slots), hold: None, shard: PARTICIPANT, payload: Vec::new(), sections: Vec::new() },
        ],
        scoped: None,
    });
    port.submit(FrameBatch {
        terms: Default::default(), shard: COORDINATOR, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), record)],
    }).await.unwrap().unwrap()
}

fn seats(loopback: &Loopback, shards: &[ShardId]) -> BTreeMap<ShardId, Seat> {
    shards.iter().map(|shard| (*shard, Seat { database: loopback.database_of(shard.0), node: "a".to_owned() })).collect()
}

fn root_of(bound: &Bound, since: u64) -> ShardRoot {
    let catalog = shard_catalog_id(rtdb_value::coord::SpaceId([0; 32]), COORDINATOR);
    let _ = since;
    ShardRoot {
        shard: COORDINATOR, places: Vec::new(),
        root: ObjectRef { name: root_name(catalog, rtdb_value::coord::Lsn(bound.lsn.0)), digest: [7; 32] },
        frontier: bound.through, through: rtdb_value::coord::Lsn(bound.lsn.0),
    }
}

/// Asks `port` for grants until home no longer holds a transaction open at `coordinator`: a grant takes what home owes the
/// shard first (X6), so the copy lands before the shard serves anything.
async fn serve_until_closed(loopback: &Loopback, port: &OwnLogPort, shard: ShardId, epoch: u64, coordinator: ShardId) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while loopback.database.home.oldest_pending_copy(coordinator).is_some() {
            let _ = port.grant(ask(shard, epoch, HOME_EPOCH)).await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await.expect("the X9 floor advances once the seat is failed over");
}

/// A participant's node dies with an open `Xact`: its seat is failed over after one detection interval, the successor
/// writes the copy before it serves, and the coordinator's floor advances, so its trim proceeds.
#[tokio::test]
async fn a_dead_participant_is_failed_over_and_its_successor_writes_the_copy_so_the_coordinator_trims() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let home = &loopback.database.home;
    let (grant, slots) = coordinate(&ports[&COORDINATOR]).await;
    let bound = refuse(&ports[&COORDINATOR], grant, slots).await;
    assert_eq!(home.oldest_pending_copy(COORDINATOR), Some(grant.version), "the participant's copy is not durable: the floor holds");
    assert_eq!(home.await_stalled(DETECTION).await, vec![PARTICIPANT], "the silent participant is the one stalled shard");

    let failed = fail_over_stalled(home, &*loopback.shards(), DETECTION, &nodes, &seats(&loopback, &[PARTICIPANT]), None).await.unwrap();
    assert_eq!((failed.len(), failed[0].shard, failed[0].epoch), (1, PARTICIPANT, 2));
    let successor = loopback.node_of(2, loopback.side(home)).await;
    serve_until_closed(&loopback, &successor, PARTICIPANT, 2, COORDINATOR).await;
    assert_eq!(home.oldest_pending_copy(COORDINATOR), None, "the successor's copy is durable: the floor advanced");
    assert!(home.await_stalled(DETECTION).await.is_empty(), "nothing is stalled once the transaction closed");

    // C's trim proceeds below the root that covers the Xact: nothing holds the segment any more.
    let root = root_of(&bound, 0);
    let since = home.placement().stream_of(COORDINATOR).map_or(0, |stream| stream.since);
    assert!(crate::multi::sharded::trim_due(&root, Version(since), None, false, home.oldest_pending_copy(COORDINATOR)),
        "the floor no longer holds the Xact: the trim is due");
}

/// The coordinator dies before its `Xact` is durable: its seat is failed over, home reads its stream through the installed
/// end (X7) and voids the transaction, and each participant writes a `Void` copy. The floor advances.
#[tokio::test]
async fn a_dead_coordinator_is_failed_over_and_its_transaction_closes_with_void_copies() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let home = &loopback.database.home;
    let (grant, _) = coordinate(&ports[&COORDINATOR]).await;
    assert!(home.ack_holds(PARTICIPANT).unwrap(), "the participant acknowledged its hold, so only the coordinator's Xact is awaited");
    assert_eq!(home.await_stalled(DETECTION).await, vec![COORDINATOR]);

    let failed = fail_over_stalled(home, &*loopback.shards(), DETECTION, &nodes, &seats(&loopback, &[COORDINATOR]), None).await.unwrap();
    assert_eq!(failed[0].shard, COORDINATOR);
    assert_eq!(home.xact_end(grant.version).await.unwrap(), XactEnd::Void, "no Xact at the installed end: the transaction is void");
    let successor = loopback.node_of(1, loopback.side(home)).await;
    tokio::join!(
        serve_until_closed(&loopback, &successor, COORDINATOR, 2, COORDINATOR),
        serve_until_closed(&loopback, &ports[&PARTICIPANT], PARTICIPANT, 1, COORDINATOR),
    );
    assert_eq!(home.oldest_pending_copy(COORDINATOR), None, "every participant's Void copy is durable: the floor advanced");
}

/// R1's `collected_before` advances after the failover: once the copy lands and the coordinator trims below its root, the
/// collection pass certifies the trimmed positions and the remote shard's evidence maps its root onto its frontier.
#[tokio::test]
async fn collected_before_advances_after_a_participant_is_failed_over() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let home = &loopback.database.home;
    let (grant, slots) = coordinate(&ports[&COORDINATOR]).await;
    let bound = refuse(&ports[&COORDINATOR], grant, slots).await;
    let root = root_of(&bound, 0);
    let database = loopback.database_of(1);
    let since = home.placement().stream_of(COORDINATOR).map_or(0, |stream| stream.since);
    let due = |floor| crate::multi::sharded::trim_due(&root, Version(since), None, false, floor);
    assert!(!due(home.oldest_pending_copy(COORDINATOR)), "stalled: no trim below the open floor, so collected_before cannot move");

    fail_over_stalled(home, &*loopback.shards(), DETECTION, &nodes, &seats(&loopback, &[PARTICIPANT]), None).await.unwrap();
    let successor = loopback.node_of(2, loopback.side(home)).await;
    serve_until_closed(&loopback, &successor, PARTICIPANT, 2, COORDINATOR).await;
    assert!(due(home.oldest_pending_copy(COORDINATOR)), "the floor advanced: the trim is due");
    let home_writer = loopback.database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    loopback.databases.trim(database, &root, home_writer.head()).await.unwrap();
    loopback.databases.collect_below(database, logkeeper_contract::Lsn(root.through.0 + 1));
    let storage: OwnStorage = loopback.shards().storage(database).await.unwrap();
    let view = ShardStorageView {
        current: Some(CurrentIncarnation { storage: Some(storage), since: Version(since), root: Some(root.clone()), frames: None }),
        retired: Vec::new(),
    };
    assert_eq!(home_line(&view, Version(root.frontier.0 + 10)), Some(root.frontier),
        "collected_before advanced to the root's frontier after the failover");
}

/// The driver of `home` over `loopback`'s databases, with short intervals and the fixed `seats` (guessed fixture: the
/// loopback places shards seatless, so the seat source names them).
fn driver(loopback: &Loopback, home: &Arc<Home>, shards: &[ShardId]) -> FailoverDriver {
    let fixed = seats(loopback, shards);
    let source: SeatSource = Box::new(move |_| fixed.clone());
    FailoverDriver {
        home: Arc::clone(home), databases: loopback.shards(), seat_intents: None, candidates: Arc::new(Candidates::of(&["a", "b"])),
        database: loopback.database_of(1), node: "b".to_owned(),
        intervals: Intervals { slot_window_max: Duration::from_millis(10), detection: DETECTION }, seats: Arc::new(source),
    }
}

/// SHARD-v2 §4 X9: no caller drives the failover by hand. Home's timer finds the silent participant within the interval
/// (slot window plus detection), fails it over, its successor writes the copy and the floor advances.
#[tokio::test]
async fn the_timer_fails_over_a_silent_participant_and_the_floor_advances() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let home = &loopback.database.home;
    let (grant, slots) = coordinate(&ports[&COORDINATOR]).await;
    refuse(&ports[&COORDINATOR], grant, slots).await;
    assert_eq!(home.oldest_pending_copy(COORDINATOR), Some(grant.version), "the participant's copy is not durable: the floor holds");

    let _timer = driver(&loopback, home, &[PARTICIPANT]).spawn();
    let reseated = tokio::time::timeout(Duration::from_secs(5), async {
        while home.placement().epoch(PARTICIPANT) != Some(2) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await;
    assert!(reseated.is_ok(), "the timer failed the silent participant over within the interval");
    let successor = loopback.node_of(2, loopback.side(home)).await;
    serve_until_closed(&loopback, &successor, PARTICIPANT, 2, COORDINATOR).await;
    assert_eq!(home.oldest_pending_copy(COORDINATOR), None, "the successor's copy is durable: the floor advanced");
}
