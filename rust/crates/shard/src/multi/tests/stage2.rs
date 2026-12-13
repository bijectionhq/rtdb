//! Stage 2 (SHARD-v1 §9, V7; SHARD-v2 §4): a shard whose stream lives in its own database appends there through its own port,
//! home grants it only below a version lease durable in home's log, a new home resumes above that lease and owes the
//! shard a beacon, and a cross-shard transaction spans separate logs, each participant's port acknowledging its hold and
//! appending the copy home owes it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::{CopyKind, Share, ShareKind, XactOutcome};
use uuid::Uuid;

use super::*;

const TRANSACTION: [u8; 32] = [8; 32];

/// One share of the `Xact` the reply `granted` frames, coordinated by `coordinator` (R87 X.37.1): the coordinator's is its
/// Coordinator share, every other a Holder at the slots Home's take reserved for it.
fn share(granted: &crate::Granted, coordinator: ShardId, shard: ShardId, payload: Vec<u8>) -> Share {
    let kind = if shard == coordinator {
        ShareKind::Coordinator
    } else {
        ShareKind::Holder(*granted.holders.get(&shard).expect("Home's take reserved slots for every holder"))
    };
    Share { kind, hold: None, shard, payload, sections: Vec::new() }
}

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x5_0000 + u128::from(shard)) }

/// A database whose shards `1..shards` own one quarter each from `0x40` and each write their own log; with the ports.
async fn staged(shards: u32) -> (Database, Arc<MemoryShardDatabases>, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let databases = Arc::new(MemoryShardDatabases::new());
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        let port = crate::multi::own::own_log::stream_to_own(
            &database.home, ShardId(shard), Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(shard), 16, None,
        ).await.unwrap();
        ports.insert(ShardId(shard), Arc::new(port));
    }
    (database, databases, ports)
}

/// The shards whose frames home's log holds, with each frame's version.
fn home_streams(database: &Database) -> Vec<(u32, Version)> {
    database.log.frames().into_iter().map(|(lsn, frame)| (frame.coordinates.stream.ordinal(), frame.version(lsn).unwrap())).collect()
}

/// The records `database` holds of `shard`'s stream, with their versions.
/// The records of `shard`'s own log, by version. A frame of sections (Pass B, a transaction's `TxBatch` among them)
/// is not a record of its own here, so only a bare `Beacon` reads as one.
fn own_records(databases: &MemoryShardDatabases, shard: u32) -> Vec<(Version, Record)> {
    databases.frames(database_of(shard)).unwrap().into_iter()
        .inspect(|(_, frame)| assert_eq!(frame.coordinates.stream.ordinal(), shard, "an own log holds its shard's stream only"))
        .filter(|(_, frame)| frame.sections.is_empty())
        .map(|(lsn, frame)| (frame.version(lsn).unwrap(), frame.record)).collect()
}

/// N = 2: the shard's frames above `Stream` land in its own log, none in home's, below the lease home holds; home
/// takes the shard as complete through them.
#[tokio::test]
async fn a_shard_moved_to_its_own_database_appends_there_below_home_s_lease() {
    let (database, databases, ports) = staged(2).await;
    let since = database.home.placement().stream_of(ShardId(1)).unwrap().since;
    assert_eq!(database.home.placement().stream_of(ShardId(1)).unwrap().database(), database_of(1));
    let (through, _) = database.home.version_lease().expect("a moved shard's first grant needs home's lease");
    let mut one = database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;

    let receipt = one.transact(&[delete(b"a", ONE)]).await;
    let v = Version(version(&receipt[0]));
    assert!(v.0 > since && v <= through, "a version above Stream, within the lease (V7)");
    assert!(databases.frames(database_of(1)).unwrap().into_iter()
        .any(|(lsn, frame)| frame.version(lsn).unwrap() == v && crate::owner::writer::holds_transaction(&frame.sections)));
    assert!(!home_streams(&database).iter().any(|(stream, at)| *stream == 1 && at.0 > since), "home's log holds none of it");
    assert!(database.home.completeness(ShardId(1), v).await.unwrap());
    assert_eq!(database.home.stream_head(ShardId(1)), Some(v));

    // A submission through home's log above Stream appends nothing there.
    let grant = database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await;
    if let Ok(granted) = grant {
        let refused = database.home.submit(FrameBatch {
            terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
            frames: vec![ShardFrame::record(granted.grants[0].version, Record::Beacon)],
        }).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::SHARD_STALE);
    }
}

/// N = 1 is unchanged: no shard moved, no lease, no own database.
#[tokio::test]
async fn a_database_that_moves_no_shard_takes_no_lease_and_creates_no_database() {
    let (database, databases, _) = staged(1).await;
    assert_eq!(database.home.version_lease(), None);
    assert!(database.home.placement().own_streams().next().is_none());
    assert!(databases.frames(database_of(1)).is_none());
}

/// V7: a grant whose time would pass the lease waits for a renewal, which lands on home's stream, and is then granted
/// within the new lease.
#[tokio::test]
async fn a_grant_past_the_lease_waits_for_its_renewal() {
    let (database, _, ports) = staged(2).await;
    let (through, until) = database.home.version_lease().unwrap();
    let late = Timestamp(until.0 + 1);
    let mut asked = ask(ShardId(1), 1, HOME_EPOCH);
    asked.asks[0].floor = late;
    asked.asks[0].time = TimeReq::Observed(late.0);
    let granted = ports[&ShardId(1)].grant(asked).await.unwrap();
    let (renewed_through, renewed_until) = database.home.version_lease().unwrap();
    assert!(renewed_until > until && renewed_through >= through, "the renewal leased further");
    let time = granted.grants[0].time.unwrap();
    assert!(late <= time && time <= renewed_until, "the grant falls within the new lease");
    assert!(database.log.frames().iter().filter(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Lease { lease_v, .. }) if lease_v > 0)).count() >= 2);
}

#[tokio::test]
async fn a_pending_place_cannot_stall_renewal_for_an_unrelated_shard() {
    let (database, _, ports) = staged(4).await;
    let (_, lease_t) = database.home.version_lease().unwrap();
    let place = Record::Shard(ShardRecord::Place {
        places: vec![tail_of_one()], shard: ShardId(2), epoch: 1, seat: None,
    });
    let pending = database.home.begin_placement(place).await.unwrap();
    let mut ask = ask(ShardId(3), 1, HOME_EPOCH);
    ask.asks[0].floor = Timestamp(lease_t.0 + 1);
    ask.asks[0].time = TimeReq::Observed(lease_t.0 + 1);
    let grant = tokio::time::timeout(std::time::Duration::from_secs(5), ports[&ShardId(3)].grant(ask))
        .await.unwrap().unwrap();
    assert!(grant.grants[0].time.unwrap() > lease_t);
    assert!(grant.grants[0].version > pending.version());
}

/// Home's log that loses the answer of its first append holding a version lease (a Control `Lease`), which does
/// not land, and appends every other frame through.
struct FailsRenewal {
    inner: Arc<MemoryHomeLog>,
    armed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl HomeLog for FailsRenewal {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> { self.inner.raise_version_ceiling(ceiling).await }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> {
        let leasing = frames.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Lease { lease_v, .. }) if *lease_v > 0));
        if leasing && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The renewal's append failed"));
        }
        self.inner.append(frames).await
    }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> { self.inner.stream_end(shard, after).await }
}

/// V7: a lease renewal that fails leaves the lease where it was (none yet), and the waiting caller starts another, which
/// lands. Written unrun (VERIFY-DEBT, SHARD-v1 stage 2 own logs); GUESSED fixture: `Home::new` over a wrapped
/// `MemoryHomeLog`, as `lost_global.rs` builds its database.
#[tokio::test]
async fn a_lease_renewal_that_fails_is_retried_and_lands() {
    let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
    let log = Arc::new(FailsRenewal { inner: Arc::clone(&inner), armed: std::sync::atomic::AtomicBool::new(true) });
    let home = Home::new(log.clone() as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
    let database = Database::over(home, inner);
    database.home.begin_prepare(ShardId(1), database_of(0), 16).unwrap().0.commit().await.unwrap();
    assert!(database.home.version_lease().is_none(), "no lease before the first renewal");
    let (through, until) = tokio::time::timeout(std::time::Duration::from_secs(5), database.home.ensure_lease())
        .await.expect("a failed renewal does not strand its waiter").unwrap();
    assert!(!log.armed.load(std::sync::atomic::Ordering::SeqCst), "the first renewal was the one that failed");
    assert_eq!(database.home.version_lease(), Some((through, until)), "the retried renewal's lease is the one home holds");
    assert!(database.log.frames().iter().any(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Lease { lease_v, .. }) if lease_v > 0)),
        "the lease is durable in home's log");
}

/// V7 on home failover: the new home resumes above the old lease, so it grants no version or time twice; it does not
/// take the shard as complete through the old lease until the shard's beacon lands in its own log, above every
/// version the old home could have granted it.
#[tokio::test]
async fn a_new_home_resumes_above_the_lease_and_the_beacon_closes_it() {
    let (database, databases, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let mut one = database.writer_on(ShardId(1), 1, Arc::clone(port) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await[0].as_ref().unwrap();
    let (through, until) = database.home.version_lease().unwrap();

    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    let epoch = reseated.home_epoch();
    assert!(!reseated.completeness(ShardId(1), through).await.unwrap(), "the old lease may hide a frame still to land");
    port.follow(Arc::clone(&reseated)).await.unwrap();
    reseated.beacon().await.unwrap();
    assert!(reseated.owes(ShardId(1)));

    let granted = port.grant(ask(ShardId(1), 1, epoch)).await.unwrap();
    assert!(!reseated.owes(ShardId(1)), "the port appended the beacon before it was granted");
    let beacon = own_records(&databases, 1).into_iter().find(|(_, record)| matches!(record, Record::Beacon)).unwrap().0;
    assert!(beacon > through, "the beacon lies above every version the old lease covered");
    assert!(granted.grants[0].version > beacon);
    assert!(granted.grants[0].time.unwrap() > until, "no time the old lease covered is granted again");
    assert!(reseated.completeness(ShardId(1), through).await.unwrap(), "once the beacon landed, the old lease's gaps are holes");
}

/// A reopen takes the shard's own database over: an append through the old seat is fenced and appends nothing.
#[tokio::test]
async fn a_takeover_fences_every_earlier_seat_of_an_own_database() {
    let databases = MemoryShardDatabases::new();
    let first = databases.create(database_of(1)).await.unwrap();
    let second = databases.take_over(database_of(1)).await.unwrap();
    let frame = |at: u64| LoggedFrame::record(
        rtdb_history::frame_header::FrameCoordinates {
            stream: FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: HOME_EPOCH.0 },
            offset: 0, ordinal: 0,
        },
        Record::Beacon,
    );
    let fenced = first.append(vec![frame(1)]).await.unwrap_err();
    assert_eq!(fenced.code, rtdb_log::errors::WRITER_FENCED);
    let recorded = Arc::new(super::owner_segments::Recorded::default());
    second.register_owner(recorded.registrar(ShardId(1), 1)).await.unwrap();
    second.append(vec![frame(1)]).await.unwrap();
    assert_eq!(databases.frames(database_of(1)).unwrap().len(), 1);
    databases.dispose(database_of(1)).await.unwrap();
    assert!(!databases.live(database_of(1)));
    assert!(second.append(vec![frame(2)]).await.is_err(), "a disposed database takes no append");
}

/// SHARD-v2 §4 across separate logs at N = 2 and N = 4: each participant acknowledges its hold when its port takes it,
/// which no record of its log holds; the coordinator's `Xact` lands in its own log and decides the transaction; each
/// other participant's copy lands in the log its stream lives in, home's in home's log and each moved shard's in its
/// own, at the versions home chose.
#[tokio::test]
async fn a_cross_shard_transaction_commits_across_separate_logs() {
    for shards in [2, 4] {
        let (database, databases, ports) = staged(shards).await;
        let coordinator = ShardId(1);
        let port = &ports[&coordinator];
        let mut participants = BTreeSet::from([ShardId::HOME]);
        participants.extend(ports.keys().copied());
        let granted = port.grant_xact(XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
            shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
            ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
            transaction: TRANSACTION, participants: participants.clone(),
            scoped: None,
        }).await.unwrap();
        let grant = granted.grants[0];
        let v = grant.version;
        // The other participants' ports take their holds and append what home owes them, as their idle lanes do.
        for (shard, other) in ports.iter().filter(|(shard, _)| **shard != coordinator) {
            other.forwarded(*shard, Version(0), Version(0)).await.unwrap();
        }
        port.xact_ready(v).await.unwrap();
        for shard in ports.keys() {
            assert!(own_records(&databases, shard.0).iter().all(|(at, _)| *at != v),
                "a hold is a message: shard {} holds no record at v in its own log (N = {shards})", shard.0);
        }

        let xact = Record::Shard(ShardRecord::Xact {
            v: v.0, transaction: TRANSACTION, coordinator, outcome: XactOutcome::Commit,
            writes: participants.iter().map(|shard| share(&granted, coordinator, *shard, vec![1, 2])).collect(),
            scoped: None,
        });
        port.submit(FrameBatch {
            terms: Default::default(), shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
            frames: vec![ShardFrame::record(grant.terminal.unwrap(), xact)],
        }).await.unwrap().unwrap();
        assert_eq!(port.xact_end(v).await.unwrap(), XactEnd::Commit);
        assert!(own_records(&databases, 1).iter().any(|(_, record)| matches!(record, Record::Shard(ShardRecord::Xact { .. }))));

        // Each other participant's next call appends its copy first.
        for (shard, each) in ports.iter().filter(|(shard, _)| **shard != coordinator) {
            each.forwarded(*shard, Version(0), Version(0)).await.unwrap();
            assert!(own_records(&databases, shard.0).iter()
                .any(|(at, record)| *at > Version(v.0 + 1) && matches!(record, Record::Shard(ShardRecord::Copy { v: named, kind: CopyKind::Xact { .. } }) if *named == v.0)),
                "shard {} copies the transaction in its own log", shard.0);
        }
        for shard in participants {
            assert!(database.home.completeness(shard, v).await.unwrap(), "its copy landed, so it is complete through v");
        }
    }
}

#[tokio::test]
async fn a_quiesced_owner_still_delivers_the_preexisting_xact_obligations() {
    use crate::{multi::actor::lane::{Job, Lane, Routes}, owner::reply::Reply};

    let (database, databases, ports) = staged(3).await;
    let coordinator = ShardId(1);
    let holder = ShardId(2);
    let port = &ports[&coordinator];
    let granted = port.grant_xact(XactAsk { guards: BTreeSet::new(),
        shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        vector_seen: 0, span: None, joined: Vec::new(), scoped: None,
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION, participants: BTreeSet::from([coordinator, holder]),
    }).await.unwrap();
    let grant = granted.grants[0];
    assert!(database.home.owes(holder));

    let holder_port = Arc::clone(&ports[&holder]) as Arc<dyn ShardPort>;
    let writer = database.writer_on(holder, 1, Arc::clone(&holder_port)).await;
    let routes = Arc::new(Routes::new(Arc::clone(&database.home)));
    let gate = Arc::new(UnpublishedGate::new(holder_port, 1 << 20));
    let lane = Lane::spawn(writer, routes.open(holder), Arc::clone(&routes), gate, Arc::new(tokio::sync::Notify::new()), None);
    lane.halt();
    let (reply, mut pending) = tokio::sync::oneshot::channel();
    routes.dispatch(Job { request: crate::ShardRequest::Plain(delete(b"still-queued", TWO)).into(), hops: 0, reply: Reply::Receipt(reply) });

    let patience = std::time::Duration::from_secs(2);
    tokio::time::timeout(patience, port.xact_ready(grant.version)).await.unwrap().unwrap();
    let refused = Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction: TRANSACTION, coordinator, outcome: XactOutcome::Refuse,
        writes: [coordinator, holder].into_iter().map(|shard| share(&granted, coordinator, shard, vec![])).collect(),
        scoped: None,
    });
    port.submit(FrameBatch {
        terms: Default::default(), shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), refused)],
    }).await.unwrap().unwrap();
    tokio::time::timeout(patience, async {
        while !own_records(&databases, holder.0).iter().any(|(_, record)| matches!(
            record, Record::Shard(ShardRecord::Copy { v, kind: CopyKind::Refuse }) if *v == grant.version.0,
        )) {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert_eq!(pending.try_recv().unwrap_err(), tokio::sync::oneshot::error::TryRecvError::Empty);
    let (_, mut queue) = lane.rest().await.unwrap();
    assert!(queue.try_recv().is_ok());
}

/// Stage 2 failover (SHARD-v1 §9; X6, X7): the shard's database is taken over, which fences the dead writer's seat, and
/// home's fence bumps the shard's epoch and installs the end of the transaction it coordinated, read from its own log:
/// no `Xact` there, so it is voided on every participant, each in the log its stream lives in.
#[tokio::test]
async fn a_failed_over_own_stream_shard_is_fenced_and_its_undecided_transaction_voided() {
    let (database, databases, ports) = staged(2).await;
    let old = &ports[&ShardId(1)];
    let granted = old.grant_xact(XactAsk { guards: BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: TRANSACTION,
        participants: BTreeSet::from([ShardId::HOME, ShardId(1)]),
        scoped: None,
    }).await.unwrap();
    let v = granted.grants[0].version;
    old.xact_ready(v).await.unwrap();

    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let (failed, port) = fail_over_own(&database.home, Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(1), ShardId(1), 1,
        &nodes, "a").await.unwrap();
    assert_eq!((failed.epoch, failed.node.as_deref()), (2, Some("b")));
    assert_eq!(database.home.xact_end(v).await.unwrap(), XactEnd::Void);
    assert_eq!(database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap_err().code, crate::errors::SHARD_STALE, "the old epoch is fenced (V9)");

    // The successor's first call appends its own Void copy, owed under its epoch.
    port.grant(ask(ShardId(1), 2, HOME_EPOCH)).await.unwrap();
    assert!(own_records(&databases, 1).iter().any(|(_, record)| matches!(record, Record::Shard(ShardRecord::Copy { v: named, kind: CopyKind::Void }) if *named == v.0)));
    assert!(database.home.completeness(ShardId(1), v).await.unwrap());
}

/// Migration back (SHARD-v1 §8, SHARD-v2 §2): merging a moved shard into home copies its tail, read from its own log,
/// into home's `Adopted`, ends the shard and gives its stream back to home's log, retiring its database (kept until P2′ holds).
#[tokio::test]
async fn merging_a_moved_shard_into_home_copies_its_tail_and_retires_its_database() {
    let (database, databases, ports) = staged(2).await;
    let port = &ports[&ShardId(1)];
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer_on(ShardId(1), 1, Arc::clone(port) as Arc<dyn ShardPort>).await;
    let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);

    let giver_root = super::listed_root(&home, one.shard());
    let merged = merge_own_into_home(&database.home, port, databases.as_ref(), one, &mut home, giver_root, u64::MAX, None).await.unwrap();
    assert_eq!(home.applied_through(), Version(written), "home's state holds the moved shard's tail");
    assert!(home.adopted(merged.handoff.place));
    assert_eq!(database.home.route(ONE).shard, ShardId::HOME);
    assert!(database.home.placement().stream_of(ShardId(1)).is_none(), "the stream is back in home's log");
    assert!(databases.live(database_of(1)), "the shard's database is retired, kept seatable until P2′ holds (R60 P1 §4)");
    let adopted = merged.adopted.unwrap();
    let (_, frame) = database.log.frames().into_iter().find(|(lsn, _)| *lsn == adopted.lsn).unwrap();
    let Record::Shard(ShardRecord::Adopted { tail: rtdb_format::log_record::shard::AdoptedTail::Copied(copied), .. }) = frame.record else {
        panic!("a stage-2 Adopted copies its tail");
    };
    let versions: Vec<u64> = copied.iter().map(|bytes| rtdb_tx::log_entry::decode_copied(bytes, &rtdb_shard_proof::PlacedRecordCodec).unwrap().0.0).collect();
    assert!(versions.contains(&written));
    let served = version(&home.transact(&[delete(b"b", ONE)]).await[0]);
    assert!(served > adopted.through.0, "home serves the merged places");
}

/// A home that crashed between `Prepare` and `Stream` leaves a prepared database no stream names; the next home
/// disposes of it, and of no database a stream names.
#[tokio::test]
async fn a_prepared_database_no_stream_names_is_disposed_of() {
    let (database, databases, _) = staged(2).await;
    let orphan = database_of(9);
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    database.home.begin_global(Record::Shard(ShardRecord::Prepare { shard: ShardId(2), database: orphan, capacity: 16 })).unwrap().commit().await.unwrap();
    databases.create(orphan).await.unwrap();
    assert_eq!(dispose_prepared(&database.home, databases.as_ref()).await.unwrap(), vec![orphan]);
    assert!(!databases.live(orphan));
    assert!(databases.live(database_of(1)), "a database a stream names stays");
}

/// A split that crashed after `Prepare` and before `Place` leaves the receiver empty (SHARD-v2 §2: nothing is written into a
/// receiver before the `Place` that names it is durable), and home's collection selects it by its `Prepare` alone, to drive
/// it to disposal; the shard writer refuses every write it owes the receiver before the `Place` names it.
#[tokio::test]
async fn a_receiver_prepared_and_never_placed_holds_nothing_and_is_selected_for_disposal() {
    let (database, databases, ports) = staged(2).await;
    let orphan = database_of(9);
    database.home.begin_global(Record::Shard(ShardRecord::Prepare { shard: ShardId(2), database: orphan, capacity: 16 })).unwrap().commit().await.unwrap();
    databases.create(orphan).await.unwrap();
    assert!(databases.frames(orphan).unwrap().is_empty(), "a prepared receiver holds nothing but its empty genesis");
    let placement = database.home.placement();
    assert!(placement.epoch(ShardId(2)).is_none(), "no Place names it");
    assert_eq!(placement.unplaced().map(|(shard, own)| (shard, own.database())).collect::<Vec<_>>(), vec![(ShardId(2), orphan)]);
    assert!(placement.unplaced().all(|(_, own)| own.database() != database_of(1)), "a placed shard's database is never selected");

    // Streamed, and still unplaced: the receiver's writer refuses to carry slots, append `Adopted` or re-admit files.
    let port = Arc::new(crate::multi::own::own_log::stream_to_own(
        &database.home, ShardId(3), Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(3), 16, None,
    ).await.unwrap());
    let mut three = database.writer_on(ShardId(3), 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let giver = ports[&ShardId(1)].log();
    assert!(three.carry_slots(giver.as_ref(), Version(0), &[]).await.is_err(), "no slot is carried before the Place");
    let tail = rtdb_format::log_record::shard::AdoptedTail::Copied(Vec::new());
    assert!(three.append_adopted(Version(1), ShardId::HOME, None, tail).await.is_err(), "no Adopted is appended before the Place");
    assert!(databases.frames(database_of(3)).unwrap().is_empty(), "the receiver's database is still empty");

    assert_eq!(dispose_prepared(&database.home, databases.as_ref()).await.unwrap(), vec![orphan]);
    assert!(!databases.live(orphan));
}

fn frame(version: u64, record: Record) -> CommittedFrame { CommittedFrame::record(Version(version), logkeeper_contract::Lsn(version), record) }

/// A follower merges the streams of N = 2 and N = 4 by version, up to the highest version through which home's Marks prove
/// every stream complete, by a frame of its own at or above its last grant or by a fence (V5').
#[test]
fn a_follower_merges_streams_across_logs_up_to_the_lowest_complete_version() {
    for shards in [2u32, 4] {
        // Stream s holds the versions congruent to s modulo `shards`, so they interleave; the last stream stops early.
        let reads: Vec<StreamRead> = (0..shards).map(|shard| {
            let last = if shard == shards - 1 { 10 } else { 40 };
            StreamRead {
                shard: ShardId(shard),
                frames: (1..=last).filter(|v| v % u64::from(shards) == u64::from(shard)).map(|v| frame(v, Record::Beacon)).collect(),
                fenced_through: Version(0),
            }
        }).collect();
        // Home's Mark at 40 lists each stream's last grant: the lagging stream was granted up to 25 and wrote only to 10.
        let marks = Marks::newest(Some(MarkVector { time_floor: None, w: Version(40), last_grant: reads.iter().map(|read| {
            let last = read.frames.last().map_or(Version(0), |frame| frame.version);
            (read.shard, if read.shard.0 == shards - 1 { Version(25) } else { last })
        }).collect() }));
        let merged = merge_streams(&reads, &marks, Version(0)).unwrap();
        let lagging = reads.last().unwrap().reached();
        assert_eq!(merged.frontier, lagging, "the frontier stops where the lagging stream does (N = {shards})");
        let versions: Vec<u64> = merged.frames.iter().map(|(_, frame)| frame.version.0).collect();
        assert!(versions.windows(2).all(|pair| pair[0] < pair[1]), "merged in version order");
        assert_eq!(versions.last().copied(), Some(lagging.0));
        assert!(merged.frames.iter().all(|(shard, frame)| frame.version.0 % u64::from(shards) == u64::from(shard.0)), "each frame keeps its stream");

        // A fence of the lagging shard past its last grant proves it complete through the Mark.
        let mut fenced = reads.clone();
        fenced.last_mut().unwrap().fenced_through = Version(30);
        assert_eq!(merge_streams(&fenced, &marks, Version(0)).unwrap().frontier, Version(40));
        assert!(merge_streams(&fenced, &marks, Version(40)).unwrap().frames.is_empty(), "nothing at or below `after` again");
        // An idle stream needs no frame above its last grant: a Mark that lists it where it stopped proves it.
        assert_eq!(merge_streams(&reads, &Marks::default(), Version(0)).unwrap().frontier, Version(0), "no Mark proves nothing");
    }
}

#[test]
fn a_follower_refuses_streams_that_break_v1() {
    let unordered = StreamRead { shard: ShardId(1), frames: vec![frame(5, Record::Beacon), frame(3, Record::Beacon)], fenced_through: Version(0) };
    assert!(merge_streams(&[unordered], &Marks::default(), Version(0)).is_err());
    let one = StreamRead { shard: ShardId(1), frames: vec![frame(5, Record::Beacon)], fenced_through: Version(0) };
    let other = StreamRead { shard: ShardId(2), frames: vec![frame(5, Record::Beacon)], fenced_through: Version(0) };
    assert!(merge_streams(&[one, other], &Marks::default(), Version(0)).is_err(), "two streams never hold one version");
}

/// The fences a follower reads off home's stream: a `Place` that bumps a shard's epoch, never one that only gives
/// places under the epoch the shard holds.
#[test]
fn a_place_that_bumps_an_epoch_is_a_fence_and_a_plain_place_is_not() {
    let place = |shard: u32, epoch: u64| Record::Shard(ShardRecord::Place { places: vec![quarter(0x40)], shard: ShardId(shard), epoch, seat: None });
    let home = vec![frame(1, place(1, 1)), frame(4, place(1, 1)), frame(7, place(2, 1)), frame(9, place(1, 2))];
    assert_eq!(fences(&home), BTreeMap::from([(ShardId(1), Version(9))]));
}

/// A follower's merge across the real logs of a stage-2 database at N = 2: home's stream from home's log, the moved
/// shard's from its own log above `Stream`; each frame of both appears once, in version order.
#[tokio::test]
async fn a_follower_merges_home_s_log_and_an_own_log() {
    let (database, databases, ports) = staged(2).await;
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = database.writer_on(ShardId(1), 1, Arc::clone(&ports[&ShardId(1)]) as Arc<dyn ShardPort>).await;
    let first = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let second = version(&home.transact(&[delete(b"b", Place::Home)]).await[0]);
    let third = version(&one.transact(&[delete(b"c", ONE)]).await[0]);
    database.home.mark_through(Version(third)).await.unwrap();

    let home_frames: Vec<CommittedFrame> = database.log.frames().into_iter()
        .filter(|(_, frame)| frame.coordinates.stream == FrameStream::Home)
        .map(|(lsn, frame)| CommittedFrame { version: frame.version(lsn).unwrap(), lsn, record: frame.record, sections: frame.sections }).collect();
    let reader = databases.reader(database_of(1)).unwrap();
    let own_frames = own_tail(reader.as_ref(), ShardId(1), Version(0), Version(u64::MAX)).await.unwrap();
    let fenced = fences(&home_frames);
    let reads = vec![
        StreamRead { shard: ShardId::HOME, frames: home_frames, fenced_through: Version(0) },
        StreamRead { shard: ShardId(1), frames: own_frames, fenced_through: fenced.get(&ShardId(1)).copied().unwrap_or(Version(0)) },
    ];
    let marks = Marks::read(&reads[0].frames, None);
    let merged = merge_streams(&reads, &marks, Version(0)).unwrap();
    let versions: Vec<(u32, u64)> = merged.frames.iter().map(|(shard, frame)| (shard.0, frame.version.0)).collect();
    assert!(versions.contains(&(1, first)) && versions.contains(&(0, second)), "{versions:?}");
    assert!(merged.frontier >= Version(third), "home's Mark, written on demand at the last version, proves every stream through it");
    assert!(versions.contains(&(1, third)), "{versions:?}");
    assert!(reader.append(Vec::new()).await.is_err(), "a reader's seat appends nothing");
}

/// The log positions of the Marks home's log holds that carry a version lease, with each lease's version bound.
fn lease_entries(log: &MemoryHomeLog) -> Vec<(logkeeper_contract::Lsn, Version)> {
    log.frames().into_iter().filter_map(|(lsn, frame)| match frame.record {
        Record::Shard(ShardRecord::Lease { lease_v, .. }) if lease_v > 0 => Some((lsn, Version(lease_v))),
        _ => None,
    }).collect()
}

/// R60 RV2: home raises the version ceiling on its database's head, by one stride of 2^32, before its first lease Mark is
/// appended; a renewal inside the stride raises nothing (one head CAS per stride), and no lease ever passes the ceiling.
#[tokio::test]
async fn a_lease_is_written_only_after_the_version_ceiling_covers_it_and_a_renewal_within_the_stride_raises_nothing() {
    let (database, _, ports) = staged(2).await;
    let stride = Version(rtdb_log::version_ceiling::VERSION_CEILING_STRIDE);
    let raises = database.log.ceiling_raises();
    assert_eq!(raises.len(), 1, "the first lease raised the ceiling once: {raises:?}");
    let (raised_at, ceiling) = raises[0];
    assert_eq!(ceiling, stride);
    assert_eq!(database.home.version_ceiling(), Some(stride));
    let first = lease_entries(&database.log);
    assert!(!first.is_empty() && first.iter().all(|(lsn, _)| *lsn >= raised_at), "every lease Mark follows the raise: {first:?}");

    let (_, until) = database.home.version_lease().unwrap();
    let late = Timestamp(until.0 + 1);
    let mut asked = ask(ShardId(1), 1, HOME_EPOCH);
    asked.asks[0].floor = late;
    asked.asks[0].time = TimeReq::Observed(late.0);
    ports[&ShardId(1)].grant(asked).await.unwrap();
    let renewed = lease_entries(&database.log);
    assert!(renewed.len() > first.len(), "the grant past the lease renewed it");
    assert_eq!(database.log.ceiling_raises().len(), 1, "a renewal within the stride writes no ceiling");
    assert!(renewed.iter().all(|(_, through)| *through <= stride), "no lease passes the ceiling");
}

/// R60 RV3: a home over a log whose head carries the ceiling a predecessor left, below the lease this home needs, grants
/// nothing before it has raised the ceiling over its own lease; and a home resumed under V9′ over a ceiling that covers its
/// lease already reads it there and writes none.
#[tokio::test]
async fn a_resumed_home_raises_the_ceiling_its_predecessor_left_before_its_first_lease() {
    let left = Version(5);
    let log = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)).with_version_ceiling(left));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
    home.begin_prepare(ShardId(1), database_of(0), 16).unwrap().0.commit().await.unwrap();
    assert_eq!(home.version_ceiling(), None, "a new home knows no ceiling before its first lease");
    let (through, _) = home.ensure_lease().await.unwrap();
    let stride = Version(rtdb_log::version_ceiling::VERSION_CEILING_STRIDE);
    let raises = log.ceiling_raises();
    assert_eq!(raises.len(), 1, "{raises:?}");
    assert!(through > left && through <= raises[0].1, "the lease lies above the ceiling left and within the one raised");
    assert_eq!(raises[0].1, stride);
    assert!(lease_entries(&log).iter().all(|(lsn, _)| *lsn >= raises[0].0), "no lease Mark precedes the raise");

    let (database, _, _) = staged(2).await;
    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(reseated.version_ceiling(), None, "a resumed home knows no ceiling until it reads one");
    reseated.beacon().await.unwrap();
    assert_eq!(reseated.version_ceiling(), Some(stride), "it read the ceiling its predecessor raised");
    assert_eq!(database.log.ceiling_raises().len(), 1, "which covers its own lease: no write");
    let (resumed_through, _) = reseated.version_lease().unwrap();
    assert!(resumed_through <= stride);
}

/// Home's log whose raises of the version ceiling fail, or answer a ceiling below the one asked.
struct CeilingFails {
    inner: Arc<MemoryHomeLog>,
    /// Raises left to fail before one is forwarded; `u32::MAX` answers every raise short instead.
    failing: std::sync::atomic::AtomicU32,
}

#[async_trait::async_trait]
impl HomeLog for CeilingFails {
    fn next(&self) -> logkeeper_contract::Lsn { self.inner.next() }

    async fn version_ceiling(&self) -> Result<Option<Version>> { self.inner.version_ceiling().await }

    async fn raise_version_ceiling(&self, ceiling: Version) -> Result<Version> {
        use std::sync::atomic::Ordering::SeqCst;
        match self.failing.load(SeqCst) {
            u32::MAX => Ok(Version(1)),
            0 => self.inner.raise_version_ceiling(ceiling).await,
            _ => {
                self.failing.fetch_sub(1, SeqCst);
                Err(Anomaly::from_code(super::TEST_LOST_APPEND, "The ceiling's head CAS failed"))
            }
        }
    }

    async fn append(&self, frames: Vec<LoggedFrame>) -> Result<HomeAppended> { self.inner.append(frames).await }

    async fn stream_end(&self, shard: ShardId, after: Version) -> Result<Vec<CommittedFrame>> { self.inner.stream_end(shard, after).await }
}

/// R60 RV2, RV3: a raise of the ceiling that fails writes no lease, and the renewal is retried until the raise lands; a log
/// that answers a ceiling below the lease never gets a lease written, so home grants a shard writing its own log nothing.
#[tokio::test]
async fn no_lease_is_written_until_the_ceiling_is_raised_over_it() {
    async fn leased(failing: u32) -> (Arc<Home>, Arc<MemoryHomeLog>, std::result::Result<Result<(Version, Timestamp)>, tokio::time::error::Elapsed>) {
        let inner = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1)));
        let log = Arc::new(CeilingFails { inner: Arc::clone(&inner), failing: std::sync::atomic::AtomicU32::new(failing) });
        let home = Home::new(log as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0), DbHead::genesis([1; 16]));
        home.begin_prepare(ShardId(1), database_of(0), 16).unwrap().0.commit().await.unwrap();
        let lease = tokio::time::timeout(std::time::Duration::from_millis(500), home.ensure_lease()).await;
        (home, inner, lease)
    }

    let (home, inner, lease) = leased(2).await;
    let (through, _) = lease.expect("a failed raise does not strand the lease's waiter").unwrap();
    let raises = inner.ceiling_raises();
    assert_eq!(raises.len(), 1, "only the raise that landed changed the ceiling");
    assert!(lease_entries(&inner).iter().all(|(lsn, _)| *lsn >= raises[0].0), "no lease Mark was written before it");
    assert!(through <= raises[0].1 && home.version_ceiling() == Some(raises[0].1));

    let (home, inner, lease) = leased(u32::MAX).await;
    assert!(lease.is_err(), "a ceiling below the lease never lets one be written");
    assert!(lease_entries(&inner).is_empty());
    assert_eq!(home.version_lease(), None);
    assert_eq!(home.version_ceiling(), None, "home records no ceiling below its lease");
}
