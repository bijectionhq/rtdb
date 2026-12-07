//! Stage 2 (SHARD-v1 §9, V7, §6.8): a shard whose stream lives in its own database appends there through its own port,
//! home grants it only below a version lease durable in home's log, a new home resumes above that lease and owes the
//! shard a beacon, and a cross-shard transaction spans separate logs, each participant's port appending what home owes
//! it.

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::{Hold, Share, ShardOutcome};
use uuid::Uuid;

use super::*;

const TRANSACTION: [u8; 32] = [8; 32];

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x5_0000 + u128::from(shard)) }

/// A database whose shards `1..shards` own one quarter each from `0x40` and each write their own log; with the ports.
async fn staged(shards: u32) -> (Database, Arc<MemoryShardDatabases>, BTreeMap<ShardId, Arc<OwnLogPort>>) {
    let database = Database::new();
    let databases = Arc::new(MemoryShardDatabases::new());
    let mut ports = BTreeMap::new();
    for shard in 1..shards {
        let first = 0x40 * u8::try_from(shard).unwrap();
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
        let port = move_to_own(&database.home, ShardId(shard), Arc::clone(&databases) as Arc<dyn ShardDatabases>, database_of(shard))
            .await.unwrap();
        ports.insert(ShardId(shard), Arc::new(port));
    }
    (database, databases, ports)
}

/// The shards whose frames home's log holds, with each frame's version.
fn home_streams(database: &Database) -> Vec<(u32, Version)> {
    database.log.frames().into_iter().map(|(lsn, frame)| (frame.coordinates.stream.ordinal(), frame.version(lsn).unwrap())).collect()
}

/// The records `database` holds of `shard`'s stream, with their versions.
fn own_records(databases: &MemoryShardDatabases, shard: u32) -> Vec<(Version, Record)> {
    databases.frames(database_of(shard)).unwrap().into_iter()
        .inspect(|(_, frame)| assert_eq!(frame.coordinates.stream.ordinal(), shard, "an own log holds its shard's stream only"))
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
    assert!(own_records(&databases, 1).iter().any(|(at, record)| *at == v && matches!(record, Record::Tx { .. })));
    assert!(!home_streams(&database).iter().any(|(stream, at)| *stream == 1 && at.0 > since), "home's log holds none of it");
    assert!(database.home.completeness(ShardId(1), v).await.unwrap());
    assert_eq!(database.home.stream_head(ShardId(1)), Some(v));

    // A submission through home's log above Stream appends nothing there.
    let grant = database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await;
    if let Ok(granted) = grant {
        let refused = database.home.submit(FrameBatch {
            terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
            frames: vec![ShardFrame { version: granted.grants[0].version, record: Record::Beacon }],
        }).await.unwrap_err();
        assert_eq!(refused.code, SHARD_STALE);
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
    assert!(database.log.frames().iter().filter(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::VersionLease { .. }))).count() >= 2);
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

    let reseated = reseat_in_memory_home(&database.home, &database.log, FoldMeta::new([1; 16])).unwrap();
    let epoch = reseated.home_epoch();
    assert!(!reseated.completeness(ShardId(1), through).await.unwrap(), "the old lease may hide a frame still to land");
    port.follow(Arc::clone(&reseated));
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
    let frame = |at: u64| LoggedFrame {
        coordinates: rtdb_log::frame_header::FrameCoordinates {
            stream: FrameStream::Shard { shard: std::num::NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: HOME_EPOCH.0 },
            offset: 0, ordinal: 0,
        },
        record: Record::Beacon, settled: None,
    };
    let fenced = first.append(vec![frame(1)]).await.unwrap_err();
    assert_eq!(fenced.code, "rtdb/writer-fenced");
    second.append(vec![frame(1)]).await.unwrap();
    assert_eq!(databases.frames(database_of(1)).unwrap().len(), 1);
    databases.dispose(database_of(1)).await.unwrap();
    assert!(!databases.live(database_of(1)));
    assert!(second.append(vec![frame(2)]).await.is_err(), "a disposed database takes no append");
}

/// §6 across separate logs at N = 2 and N = 4: each participant's `Slot` and ending land in the log its stream lives
/// in, home's in home's log and each moved shard's in its own, at the versions home chose; the coordinator's `Settle`
/// lands in its own log and decides the slot.
#[tokio::test]
async fn a_cross_shard_transaction_commits_across_separate_logs() {
    for shards in [2, 4] {
        let (database, databases, ports) = staged(shards).await;
        let coordinator = ShardId(1);
        let port = &ports[&coordinator];
        let mut participants = BTreeMap::from([(ShardId::HOME, Hold::default())]);
        participants.extend(ports.keys().map(|shard| (*shard, Hold::default())));
        let granted = port.grant_slot(SlotAsk {
            shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
            ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), lead: None, framed: true, global: false },
            transaction: TRANSACTION, participants,
        }).await.unwrap();
        let grant = granted.grants[0];
        let v = grant.version;
        // The other participants' ports append what home owes them, as their idle lanes do.
        for (shard, other) in ports.iter().filter(|(shard, _)| **shard != coordinator) {
            other.forwarded(*shard, Version(0), Version(0)).await.unwrap();
        }
        port.slot_durable(v).await.unwrap();
        for shard in ports.keys() {
            assert!(own_records(&databases, shard.0).iter().any(|(at, record)| *at == v && matches!(record, Record::Shard(ShardRecord::Slot { .. }))),
                "shard {} holds its Slot at v in its own log (N = {shards})", shard.0);
        }
        assert!(home_streams(&database).contains(&(0, v)), "home's Slot is in home's log");

        let settle = Record::Shard(ShardRecord::Settle {
            slot: v.0, transaction: TRANSACTION, outcome: ShardOutcome::Committed,
            shares: vec![Share { shard: ShardId::HOME, payload: vec![1, 2] }],
        });
        port.submit(FrameBatch {
            terms: Default::default(), shard: coordinator, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
            frames: vec![ShardFrame { version: grant.terminal.unwrap(), record: settle }],
        }).await.unwrap().unwrap();
        assert_eq!(port.slot_end(v).await.unwrap(), SlotEnd::Committed);
        assert!(own_records(&databases, 1).iter().any(|(_, record)| matches!(record, Record::Shard(ShardRecord::Settle { .. }))));

        // Each participant's next call appends its ending first.
        for (shard, each) in &ports {
            each.forwarded(*shard, Version(0), Version(0)).await.unwrap();
            assert!(own_records(&databases, shard.0).iter()
                .any(|(at, record)| *at > Version(v.0 + 1) && matches!(record, Record::Shard(ShardRecord::Void { slot }) if *slot == v.0)),
                "shard {} voids its slot in its own log", shard.0);
            assert!(database.home.completeness(*shard, v).await.unwrap(), "its ending landed, so it is complete through v");
        }
    }
}
