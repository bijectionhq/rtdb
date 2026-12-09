//! Topology with the shards' writers on other machines (SHARD-v2 §2, §7, R4): every step is home's, or a call a shard's
//! node makes to home, over the loopback seam of [`remote`](super::remote) ([`HomeEndpoint`] under [`Resending`] over a
//! [`LossyHome`]). Each step repeated, as a lost reply makes it, finds itself done.

use std::{collections::BTreeMap, time::Duration};

use uuid::Uuid;

use super::stage2b::parts_on;
use super::*;
use crate::multi::shard::{
    DropReplies, HomeEndpoint, HomeSide, LossyHome, ReadTail, Resending, adopt_over, complete_registration, fail_over_remote,
    prepare_own, Seat, split_remote,
};

fn database_of(shard: u32) -> Uuid { Uuid::from_u128(0x9_0000 + u128::from(shard)) }

fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

const ATTEMPTS: usize = 3;

struct Loopback {
    database: Database,
    databases: Arc<MemoryShardDatabases>,
    plan: Arc<DropReplies>,
}

impl Loopback {
    fn new() -> Self { Self { database: Database::new(), databases: Arc::new(MemoryShardDatabases::new()), plan: DropReplies::new() } }

    fn shards(&self) -> Arc<dyn ShardDatabases> { Arc::clone(&self.databases) as Arc<dyn ShardDatabases> }

    /// The home `home` as a shard's node sees it: its endpoint, replies lost as planned, lost calls repeated.
    fn side(&self, home: &Arc<Home>) -> Arc<dyn HomeSide> {
        let endpoint = Arc::new(HomeEndpoint::new(Arc::clone(home), self.shards()));
        Arc::new(Resending::new(LossyHome::new(endpoint as Arc<dyn HomeSide>, Arc::clone(&self.plan)), ATTEMPTS))
    }

    /// The node of shard `shard` seats its writer on the shard's database and speaks to `home` across the seam.
    async fn node_of(&self, shard: u32, side: Arc<dyn HomeSide>) -> Arc<OwnLogPort> {
        let log = self.databases.take_over(database_of(shard)).await.unwrap();
        Arc::new(OwnLogPort::over(ShardId(shard), side, self.shards(), database_of(shard), log).await.unwrap())
    }

    /// Shards `1..shards` each own one quarter from `0x40`, prepared by home, their writers' nodes over the seam.
    async fn staged(&self, shards: u32) -> BTreeMap<ShardId, Arc<OwnLogPort>> {
        let side = self.side(&self.database.home);
        let mut ports = BTreeMap::new();
        for shard in 1..shards {
            let first = 0x40 * u8::try_from(shard).unwrap();
            self.database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
            prepare_own(&self.database.home, ShardId(shard), &*self.shards(), database_of(shard)).await.unwrap();
            ports.insert(ShardId(shard), self.node_of(shard, Arc::clone(&side)).await);
        }
        ports
    }

    fn count_in_home(&self, wanted: impl Fn(&ShardRecord) -> bool) -> usize {
        self.database.log.frames().iter().filter(|(_, frame)| matches!(&frame.record, Record::Shard(record) if wanted(record))).count()
    }
}

/// `Prepare`, the receiver's database and `Stream` are home's alone and each is skipped once done: a repeat appends none
/// of them again, and the shard's node then seats itself on the database and writes through the seam.
#[tokio::test]
async fn preparing_a_remote_shard_s_database_is_done_once_and_its_node_seats_itself() {
    let loopback = Loopback::new();
    let shard = ShardId(1);
    loopback.database.home.place(vec![quarter(0x40)], shard, 1).await.unwrap();
    prepare_own(&loopback.database.home, shard, &*loopback.shards(), database_of(1)).await.unwrap();
    prepare_own(&loopback.database.home, shard, &*loopback.shards(), database_of(1)).await.unwrap();
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Prepare { .. })), 1, "Prepare is appended once");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Stream { .. })), 1, "Stream is appended once");
    assert!(loopback.database.home.placement().prepared().next().is_none());
    assert!(prepare_own(&loopback.database.home, shard, &*loopback.shards(), database_of(2)).await.is_err(),
        "a shard's stream lives in one database");

    let port = loopback.node_of(1, loopback.side(&loopback.database.home)).await;
    let mut writer = loopback.database.writer_on(shard, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let v = version(&writer.transact(&[delete(b"a", ONE)]).await[0]);
    assert!(loopback.database.home.completeness(shard, Version(v)).await.unwrap());
    assert!(loopback.database.log.frames().iter().all(|(_, frame)| frame.coordinates.stream.ordinal() != 1),
        "the shard's frames are in its own database, not home's");
}

/// A `Place` asked twice is one `Place`; the receiver's node adopts the giver's tail from the giver's and home's
/// databases, asks home only completeness, and its `Adopted` is keyed by the `Place`.
#[tokio::test]
async fn a_split_is_placed_once_and_adopted_once_by_a_receiver_on_another_machine() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);

    let receiver = ShardId(2);
    let side = loopback.side(&loopback.database.home);
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), database_of(2)).await.unwrap();
    let handoff = split_remote(&loopback.database.home, giver, receiver, vec![prefixes(0x40, 0x60)], "node-b").await.unwrap();
    let again = split_remote(&loopback.database.home, giver, receiver, vec![prefixes(0x40, 0x60)], "node-b").await.unwrap();
    assert_eq!(handoff, again, "asked again, home answers the Place it appended");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == receiver)), 1);
    assert!(split_remote(&loopback.database.home, giver, receiver, vec![prefixes(0x40, 0x50)], "node-b").await.is_err(),
        "the receiver is not new to a different split");
    assert!(split_remote(&loopback.database.home, giver, receiver, vec![prefixes(0x40, 0x60)], "node-c").await.is_err(),
        "a repeat that names another seat is not the Place appended");
    assert_eq!(loopback.database.home.placement().seat_of(receiver), Some("node-b"),
        "the Place that gave the receiver its ranges seated its writer, in one record");
    assert!(split_remote(&loopback.database.home, giver, ShardId::HOME, vec![prefixes(0x40, 0x60)], "node-b").await.is_err());

    one.catch_up().await.unwrap();
    let receiver_port = loopback.node_of(2, Arc::clone(&side)).await;
    let mut fresh = ShardWriter::new(parts_on(&loopback.database, receiver, handoff.epoch, Arc::clone(&receiver_port) as Arc<dyn ShardPort>)).unwrap();
    let giver_log = ReadTail(loopback.databases.reader(database_of(1)).unwrap());
    let giver_reader = loopback.databases.reader(database_of(1)).unwrap();
    let adopted = adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), &handoff, &mut fresh, Version(0), 16 << 20)
        .await.unwrap().expect("the receiver adopts the giver's tail");
    assert_eq!(fresh.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
    assert!(adopted.through >= handoff.place);
    assert_eq!(
        adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), &handoff, &mut fresh, Version(0), 16 << 20).await.unwrap(),
        None, "Adopted is idempotent, keyed by the Place's version");
    assert!(giver_log.tail(giver, Version(0), Version(u64::MAX)).await.unwrap().iter().any(|frame| frame.version.0 == written),
        "the giver's tail is read from its database's read seat");
}

/// A failover is keyed by the failed epoch: the head CAS fences the dead seat and home bumps the epoch once; asked again it
/// answers the epoch it holds. The successor's node registers before it asks for a grant.
#[tokio::test]
async fn a_remote_shard_is_failed_over_once_per_failed_epoch_and_its_successor_registers() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut one = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;

    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let first = fail_over_remote(&loopback.database.home, &*loopback.shards(), database_of(1), shard, 1, &nodes, "a").await.unwrap();
    assert_eq!(first.epoch, 2, "the failover installed a successor under the next epoch");
    assert_eq!(first.node.as_deref(), Some("b"), "the successor runs on another node of the ring");
    let again = fail_over_remote(&loopback.database.home, &*loopback.shards(), database_of(1), shard, 1, &nodes, "a").await.unwrap();
    assert_eq!(again, first, "a repeat answers the failover done");
    assert_eq!(loopback.database.home.placement().epoch(shard), Some(2), "the epoch was bumped once");
    assert_eq!(loopback.database.home.placement().seat_of(shard), Some("b"), "the failover's Place reseats the successor's node");
    assert!(fail_over_remote(&loopback.database.home, &*loopback.shards(), database_of(1), shard, 5, &nodes, "a").await.is_err(),
        "no writer of an epoch the shard never held is failed over");

    // The dead writer's seat is fenced: its port appends nothing more.
    let refused = ports[&shard].submit(FrameBatch {
        terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(Version(u64::MAX - 1), Record::Beacon)],
    }).await;
    assert!(refused.is_err(), "the dead writer's frame under the old epoch is refused");

    let side = loopback.side(&loopback.database.home);
    let successor = loopback.node_of(1, side).await;
    let granted = successor.grant(ask(shard, 2, HOME_EPOCH)).await.unwrap();
    assert!(!granted.grants.is_empty(), "the successor is granted under the new epoch");
}

/// §7 over the wire: shards register by call; the silent one is failed over from its seat, once. A round repeated fails
/// nobody twice.
#[tokio::test]
async fn the_registration_round_fails_over_the_silent_remote_shard_once() {
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let new_home = reseat_in_memory_home(&loopback.database.home, &loopback.database.log, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(new_home.unregistered(), vec![ShardId(1), ShardId(2)]);

    let side = loopback.side(&new_home);
    ports[&ShardId(1)].follow_remote(Arc::clone(&side)).await.unwrap();
    new_home.beacon().await.unwrap();
    assert_eq!(new_home.unregistered(), vec![ShardId(2)], "shard 1 registered by call");

    let seats = BTreeMap::from([(ShardId(2), Seat { database: database_of(2), node: "a".to_owned() })]);
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let failed = complete_registration(&new_home, &*loopback.shards(), Duration::from_millis(50), &nodes, &seats).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!((failed[0].shard, failed[0].epoch), (ShardId(2), 2));
    assert!(new_home.unregistered().is_empty(), "a shard failed over counts as registered");
    let repeated = complete_registration(&new_home, &*loopback.shards(), Duration::from_millis(50), &nodes, &seats).await.unwrap();
    assert!(repeated.is_empty(), "a repeated round fails nobody twice");
    assert_eq!(new_home.placement().epoch(ShardId(2)), Some(2));
}
