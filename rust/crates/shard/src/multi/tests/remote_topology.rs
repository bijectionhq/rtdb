//! Topology with the shards' writers on other machines (SHARD-v2 §2, §7, R4): every step is home's, or a call a shard's
//! node makes to home, over the loopback seam of [`remote`](super::remote) ([`HomeEndpoint`] under [`Resending`] over a
//! [`LossyHome`]). Each step repeated, as a lost reply makes it, finds itself done.

use std::{collections::BTreeMap, time::Duration};

use uuid::Uuid;

use super::stage2b::parts_on;
use super::*;
use crate::multi::remote::seat_candidates::Candidates;
use crate::{
    DropReplies, HomeEndpoint, HomeSide, LossyHome, ParticipantHead, ParticipantHeads, ReadTail, Resending, adopt_over, adopt_over_lost,
    complete_registration, fail_over_remote, give_back_remote, merge_remote, prepare_own, Seat, split_remote,
};

/// The giver's durable head as a follower would read it: an empty one, since the giver's tests write no file.
struct EmptyHeads {
    head: rtdb_fold_persisted::head::HeadState,
}

#[async_trait::async_trait]
impl ParticipantHeads for EmptyHeads {
    async fn durable_head(&self, _shard: ShardId) -> Result<ParticipantHead> {
        Ok(ParticipantHead { head: self.head.clone(), applied: Version(0), epoch: 1, adoption: Default::default() })
    }
}

/// The database of home's own `Prepare`s: the id of each receiver's database derives from it ([`crate::database_of`]).
pub(super) const HOME_DATABASE: Uuid = Uuid::from_u128(0x9);

pub(super) fn prefixes(start: u8, end: u8) -> PlaceRange {
    PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([end, 0, 0, 0]) }
}

const ATTEMPTS: usize = 3;

pub(super) struct Loopback {
    pub(super) database: Database,
    pub(super) databases: Arc<MemoryShardDatabases>,
    pub(super) plan: Arc<DropReplies>,
}

impl Loopback {
    pub(super) fn new() -> Self { Self { database: Database::new(), databases: Arc::new(MemoryShardDatabases::new()), plan: DropReplies::new() } }

    /// The database home prepared for `shard` (SHARD-v2 §2: named by its `Prepare`, so a test reads it from the placement): the
    /// one its stream lives in, else the one prepared and not yet streamed, else the newest it retired.
    pub(super) fn database_of(&self, shard: u32) -> Uuid {
        let placement = self.database.home.placement();
        let shard = ShardId(shard);
        placement.stream_of(shard).map(|own| own.database())
            .or_else(|| placement.prepared().find(|(prepared, _)| *prepared == shard).map(|(_, own)| own.database()))
            .or_else(|| placement.retired_of(shard).last())
            .expect("home prepared a database for the shard")
    }

    pub(super) fn shards(&self) -> Arc<dyn ShardDatabases> { Arc::clone(&self.databases) as Arc<dyn ShardDatabases> }

    /// The home `home` as a shard's node sees it: its endpoint, replies lost as planned, lost calls repeated.
    pub(super) fn side(&self, home: &Arc<Home>) -> Arc<dyn HomeSide> {
        let endpoint = Arc::new(HomeEndpoint::new(Arc::clone(home), self.shards()));
        Arc::new(Resending::new(LossyHome::new(endpoint as Arc<dyn HomeSide>, Arc::clone(&self.plan)), ATTEMPTS))
    }

    /// The node of shard `shard` seats its writer on the shard's database and speaks to `home` across the seam.
    pub(super) async fn node_of(&self, shard: u32, side: Arc<dyn HomeSide>) -> Arc<OwnLogPort> {
        let log = self.databases.take_over(self.database_of(shard)).await.unwrap();
        Arc::new(OwnLogPort::over(ShardId(shard), side, self.shards(), self.database_of(shard), log).await.unwrap())
    }

    /// Shards `1..shards` each own one quarter from `0x40`, prepared by home, their writers' nodes over the seam.
    pub(super) async fn staged(&self, shards: u32) -> BTreeMap<ShardId, Arc<OwnLogPort>> {
        let side = self.side(&self.database.home);
        let mut ports = BTreeMap::new();
        for shard in 1..shards {
            let first = 0x40 * u8::try_from(shard).unwrap();
            self.database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
            prepare_own(&self.database.home, ShardId(shard), &*self.shards(), HOME_DATABASE).await.unwrap();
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
    prepare_own(&loopback.database.home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    prepare_own(&loopback.database.home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Prepare { .. })), 1, "Prepare is appended once");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Stream { .. })), 1, "Stream is appended once");
    assert!(loopback.database.home.placement().prepared().next().is_none());
    let named = loopback.database_of(1);
    assert_eq!(prepare_own(&loopback.database.home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap(), named,
        "a shard's stream lives in one database, which a repeat answers");

    let port = loopback.node_of(1, loopback.side(&loopback.database.home)).await;
    let mut writer = loopback.database.writer_on(shard, 1, Arc::clone(&port) as Arc<dyn ShardPort>).await;
    let v = version(&writer.transact(&[delete(b"a", ONE)]).await[0]);
    assert!(loopback.database.home.completeness(shard, Version(v)).await.unwrap());
    assert!(loopback.database.log.frames().iter().all(|(_, frame)| frame.coordinates.stream.ordinal() != 1),
        "the shard's frames are in its own database, not home's");
}

#[tokio::test]
async fn fresh_read_uses_the_seated_grant_vector_after_the_writer_applies_the_grant() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut writer = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    let written = Version(version(&writer.transact(&[delete(b"a", ONE)]).await[0]));
    let calls = loopback.plan.calls("completeness");
    let reader = writer.reader();

    assert_eq!(reader.fresh(None).await.unwrap(), written);
    assert_eq!(loopback.plan.calls("completeness"), calls);
    let above_top = Version(u64::MAX);
    assert_eq!(reader.fresh(Some(above_top)).await.unwrap(), above_top);
    assert!(loopback.plan.calls("completeness") > calls);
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
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    let again = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    assert_eq!(handoff, again, "asked again, home answers the Place it appended");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == receiver)), 1);
    assert!(split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x50)], "node-b", None).await.is_err(),
        "the receiver is not new to a different split");
    assert!(split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-c", None).await.is_err(),
        "a repeat that names another seat is not the Place appended");
    assert_eq!(loopback.database.home.placement().seat_of(receiver), Some("node-b"),
        "the Place that gave the receiver its ranges seated its writer, in one record");
    assert!(split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, ShardId::HOME, vec![prefixes(0x40, 0x60)], "node-b", None).await.is_err());

    one.catch_up().await.unwrap();
    let receiver_port = loopback.node_of(2, Arc::clone(&side)).await;
    let mut fresh = ShardWriter::new(parts_on(&loopback.database, receiver, handoff.epoch, Arc::clone(&receiver_port) as Arc<dyn ShardPort>)).unwrap();
    let giver_log = ReadTail(loopback.databases.reader(loopback.database_of(1)).unwrap());
    let giver_reader = loopback.databases.reader(loopback.database_of(1)).unwrap();
    let adopted = adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, None)
        .await.unwrap().expect("the receiver adopts the giver's tail");
    assert_eq!(fresh.applied_through(), Version(written), "the receiver's state is the giver's through the Place (V8)");
    assert!(adopted.through >= handoff.place);
    assert_eq!(
        adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, None).await.unwrap(),
        None, "Adopted is idempotent, keyed by the Place's version");
    assert!(giver_log.tail(giver, Version(0), Version(u64::MAX)).await.unwrap().iter().any(|frame| frame.version.0 == written),
        "the giver's tail is read from its database's read seat");
}

/// SHARD-v2 R60 L8 (unrun; GUESSED fixtures: home's loss records are appended directly, as `lose_owners` appends them, with the
/// giver's head standing for its durable root; the successor's id is arbitrary): a giver declared lost after the `Place` and before
/// the receiver adopted leaves no tail. Before the succession the giver is not lost; after it the receiver adopts with
/// `AdoptedTail::Lost`, asking home no completeness, and the adoption is keyed by the `Place`.
#[tokio::test]
async fn a_receiver_whose_giver_was_lost_after_the_place_adopts_with_a_lost_tail() {
    use rtdb_format::log_record::shard::AdoptedTail;
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;

    let receiver = ShardId(2);
    let side = loopback.side(&loopback.database.home);
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    one.catch_up().await.unwrap();
    let home = &loopback.database.home;
    assert!(!crate::multi::own::own_log::giver_lost(&home.placement(), &handoff), "a giver that runs is not lost");

    // L1, L2: the giver is declared lost and succeeded at a cut below the `Place`.
    let lost = home.placement().stream_of(giver).expect("the giver writes a database of its own").database();
    let successor = Uuid::from_u128(0x4c38);
    let cut = Version(handoff.place.0 - 1);
    home.declare_owner_lost(giver, lost, successor, cut).await.unwrap();
    let epoch = home.placement().epoch(giver).unwrap() + 1;
    home.succeed_owner(giver, successor, epoch, cut).await.unwrap();
    // GUESS: the procedure's `Restored` committed, so home is no longer *Restoring* and grants the receiver's `Adopted`.
    home.end_losses();
    assert!(crate::multi::own::own_log::giver_lost(&home.placement(), &handoff), "the succession above the Place lost the giver's tail");

    let receiver_port = loopback.node_of(2, Arc::clone(&side)).await;
    let mut fresh = ShardWriter::new(parts_on(&loopback.database, receiver, handoff.epoch, Arc::clone(&receiver_port) as Arc<dyn ShardPort>)).unwrap();
    let adopted = adopt_over_lost(&*side, loopback.database.log.as_ref(), one.head(), &handoff, &mut fresh, Version(0), None)
        .await.unwrap().expect("the receiver adopts with no tail");
    assert!(adopted.through >= handoff.place);
    assert!(fresh.adopted(handoff.place));
    assert_eq!(adopt_over_lost(&*side, loopback.database.log.as_ref(), one.head(), &handoff, &mut fresh, Version(0), None).await.unwrap(), None,
        "the lost adoption is keyed by the Place's version");
    let receiver_log = loopback.databases.reader(loopback.database_of(2)).unwrap();
    let frames = crate::multi::own::own_log::own_tail(receiver_log.as_ref(), receiver, Version(0), Version(u64::MAX)).await.unwrap();
    assert!(frames.iter().any(|frame| matches!(&frame.record,
        Record::Shard(ShardRecord::Adopted { place, tail: AdoptedTail::Lost, .. }) if *place == handoff.place.0)),
        "the receiver's own log holds an Adopted with the lost tail");
}

/// SHARD-v2 ix-stats (R27): a receiver on another machine takes the moved place's epoch set whole from the giver's head,
/// publishes it before its `Adopted` through the flush its caller holds, and a flush lost before the `Adopted` leaves
/// the receiver unadopted, the repeat finding the same set.
#[tokio::test]
async fn an_epoch_set_follows_its_place_to_a_receiver_on_another_machine_and_survives_a_lost_flush() {
    use super::topology::{EpochFlush, documents_at, epoch_places, slot_places, with_epochs};
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;

    let receiver = ShardId(2);
    let side = loopback.side(&loopback.database.home);
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    one.catch_up().await.unwrap();
    with_epochs(&mut one, &[(b"moved", 640), (b"kept", 90)]);
    let receiver_port = loopback.node_of(2, Arc::clone(&side)).await;
    let mut fresh = ShardWriter::new(parts_on(&loopback.database, receiver, handoff.epoch, Arc::clone(&receiver_port) as Arc<dyn ShardPort>))
        .unwrap().with_typed_places(slot_places);
    let giver_reader = loopback.databases.reader(loopback.database_of(1)).unwrap();

    let flush = EpochFlush::new(handoff.place, true);
    let lost = adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, Some(&flush)).await;
    assert!(lost.is_err(), "a flush that fails stops the adoption before its Adopted");
    assert!(!fresh.adopted(handoff.place), "the receiver crashed before its Adopted");

    adopt_over(&*side, loopback.database.log.as_ref(), giver_reader.as_ref(), one.head(), &handoff, &mut fresh, Version(0), 16 << 20, Some(&flush))
        .await.unwrap().expect("the repeat adopts");
    assert_eq!(*flush.seen.lock().unwrap(), vec![(vec![b"moved".to_vec()], false), (vec![b"moved".to_vec()], false)],
        "each flush ran before the Adopted and held only the moved place's set");
    assert_eq!(epoch_places(&fresh.head().meta), vec![b"moved".to_vec()]);
    assert_eq!(documents_at(&fresh.head().meta, b"moved"), documents_at(&one.head().meta, b"moved"));
}

/// A seat journal a test reads: what it was asked to record, and whether placement already held the shard when it was.
struct Journal {
    home: Arc<Home>,
    refuse: std::sync::atomic::AtomicBool,
    rows: std::sync::Mutex<Vec<(Uuid, ShardId, Vec<rtdb_fold_persisted::history::PlacedRange>, String, u64, bool)>>,
}

impl Journal {
    fn new(home: &Arc<Home>) -> Arc<Self> {
        Arc::new(Self { home: Arc::clone(home), refuse: std::sync::atomic::AtomicBool::new(false), rows: std::sync::Mutex::new(Vec::new()) })
    }

    fn rows(&self) -> usize { self.rows.lock().unwrap().len() }
}

#[async_trait::async_trait]
impl crate::SeatIntents for Journal {
    async fn split_receiver(&self, _: Uuid, _: ShardId) -> Result<Option<crate::SeatCandidate>> { Ok(None) }

    async fn record(&self, database: Uuid, shard: ShardId, places: Vec<rtdb_fold_persisted::history::PlacedRange>, node: &str, seat_epoch: u64, _pool: Option<&rtdb_store::register::Pool>) -> Result<()> {
        if self.refuse.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "the journal refuses".to_owned()));
        }
        let placed = self.home.placement().epoch(shard).is_some_and(|epoch| epoch >= seat_epoch);
        self.rows.lock().unwrap().push((database, shard, places, node.to_owned(), seat_epoch, placed));
        Ok(())
    }
}

/// The seat's intent is durable before the `Place` that records the seat (SHARD-v2 R4), names the exact seat, and a failed
/// append stops the split with no `Place`; a retry after the journal answers again records the same intent once placed.
#[tokio::test]
async fn a_remote_split_records_the_seat_intent_before_its_place() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let (giver, receiver) = (ShardId(1), ShardId(2));
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let journal = Journal::new(&loopback.database.home);
    let seating = || Some(crate::Seating { intents: &*journal as &dyn crate::SeatIntents, database: HOME_DATABASE, pool: None });
    let log = loopback.database.log.as_ref();

    journal.refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(split_remote(&loopback.database.home, log, &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", seating()).await.is_err());
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == receiver)), 0,
        "a failed intent append commits no Place");
    assert_eq!(loopback.database.home.placement().seat_of(receiver), None);

    journal.refuse.store(false, std::sync::atomic::Ordering::SeqCst);
    let handoff = split_remote(&loopback.database.home, log, &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", seating()).await.unwrap();
    assert_eq!(journal.rows(), 1);
    let (database, shard, places, node, epoch, placed) = journal.rows.lock().unwrap()[0].clone();
    assert_eq!((database, shard, node.as_str(), epoch), (HOME_DATABASE, receiver, "node-b", handoff.epoch));
    assert_eq!(places, vec![rtdb_fold_persisted::history::PlacedRange::from(&prefixes(0x40, 0x60))]);
    assert!(!placed, "the intent was durable while placement did not hold the seat yet");

    let again = split_remote(&loopback.database.home, log, &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", seating()).await.unwrap();
    assert_eq!(again, handoff);
    assert_eq!(journal.rows(), 1, "a repeat answered from placement records nothing more");
}

/// The failover's reseat records the successor's intent under the epoch the fence installs, before the takeover and fence.
#[tokio::test]
async fn a_remote_failover_records_the_successor_seat_intent_before_its_fence() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut one = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let journal = Journal::new(&loopback.database.home);
    let seating = || Some(crate::Seating { intents: &*journal as &dyn crate::SeatIntents, database: HOME_DATABASE, pool: None });

    journal.refuse.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", seating()).await.is_err());
    assert_eq!(loopback.database.home.placement().epoch(shard), Some(1), "a failed intent append fences nothing");

    journal.refuse.store(false, std::sync::atomic::Ordering::SeqCst);
    let failed = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", seating()).await.unwrap();
    let (_, recorded, _, node, epoch, placed) = journal.rows.lock().unwrap()[0].clone();
    assert_eq!((recorded, node.as_str(), epoch, placed), (shard, "b", failed.epoch, false));
    fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", seating()).await.unwrap();
    assert_eq!(journal.rows(), 1, "a repeat past the failed epoch records nothing more");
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
    let first = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", None).await.unwrap();
    assert_eq!(first.epoch, 2, "the failover installed a successor under the next epoch");
    assert_eq!(first.node.as_deref(), Some("b"), "the successor runs on another node of the ring");
    let again = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", None).await.unwrap();
    assert_eq!(again, first, "a repeat answers the failover done");
    assert_eq!(loopback.database.home.placement().epoch(shard), Some(2), "the epoch was bumped once");
    assert_eq!(loopback.database.home.placement().seat_of(shard), Some("b"), "the failover's Place reseats the successor's node");
    assert!(fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 5, &nodes, "a", None).await.is_err(),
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

    let seats = BTreeMap::from([(ShardId(2), Seat { database: loopback.database_of(2), node: "a".to_owned() })]);
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let failed = complete_registration(&new_home, &*loopback.shards(), Duration::from_millis(50), &nodes, &seats, None).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!((failed[0].shard, failed[0].epoch), (ShardId(2), 2));
    assert!(new_home.unregistered().is_empty(), "a shard failed over counts as registered");
    let repeated = complete_registration(&new_home, &*loopback.shards(), Duration::from_millis(50), &nodes, &seats, None).await.unwrap();
    assert!(repeated.is_empty(), "a repeated round fails nobody twice");
    assert_eq!(new_home.placement().epoch(ShardId(2)), Some(2));
}

/// §7 step 4, driven by home's timer: after a home failover a shard that never registers is failed over within one
/// detection interval, with no caller driving the round by hand, and grants resume.
#[tokio::test]
async fn the_timer_fails_over_an_unregistered_shard_after_a_home_failover() {
    use crate::multi::failover::driver::{FailoverDriver, Intervals, SeatSource};
    let loopback = Loopback::new();
    let ports = loopback.staged(3).await;
    let new_home = reseat_in_memory_home(&loopback.database.home, &loopback.database.log, DbHead::genesis([1; 16])).unwrap();
    let side = loopback.side(&new_home);
    ports[&ShardId(1)].follow_remote(Arc::clone(&side)).await.unwrap();
    new_home.beacon().await.unwrap();
    assert_eq!(new_home.unregistered(), vec![ShardId(2)]);

    // Guessed fixture: the loopback places shards seatless, so the seat source names shard 2's.
    let seats = BTreeMap::from([(ShardId(2), Seat { database: loopback.database_of(2), node: "a".to_owned() })]);
    let source: SeatSource = Box::new(move |_| seats.clone());
    let _timer = FailoverDriver {
        home: Arc::clone(&new_home), databases: loopback.shards(), seat_intents: None, candidates: Arc::new(Candidates::of(&["a", "b"])),
        database: loopback.database_of(1), node: "b".to_owned(),
        intervals: Intervals { slot_window_max: Duration::from_millis(10), detection: Duration::from_millis(50) }, seats: Arc::new(source),
    }.spawn();
    let registered = tokio::time::timeout(Duration::from_secs(5), async {
        while !new_home.unregistered().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }).await;
    assert!(registered.is_ok(), "the timer failed the silent shard over, which registers its successor");
    assert_eq!(new_home.placement().epoch(ShardId(2)), Some(2));
}

/// A split asked again after home restarted answers the same `Place`, from home's own stream (the placement trail of the
/// new home is its replay's, and a map restored from a root has none).
#[tokio::test]
async fn a_split_repeated_after_a_home_restart_answers_the_same_place() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    let receiver = ShardId(2);
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    drop(ports);

    let reseated = reseat_in_memory_home(&loopback.database.home, &loopback.database.log, DbHead::genesis([1; 16])).unwrap();
    let again = split_remote(&reseated, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();
    assert_eq!(again, handoff, "the restarted home answers the Place it appended");
    assert_eq!(reseated.placement().seat_of(receiver), Some("node-b"), "the seat is in the persisted map");
    assert!(split_remote(&reseated, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-c", None).await.is_err());
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == receiver)), 1);
    assert!(split_remote(&reseated, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x50)], "node-b", None).await.is_err());
}

/// The repeat rests on records, not on the trail: a placement map restored from a root holds none, and home's stream
/// still names the `Place`; where a root trimmed the record too, the version is not known and the split is not made again.
#[tokio::test]
async fn a_split_repeated_over_a_restored_placement_map_is_answered_from_the_stream_or_refused_trimmed() {
    use rtdb_value::schema::Schema;
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let (giver, receiver) = (ShardId(1), ShardId(2));
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(&loopback.database.home, loopback.database.log.as_ref(), &mut one, receiver, vec![prefixes(0x40, 0x60)], "node-b", None).await.unwrap();

    let restored = rtdb_fold_persisted::history::ShardPlacement::try_decode(&loopback.database.home.placement().encode().unwrap()).unwrap();
    assert!(restored.changes(0, restored.version()).is_empty(), "a restored map holds no placement trail");
    let named = [rtdb_fold_persisted::history::PlacedRange::from(&prefixes(0x40, 0x60))];
    let found = crate::repeated_split_for_tests(&restored, loopback.database.log.as_ref(), giver, receiver, &named).await.unwrap();
    assert_eq!(found, Some(handoff.place), "home's stream names the Place");

    let trimmed = MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1));
    let refused = crate::repeated_split_for_tests(&restored, &trimmed, giver, receiver, &named).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_fold_persisted::errors::PLACEMENT_TRIMMED.name, "a Place no record holds is never answered by a second one");
}

/// The Place back is made once: asked again, before or after the rest of the merge, home answers the `Place` it appended.
#[tokio::test]
async fn a_shard_is_given_back_once_and_a_repeat_answers_the_same_place() {
    let loopback = Loopback::new();
    let _ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let first = give_back_remote(&loopback.database.home, loopback.database.log.as_ref(), giver).await.unwrap();
    let again = give_back_remote(&loopback.database.home, loopback.database.log.as_ref(), giver).await.unwrap();
    assert_eq!(first, again);
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == ShardId::HOME)), 1);

    let reseated = reseat_in_memory_home(&loopback.database.home, &loopback.database.log, DbHead::genesis([1; 16])).unwrap();
    assert_eq!(give_back_remote(&reseated, loopback.database.log.as_ref(), giver).await.unwrap(), first, "and after a restart");
    assert!(give_back_remote(&reseated, loopback.database.log.as_ref(), ShardId::HOME).await.is_err());
}

/// A merge driven from home: the giver's writer runs elsewhere and is never called. Home places its ranges back, waits for
/// it to be complete, fences its database, adopts its tail copied and ends its stream, retiring its database; asked again
/// at every point it finishes what is left and answers the same `Place`.
#[tokio::test]
async fn a_remote_shard_is_merged_into_home_once_and_a_repeat_finds_each_step_done() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut home = loopback.database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let heads = EmptyHeads { head: parts_on(&loopback.database, giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).durable.head().clone() };
    let log = loopback.database.log.as_ref();

    let merged = merge_remote(&loopback.database.home, log, &mut home, &*loopback.shards(), &heads, giver, loopback.database_of(1), u64::MAX, None).await.unwrap();
    assert_eq!(home.applied_through(), Version(written), "home's state holds the giver's tail");
    assert!(home.adopted(merged.handoff.place));
    assert!(merged.adopted.is_some());
    assert_eq!(loopback.database.home.route(ONE).shard, ShardId::HOME);
    assert!(loopback.database.home.placement().stream_of(giver).is_none(), "the stream is back in home's log");
    assert!(loopback.databases.live(loopback.database_of(1)), "the giver's database is retired, kept seatable until P2′ holds (R60 P1 §4)");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Stream { shard, database } if *shard == giver && database.is_nil())), 1);
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Adopted { from, .. } if *from == giver)), 1);

    let again = merge_remote(&loopback.database.home, log, &mut home, &*loopback.shards(), &heads, giver, loopback.database_of(1), u64::MAX, None).await.unwrap();
    assert_eq!(again.handoff, merged.handoff, "a repeat answers the same Place");
    assert!(again.adopted.is_none(), "and adopts nothing again");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == ShardId::HOME)), 1);
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Stream { shard, database } if *shard == giver && database.is_nil())), 1);
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Adopted { from, .. } if *from == giver)), 1);
}

/// A merge asked while the giver still owes a version is refused and appends no `Adopted`; once it is complete the same
/// call finishes, and the `Place` is the one the first call made.
#[tokio::test]
async fn a_merge_before_the_giver_is_complete_is_refused_and_finishes_when_asked_again() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut home = loopback.database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let owed = ports[&giver].grant(ask(giver, 1, HOME_EPOCH)).await.unwrap().grants[0].version;
    let heads = EmptyHeads { head: parts_on(&loopback.database, giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).durable.head().clone() };
    let log = loopback.database.log.as_ref();

    let refused = merge_remote(&loopback.database.home, log, &mut home, &*loopback.shards(), &heads, giver, loopback.database_of(1), u64::MAX, None).await.unwrap_err();
    assert_eq!(refused.code.name, crate::errors::GIVER_INCOMPLETE.name);
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Adopted { .. })), 0);
    assert!(loopback.databases.live(loopback.database_of(1)), "nothing is disposed of while the giver is incomplete");

    ports[&giver].submit(FrameBatch {
        terms: Default::default(), shard: giver, epoch: 1, home_epoch: HOME_EPOCH, released: vec![owed], frames: Vec::new(),
    }).await.unwrap();
    let merged = merge_remote(&loopback.database.home, log, &mut home, &*loopback.shards(), &heads, giver, loopback.database_of(1), u64::MAX, None).await.unwrap();
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { shard, .. } if *shard == ShardId::HOME)), 1, "one Place for both calls");
    assert!(loopback.databases.live(loopback.database_of(1)), "the giver is retired, kept seatable until P2′ holds (R60 P1 §4)");
    assert!(merged.handoff.place >= owed);
}

/// A shard a legacy `Place` left unseated is seated on the node that wakes home once: a repeat appends no second `Place`,
/// and a shard that has a seat keeps it. A node starts exactly the shards seated on it, and an unseated shard starts only
/// where no node is named.
#[tokio::test]
async fn an_unseated_shard_is_seated_once_and_a_node_starts_only_the_shards_seated_on_it() {
    use crate::multi::sharded::starts_on;
    let loopback = Loopback::new();
    let _ports = loopback.staged(3).await;
    let (unseated, seated) = (ShardId(1), ShardId(2));
    let home = &loopback.database.home;
    home.seat_unseated(seated, "node-b").await.unwrap();
    assert_eq!(home.placement().seat_of(unseated), None);
    let places = loopback.count_in_home(|record| matches!(record, ShardRecord::Place { .. }));

    home.seat_unseated(unseated, "node-a").await.unwrap();
    assert_eq!(home.placement().seat_of(unseated), Some("node-a"), "the wake seats the unseated shard on its own node");
    assert_eq!(home.placement().epoch(unseated), Some(1), "the seat moves no epoch");
    home.seat_unseated(unseated, "node-c").await.unwrap();
    home.seat_unseated(seated, "node-a").await.unwrap();
    assert_eq!(home.placement().seat_of(unseated), Some("node-a"), "a seated shard keeps its seat");
    assert_eq!(home.placement().seat_of(seated), Some("node-b"));
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Place { .. })), places + 1, "one Place seated it, no repeat");

    let placement = home.placement();
    let started = |node: Option<&str>| placement.shards().filter(|shard| starts_on(node, placement.seat_of(*shard))).collect::<Vec<_>>();
    assert_eq!(started(Some("node-a")), vec![unseated], "node-a skips the shard seated on node-b and starts its own");
    assert_eq!(started(Some("node-b")), vec![seated]);
    assert!(started(Some("node-c")).is_empty());
    assert_eq!(started(None), vec![unseated, seated], "the in-process configuration starts every shard");
    assert!(!starts_on(Some("node-a"), None), "a production node starts no unseated shard");
}

/// A failover repeated after home restarted answers the epoch the persisted map holds, without a second fence.
#[tokio::test]
async fn a_failover_repeated_after_a_home_restart_answers_the_epoch_it_holds() {
    let loopback = Loopback::new();
    let _ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let nodes = vec!["a".to_owned(), "b".to_owned()];
    let first = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", None).await.unwrap();
    let reseated = reseat_in_memory_home(&loopback.database.home, &loopback.database.log, DbHead::genesis([1; 16])).unwrap();
    let again = fail_over_remote(&reseated, &*loopback.shards(), loopback.database_of(1), shard, 1, &nodes, "a", None).await.unwrap();
    assert_eq!(again, first);
    assert_eq!(reseated.placement().epoch(shard), Some(first.epoch));
}

/// A remote merge that crashed between its `Place` and its `Adopted`, repeated, rolls forward (SHARD-v2 R60 P1 §3): it composes
/// the giver's listed root at its one `Adopted` before it ends the stream and retires the giver's database. GUESSED
/// fixture (unrun): that the staged receiver's root is listed in home's root of roots.
#[tokio::test]
async fn a_remote_merge_crashed_between_its_place_and_its_adopted_rolls_forward_when_repeated() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut home = loopback.database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await;
    let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let heads = EmptyHeads { head: parts_on(&loopback.database, giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).durable.head().clone() };
    let log = loopback.database.log.as_ref();

    let handoff = give_back_remote(&loopback.database.home, log, giver).await.unwrap();
    assert!(!home.adopted(handoff.place) && !home.composed(handoff.place), "the crash point: the Place alone is durable");

    let merged = merge_remote(&loopback.database.home, log, &mut home, &*loopback.shards(), &heads, giver, loopback.database_of(1), u64::MAX, None).await.unwrap();
    assert!(home.composed(handoff.place), "the repeat composes the giver's root at its Adopted");
    assert!(merged.adopted.is_some());
    assert_eq!(home.applied_through(), Version(written));
    assert!(loopback.databases.live(loopback.database_of(1)), "the giver is retired, kept seatable until P2′ holds (R60 P1 §4)");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Adopted { from, .. } if *from == giver)), 1);
}

/// Every incarnation of a receiver has a database id of its own (SHARD-v2 §2): a receiver prepared, never placed and
/// disposed of, then split to again by the same number, gets a new id, and what the old one's disposal settled is untouched.
#[tokio::test]
async fn a_receiver_split_again_after_its_unplaced_database_was_disposed_of_takes_a_new_database() {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    let shard = ShardId(2);
    let (pending, old) = home.begin_prepare(shard, HOME_DATABASE).unwrap();
    assert_eq!(old, crate::database_of(HOME_DATABASE, shard, pending.version()), "named by its Prepare's version");
    pending.commit().await.unwrap();
    loopback.databases.create(old).await.unwrap();
    assert_eq!(home.placement().unplaced().map(|(_, own)| own.database()).collect::<Vec<_>>(), vec![old]);
    assert_eq!(crate::dispose_prepared(home, loopback.databases.as_ref()).await.unwrap(), vec![old]);
    assert!(!loopback.databases.live(old), "the unplaced database is disposed of");

    let new = prepare_own(home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    assert_ne!(new, old, "a second incarnation never reuses the disposed id");
    assert!(loopback.databases.live(new));
    assert!(!loopback.databases.live(old), "the first incarnation stays disposed of");
    assert_eq!(home.placement().retired_of(shard).collect::<Vec<_>>(), vec![old], "its id is retired, never forgotten");
    assert_eq!(home.placement().stream_of(shard).map(|own| own.database()), Some(new));
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Prepare { .. })), 2, "each incarnation has its Prepare");
}

/// A split repeated for the same `Prepare` (a lost reply, a crash between `Prepare` and `Stream`) derives the same id: the
/// `Prepare` and the database already made are found, and neither is made twice.
#[tokio::test]
async fn a_repeated_split_for_the_same_prepare_derives_the_same_database() {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    let shard = ShardId(2);
    let (pending, prepared) = home.begin_prepare(shard, HOME_DATABASE).unwrap();
    pending.commit().await.unwrap();
    loopback.databases.create(prepared).await.unwrap();

    let first = prepare_own(home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let again = prepare_own(home, shard, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    assert_eq!((first, again), (prepared, prepared), "the Prepare's database is the one both answer");
    assert_eq!(loopback.count_in_home(|record| matches!(record, ShardRecord::Prepare { .. })), 1, "no second Prepare");
    assert!(home.placement().retired_of(shard).next().is_none(), "nothing is retired");
}

/// A database id a disposal settled is never created again: an id whose head shows the tombstone is refused.
#[tokio::test]
async fn a_database_id_that_was_disposed_of_is_refused_to_a_new_incarnation() {
    let loopback = Loopback::new();
    let home = &loopback.database.home;
    let (pending, old) = home.begin_prepare(ShardId(2), HOME_DATABASE).unwrap();
    pending.commit().await.unwrap();
    loopback.databases.create(old).await.unwrap();
    loopback.databases.dispose(old).await.unwrap();
    let refused = crate::multi::remote::topology::refuse_disposed(home, loopback.databases.as_ref(), old).await.unwrap_err();
    assert!(refused.code == crate::errors::DATABASE_DISPOSED, "a disposed database's id is refused");
}

/// SHARD-v2 §7: a failed shard is re-seated on a live node that held no seat before, chosen from the pool's live nodes and
/// not from the nodes placement already seats shards on.
#[tokio::test]
async fn a_failed_shard_is_reseated_on_a_live_node_that_held_no_seat_before() {
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut one = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;
    let placement = loopback.database.home.placement();
    assert!(placement.shards().all(|shard| placement.seat_of(shard).is_none()), "no node holds a seat: placement has no ring to offer");

    let live = ["a", "fresh-1", "fresh-2"].map(String::from).to_vec();
    let failed = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &live, "a", None).await.unwrap();
    let chosen = failed.node.clone().unwrap();
    assert!(chosen == "fresh-1" || chosen == "fresh-2", "the successor is a live node that held no seat: {chosen}");
    assert_eq!(loopback.database.home.placement().seat_of(shard), Some(chosen.as_str()), "the fence seats it");
    assert_eq!(Some(&chosen), crate::successor_node(loopback.database_of(1), shard, 2, &live, "a"),
        "the choice is the rendezvous one for the database, the shard and the new seat epoch");
}

/// SHARD-v2 §7: the failed node is never its own successor, and with no other live candidate nothing fails over: the
/// failover answers busy, fences nothing and records no intent, and the next round asks again.
#[tokio::test]
async fn the_failed_node_is_never_chosen_and_no_candidate_fails_nothing_over() {
    let database = Uuid::from_u128(7);
    let nodes: Vec<String> = ["a", "b", "c", "d"].map(String::from).to_vec();
    for epoch in 1..64 {
        for shard in 1..4 {
            let chosen = crate::successor_node(database, ShardId(shard), epoch, &nodes, "b");
            assert!(chosen.is_some_and(|node| node != "b"), "the failed node is excluded at epoch {epoch}");
        }
    }
    assert_eq!(crate::successor_node(database, ShardId(1), 2, &["b".to_owned()], "b"), None);
    assert_eq!(crate::successor_node(database, ShardId(1), 2, &[], "b"), None);

    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut one = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    one.transact(&[delete(b"a", ONE)]).await;
    let journal = Journal::new(&loopback.database.home);
    let seating = || Some(crate::Seating { intents: &*journal as &dyn crate::SeatIntents, database: HOME_DATABASE, pool: None });
    for alone in [Vec::new(), vec!["a".to_owned()]] {
        let refused = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &alone, "a", seating())
            .await.unwrap_err();
        assert_eq!(refused.code, crate::errors::SEAT_NO_CANDIDATE);
    }
    assert_eq!(loopback.database.home.placement().epoch(shard), Some(1), "no candidate fences nothing");
    assert_eq!(journal.rows(), 0, "and records no intent");
}

/// SHARD-v2 §7: drivers that read the same live set choose the same node whatever order they list it in, so retries and
/// competing drivers converge; the seat-epoch fence still decides which act wins.
#[tokio::test]
async fn two_drivers_over_the_same_live_set_pick_the_same_node() {
    let database = Uuid::from_u128(9);
    let one: Vec<String> = ["n1", "n2", "n3", "n4", "n5"].map(String::from).to_vec();
    let mut other = one.clone();
    other.reverse();
    other.rotate_left(2);
    for shard in 1..8 {
        for epoch in 2..10 {
            assert_eq!(
                crate::successor_node(database, ShardId(shard), epoch, &one, "n3"),
                crate::successor_node(database, ShardId(shard), epoch, &other, "n3"),
            );
        }
    }
    let loopback = Loopback::new();
    let ports = loopback.staged(2).await;
    let shard = ShardId(1);
    let mut writer = loopback.database.writer_on(shard, 1, Arc::clone(&ports[&shard]) as Arc<dyn ShardPort>).await;
    writer.transact(&[delete(b"a", ONE)]).await;
    let live = ["a", "b", "c"].map(String::from).to_vec();
    let mut shuffled = live.clone();
    shuffled.reverse();
    let first = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &live, "a", None).await.unwrap();
    let second = fail_over_remote(&loopback.database.home, &*loopback.shards(), loopback.database_of(1), shard, 1, &shuffled, "a", None).await.unwrap();
    assert_eq!(second, first, "a second driver, over the set in another order, answers the same node and epoch");
}
