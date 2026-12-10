//! A seated node adopts the `Place` that gave its shard its places before it serves them (SHARD-v2 §2, R4), over the loopback
//! seam of [`remote`](super::remote): `start_seated` runs [`adopt_received`] between building the writer and handing it to its
//! task, and these tests run the same function over the same seam.

use std::sync::Mutex;

use uuid::Uuid;

use super::remote_topology::{HOME_DATABASE, Loopback, prefixes};
use super::stage2b::parts_on;
use super::*;
use crate::multi::shard::own_log::own_tail;
use crate::multi::shard::port::CommittedFrame;
use crate::multi::shard::seated::{Received, adopt_received};
use crate::multi::shard::{
    Assigned, Bound, Handoff, HomeSide, ParticipantHead, ParticipantHeads, RunningShard, SeatedHost, ShardFlush, ShardNode, prepare_own,
    split_remote,
};

const DB: Uuid = Uuid::from_u128(0xAD07);

/// The giver's head as a follower reads it: the head of its running writer, which these tests hold.
struct OneHead(rtdb_fold_persisted::head::HeadState);

#[async_trait::async_trait]
impl ParticipantHeads for OneHead {
    async fn durable_head(&self, _shard: ShardId) -> Result<ParticipantHead> {
        Ok(ParticipantHead { head: self.0.clone(), applied: Version(0), epoch: 1 })
    }
}

/// Shard 1 owns the quarter from `0x40`, holds the epoch sets `moved` and `kept`, and wrote one key; home split `0x40..0x60`
/// off it to shard 2, seated on node B. Nothing of shard 2 exists but its prepared database and the `Place`.
struct Split {
    loopback: Arc<Loopback>,
    side: Arc<dyn HomeSide>,
    one: ShardWriter,
    receiver: ShardId,
    handoff: Handoff,
    written: u64,
}

async fn split_to_node_b() -> Split { split_to_node_b_carrying(true).await }

/// [`split_to_node_b`], the giver holding the epoch sets `carries` says: without them the handoff carries nothing.
async fn split_to_node_b_carrying(carries: bool) -> Split {
    use super::topology::{slot_places, with_epochs};
    let loopback = Arc::new(Loopback::new());
    let ports = loopback.staged(2).await;
    let giver = ShardId(1);
    let mut one = loopback.database.writer_on(giver, 1, Arc::clone(&ports[&giver]) as Arc<dyn ShardPort>).await.with_typed_places(slot_places);
    let written = version(&one.transact(&[delete(b"a", ONE)]).await[0]);
    let receiver = ShardId(2);
    let side = loopback.side(&loopback.database.home);
    prepare_own(&loopback.database.home, receiver, &*loopback.shards(), HOME_DATABASE).await.unwrap();
    let handoff = split_remote(
        &loopback.database.home, loopback.database.log.as_ref(), giver, receiver, vec![prefixes(0x40, 0x60)], "node-b", None,
    ).await.unwrap();
    one.catch_up().await.unwrap();
    if carries {
        with_epochs(&mut one, &[(b"moved", 640), (b"kept", 90)]);
    }
    Split { loopback, side, one, receiver, handoff, written }
}

impl Split {
    /// A writer of shard 2 as node B builds it at a start: over an empty catalog, its port a fresh take-over of the database.
    async fn writer_on_b(&self) -> ShardWriter {
        use super::topology::slot_places;
        let port = self.loopback.node_of(2, Arc::clone(&self.side)).await;
        ShardWriter::new(parts_on(&self.loopback.database, self.receiver, self.handoff.epoch, port as Arc<dyn ShardPort>))
            .unwrap().with_typed_places(slot_places)
    }

    /// The frames shard 2's own database holds: what a start reads before it adopts.
    async fn frames(&self) -> Vec<CommittedFrame> {
        let log = self.loopback.shards().reader(self.loopback.database_of(2)).await.unwrap();
        own_tail(log.as_ref(), self.receiver, Version(0), Version(u64::MAX)).await.unwrap()
    }

    /// What node B's start runs for `writer`: `adopt_received` over the placement home follows, the giver's database and head.
    async fn adopt(&self, writer: &mut ShardWriter, flush: &dyn ShardFlush) -> Result<Option<Bound>> {
        let placement = self.loopback.database.home.placement();
        let databases = self.loopback.shards();
        let heads = OneHead(self.one.head().clone());
        let frames = self.frames().await;
        let received = Received {
            home: &*self.side, home_tail: self.loopback.database.log.as_ref(), placement: &placement, databases: &*databases,
            home_database: HOME_DATABASE, heads: &heads, unpublished: 16 << 20, flush,
        };
        adopt_received(&received, writer, &frames, None, Version(0)).await
    }

    async fn adopted_frames(&self) -> usize {
        use rtdb_format::log_record::{Record, shard::ShardRecord};
        self.frames().await.iter().filter(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Adopted { .. }))).count()
    }
}

/// A split to node B: B adopts the giver's tail, its moved epoch set (published by the flush before the `Adopted`) and the
/// `Place`'s version before it serves, so a write that was in the giver's tail is B's; started again over its own database it
/// finds the `Adopted` and does nothing.
#[tokio::test]
async fn a_split_to_node_b_is_adopted_with_its_tail_and_carries_before_b_serves() {
    use super::topology::{EpochFlush, documents_at, epoch_places};
    let split = split_to_node_b().await;
    let mut two = split.writer_on_b().await;
    assert!(!two.adopted(split.handoff.place), "B holds nothing of the Place before it adopts");

    let flush = EpochFlush::new(split.handoff.place, false);
    let adopted = split.adopt(&mut two, &flush).await.unwrap().expect("B adopts the Place it was seated by");
    assert!(adopted.through >= split.handoff.place);
    assert!(two.adopted(split.handoff.place));
    assert_eq!(two.applied_through(), Version(split.written), "the giver's tail through the Place is B's state (V8)");
    assert_eq!(*flush.seen.lock().unwrap(), vec![(vec![b"moved".to_vec()], false)], "the carries were published before the Adopted");
    assert_eq!(epoch_places(&two.head().meta), vec![b"moved".to_vec()], "only the moved place's epoch set came");
    assert_eq!(documents_at(&two.head().meta, b"moved"), documents_at(&split.one.head().meta, b"moved"));

    let mut restarted = split.writer_on_b().await;
    assert_eq!(split.adopt(&mut restarted, &flush).await.unwrap(), None, "a start over a database that holds the Adopted adopts nothing");
    assert_eq!(split.adopted_frames().await, 1);
}

/// B crashes after it staged the adoption and lost its flush, restarts, and finishes: one `Adopted`, whichever number of
/// starts it took, and a start after that adopts nothing.
#[tokio::test]
async fn b_crashing_mid_adoption_restarts_and_adopts_exactly_once() {
    use super::topology::EpochFlush;
    let split = split_to_node_b().await;
    let flush = EpochFlush::new(split.handoff.place, true);

    let mut first = split.writer_on_b().await;
    assert!(split.adopt(&mut first, &flush).await.is_err(), "the flush was lost: the crash is before the Adopted");
    assert!(!first.adopted(split.handoff.place));
    assert_eq!(split.adopted_frames().await, 0, "nothing was appended");

    let mut second = split.writer_on_b().await;
    split.adopt(&mut second, &flush).await.unwrap().expect("the restarted node finishes the adoption");
    assert_eq!(second.applied_through(), Version(split.written));
    assert_eq!(split.adopted_frames().await, 1);

    let mut third = split.writer_on_b().await;
    assert_eq!(split.adopt(&mut third, &flush).await.unwrap(), None, "a third start double-applies nothing");
    assert_eq!(split.adopted_frames().await, 1, "exactly one Adopted in all");
}

/// A node host that adopts as `start_seated` does before it hands the writer to its task.
struct AdoptingHost {
    split: Arc<Split>,
    flush: Mutex<Arc<dyn ShardFlush>>,
}

#[async_trait::async_trait]
impl SeatedHost for AdoptingHost {
    async fn start(&self, _database: Uuid, _shard: ShardId, seat: Assigned) -> Result<RunningShard> {
        let mut writer = self.split.writer_on_b().await;
        let flush = Arc::clone(&self.flush.lock().unwrap());
        self.split.adopt(&mut writer, flush.as_ref()).await?;
        Ok(RunningShard::spawn(writer, Arc::clone(&self.split.side), seat.database))
    }

    async fn settle(&self, _database: Uuid, _shard: ShardId, _running: &RunningShard) -> Result<()> { Ok(()) }
}

/// A flush whose published root home's root of roots does not list yet: refused [`SHARD_ROOT_UNLISTED`], Busy, on its first
/// call, as a seated node's flush is while home has not published.
struct UnlistedOnce {
    first: std::sync::atomic::AtomicBool,
    inner: super::topology::EpochFlush,
}

#[async_trait::async_trait]
impl ShardFlush for UnlistedOnce {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<rtdb_fold_persisted::catalog::ShardRoot> {
        if self.first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(Anomaly::from_code(crate::multi::shard::errors::SHARD_ROOT_UNLISTED, "home lists no root yet"));
        }
        self.inner.flush(writer, through).await
    }
}

/// Until the `Adopted` is durable the node runs no writer of the shard, so a request for a moved place finds none and is
/// answered `Moved`, which a client retries; a root home has not listed yet is refused retryably (Busy), never adopted
/// without its carries. Once home lists it, the node's next pass adopts and serves.
#[tokio::test]
async fn a_moved_place_is_not_served_before_its_adopted_and_the_refusal_is_retryable() {
    use super::topology::EpochFlush;
    let split = Arc::new(split_to_node_b().await);
    let flush = Arc::new(UnlistedOnce { first: std::sync::atomic::AtomicBool::new(true), inner: EpochFlush::new(split.handoff.place, false) });
    let host = Arc::new(AdoptingHost { split: Arc::clone(&split), flush: Mutex::new(flush as Arc<dyn ShardFlush>) });
    let node = ShardNode::new("node-b".to_owned(), Arc::clone(&host) as Arc<dyn SeatedHost>);
    let placement = split.loopback.database.home.placement();

    let refused = node.reconcile(DB, &placement).await.unwrap_err();
    assert_eq!(refused.code, crate::multi::shard::errors::SHARD_ROOT_UNLISTED, "home lists no root yet: refused");
    assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "the refusal is retryable");
    assert!(node.handle(DB, split.receiver).await.is_none(), "no writer serves the moved place before its Adopted");
    assert_eq!(split.adopted_frames().await, 0);

    assert_eq!(node.reconcile(DB, &placement).await.unwrap().started, vec![split.receiver], "the next pass adopts and starts it");
    assert!(node.handle(DB, split.receiver).await.is_some());
    assert_eq!(split.adopted_frames().await, 1);
}

/// A flush that publishes what it flushed to home through the shard port, as a seated node's does, and notes whether the
/// `Adopted` was appended yet. `Sharded::publish` lists the root in the root of roots and records that
/// ([`Home::roots_listed`]); this test stands in for it.
struct PublishingFlush {
    inner: super::topology::EpochFlush,
    side: Arc<dyn HomeSide>,
    home: Arc<Home>,
    epoch: u64,
    adopted_at_publish: Mutex<Vec<bool>>,
}

#[async_trait::async_trait]
impl ShardFlush for PublishingFlush {
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<rtdb_fold_persisted::catalog::ShardRoot> {
        let root = self.inner.flush(writer, through).await?;
        self.adopted_at_publish.lock().unwrap().push(writer.adopted(self.inner.place));
        assert!(!self.side.publish_shard_root(writer.shard(), self.epoch, root.clone()).await?, "home lists nothing before it publishes");
        self.home.roots_listed(std::slice::from_ref(&root));
        assert!(self.side.publish_shard_root(writer.shard(), self.epoch, root.clone()).await?, "asked again, home answers it is listed");
        Ok(root)
    }
}

/// SHARD-v2 R4: the receiver's flushed root reaches home's root of roots through the shard port before its `Adopted`, whether
/// or not the handoff carried anything: a base the giver's files gave it is listed by a root of its own first, so the
/// files are reachable through the receiver before the giver can be disposed of.
#[tokio::test]
async fn a_seated_receiver_publishes_its_root_to_home_before_its_adopted() {
    use super::topology::EpochFlush;
    for (carries, base) in [(true, false), (false, true)] {
        let split = split_to_node_b_carrying(carries).await;
        let mut two = split.writer_on_b().await;
        if base {
            two.adopt_base();
        }
        let flush = PublishingFlush {
            inner: EpochFlush::new(split.handoff.place, false), side: Arc::clone(&split.side),
            home: Arc::clone(&split.loopback.database.home), epoch: split.handoff.epoch, adopted_at_publish: Mutex::new(Vec::new()),
        };
        split.adopt(&mut two, &flush).await.unwrap().expect("B adopts the Place it was seated by");
        assert_eq!(*flush.adopted_at_publish.lock().unwrap(), vec![false], "the root was published before the Adopted was appended");
        let published = split.loopback.database.home.published_roots();
        assert_eq!(published.iter().map(|root| root.shard).collect::<Vec<_>>(), vec![split.receiver], "B's root is in home's root of roots");
        assert!(!split.loopback.database.home.roots_unlisted(), "and home's root of roots lists it");
    }

    // A handoff that carries nothing and gave no base has nothing to publish.
    let split = split_to_node_b_carrying(false).await;
    let mut two = split.writer_on_b().await;
    let flush = EpochFlush::new(split.handoff.place, false);
    split.adopt(&mut two, &flush).await.unwrap().expect("B adopts");
    assert!(flush.seen.lock().unwrap().is_empty(), "no carries and no base: nothing is flushed before the Adopted");
}

/// SHARD-v2 R4: home accepts a root only from the shard's writer at the epoch its placement holds now. Any other epoch is
/// refused `stale`; a repeat of the same root, as a lost reply makes it, changes nothing; an older root never replaces a
/// newer one; a root of another shard than the one it is published for is refused.
#[tokio::test]
async fn a_publication_at_a_stale_epoch_is_refused_and_a_repeat_is_keyed_and_monotone() {
    use super::topology::listed_root;
    let split = split_to_node_b().await;
    let home = &split.loopback.database.home;
    let head = split.one.head().clone();
    let root = |frontier: u64| listed_root(&head, split.receiver, Version(frontier));

    for epoch in [split.handoff.epoch + 1, 0] {
        let refused = split.side.publish_shard_root(split.receiver, epoch, root(5)).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::SHARD_STALE, "a root at epoch {epoch} is not the seat's");
    }
    assert!(home.published_roots().is_empty(), "nothing a stale writer published is recorded");
    let elsewhere = split.side.publish_shard_root(split.receiver, split.handoff.epoch, listed_root(&head, ShardId(1), Version(5))).await.unwrap_err();
    assert_eq!(elsewhere.code, crate::multi::shard::errors::TOPOLOGY_INVALID, "a root of another shard is refused");

    assert!(!split.side.publish_shard_root(split.receiver, split.handoff.epoch, root(7)).await.unwrap());
    assert!(!split.side.publish_shard_root(split.receiver, split.handoff.epoch, root(7)).await.unwrap(), "a repeat is the same answer");
    assert!(!split.side.publish_shard_root(split.receiver, split.handoff.epoch, root(6)).await.unwrap(), "an older root is not recorded");
    assert_eq!(home.published_roots().iter().map(|root| root.frontier).collect::<Vec<_>>(), vec![Version(7)]);
    assert!(home.roots_unlisted());

    home.roots_listed(&home.published_roots());
    assert!(!home.roots_unlisted());
    assert!(split.side.publish_shard_root(split.receiver, split.handoff.epoch, root(7)).await.unwrap(), "listed once home published");
    assert!(!split.side.publish_shard_root(split.receiver, split.handoff.epoch, root(8)).await.unwrap(), "a newer root is listed at the next publish");
    assert!(home.roots_unlisted());
}

/// SHARD-v1 §9 step 6, SHARD-v2 §2: the base a seated receiver starts from is its giver's flushed image taken over by
/// reference under the receiver's own catalog id, with the receiver's places, no listed shard roots, and the census of the
/// moved places alone: the one function the in-process split builds its receiver with.
#[tokio::test]
async fn the_seated_receiver_s_base_is_its_givers_image_under_its_own_catalog_id() {
    let split = split_to_node_b().await;
    let places = vec![prefixes(0x40, 0x60)];
    let id = rtdb_fold_persisted::catalog::shard_catalog_id(split.one.head().catalog().database_id(), split.receiver);
    let base = crate::multi::shard::topology::split_receiver_base(split.one.head(), id, places.clone()).unwrap();
    assert_eq!(base.catalog().database_id(), id, "the receiver's next root is written under its own id");
    assert_eq!(base.catalog().places(), Some(places.as_slice()));
    assert!(base.catalog().shard_roots().is_empty(), "a receiver lists no other shard's root");
}
