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

async fn split_to_node_b() -> Split {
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
    with_epochs(&mut one, &[(b"moved", 640), (b"kept", 90)]);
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
    async fn adopt(&self, writer: &mut ShardWriter, flush: Option<&dyn ShardFlush>) -> Result<Option<Bound>> {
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
    let adopted = split.adopt(&mut two, Some(&flush)).await.unwrap().expect("B adopts the Place it was seated by");
    assert!(adopted.through >= split.handoff.place);
    assert!(two.adopted(split.handoff.place));
    assert_eq!(two.applied_through(), Version(split.written), "the giver's tail through the Place is B's state (V8)");
    assert_eq!(*flush.seen.lock().unwrap(), vec![(vec![b"moved".to_vec()], false)], "the carries were published before the Adopted");
    assert_eq!(epoch_places(&two.head().meta), vec![b"moved".to_vec()], "only the moved place's epoch set came");
    assert_eq!(documents_at(&two.head().meta, b"moved"), documents_at(&split.one.head().meta, b"moved"));

    let mut restarted = split.writer_on_b().await;
    assert_eq!(split.adopt(&mut restarted, Some(&flush)).await.unwrap(), None, "a start over a database that holds the Adopted adopts nothing");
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
    assert!(split.adopt(&mut first, Some(&flush)).await.is_err(), "the flush was lost: the crash is before the Adopted");
    assert!(!first.adopted(split.handoff.place));
    assert_eq!(split.adopted_frames().await, 0, "nothing was appended");

    let mut second = split.writer_on_b().await;
    split.adopt(&mut second, Some(&flush)).await.unwrap().expect("the restarted node finishes the adoption");
    assert_eq!(second.applied_through(), Version(split.written));
    assert_eq!(split.adopted_frames().await, 1);

    let mut third = split.writer_on_b().await;
    assert_eq!(split.adopt(&mut third, Some(&flush)).await.unwrap(), None, "a third start double-applies nothing");
    assert_eq!(split.adopted_frames().await, 1, "exactly one Adopted in all");
}

/// A node host that adopts as `start_seated` does before it hands the writer to its task.
struct AdoptingHost {
    split: Arc<Split>,
    flush: Mutex<Option<Arc<super::topology::EpochFlush>>>,
}

#[async_trait::async_trait]
impl SeatedHost for AdoptingHost {
    async fn start(&self, _database: Uuid, _shard: ShardId, seat: Assigned) -> Result<RunningShard> {
        let mut writer = self.split.writer_on_b().await;
        let flush = self.flush.lock().unwrap().clone();
        self.split.adopt(&mut writer, flush.as_deref().map(|flush| flush as &dyn ShardFlush)).await?;
        Ok(RunningShard::spawn(writer, Arc::clone(&self.split.side), seat.database))
    }

    async fn settle(&self, _database: Uuid, _shard: ShardId, _running: &RunningShard) -> Result<()> { Ok(()) }
}

/// Until the `Adopted` is durable the node runs no writer of the shard, so a request for a moved place finds none and is
/// answered `Moved`, which a client retries; a handoff that carried something and has no flush to publish it with is refused
/// retryably (Busy), never adopted without its carries. Once the node can publish, its next pass adopts and serves.
#[tokio::test]
async fn a_moved_place_is_not_served_before_its_adopted_and_the_refusal_is_retryable() {
    use super::topology::EpochFlush;
    let split = Arc::new(split_to_node_b().await);
    let host = Arc::new(AdoptingHost { split: Arc::clone(&split), flush: Mutex::new(None) });
    let node = ShardNode::new("node-b".to_owned(), Arc::clone(&host) as Arc<dyn SeatedHost>);
    let placement = split.loopback.database.home.placement();

    let refused = node.reconcile(DB, &placement).await.unwrap_err();
    assert_eq!(refused.code, crate::multi::shard::errors::SHARD_ADOPTION_UNPUBLISHABLE, "no flush, carries to publish: refused");
    assert!(refused.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy)), "the refusal is retryable");
    assert!(node.handle(DB, split.receiver).await.is_none(), "no writer serves the moved place before its Adopted");
    assert_eq!(split.adopted_frames().await, 0);

    *host.flush.lock().unwrap() = Some(Arc::new(EpochFlush::new(split.handoff.place, false)));
    assert_eq!(node.reconcile(DB, &placement).await.unwrap().started, vec![split.receiver], "the next pass adopts and starts it");
    assert!(node.handle(DB, split.receiver).await.is_some());
    assert_eq!(split.adopted_frames().await, 1);
}
