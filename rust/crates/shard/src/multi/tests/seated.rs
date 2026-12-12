//! The seated side of a shard (SHARD-v2 R4): a node starts and stops the writers placement seats on it, by one level-triggered
//! reconciler, over the loopback seam of [`remote`](super::remote).

use std::sync::Mutex;

use uuid::Uuid;

use super::remote_topology::{HOME_DATABASE, Loopback};
use super::*;
use crate::{Assigned, RunningShard, SeatedHost, ShardNode, assigned, plan, prepare_own};

const DB: Uuid = Uuid::from_u128(0x5EA7);

/// A node's host over the loopback: it starts a shard's writer on the shard's database through the seam and records what it
/// started and settled; the first `refuse` starts fail.
struct Host {
    node: &'static str,
    loopback: Arc<Loopback>,
    started: Mutex<Vec<(ShardId, u64)>>,
    settled: Mutex<Vec<ShardId>>,
    refuse: Mutex<usize>,
}

impl Host {
    fn on(node: &'static str, loopback: &Arc<Loopback>) -> Arc<Self> {
        Arc::new(Self { node, loopback: Arc::clone(loopback), started: Mutex::new(Vec::new()), settled: Mutex::new(Vec::new()), refuse: Mutex::new(0) })
    }

    fn node(self: &Arc<Self>) -> ShardNode { ShardNode::new(self.node.to_owned(), Arc::clone(self) as Arc<dyn SeatedHost>) }

    fn started(&self) -> Vec<(ShardId, u64)> { self.started.lock().unwrap().clone() }
}

#[async_trait::async_trait]
impl SeatedHost for Host {
    async fn start(&self, _database: Uuid, shard: ShardId, seat: Assigned) -> Result<RunningShard> {
        {
            let mut refuse = self.refuse.lock().unwrap();
            if *refuse > 0 {
                *refuse -= 1;
                return Err(Anomaly::from_code(crate::errors::HOME_UNREACHABLE, "home did not answer".to_owned()));
            }
        }
        self.started.lock().unwrap().push((shard, seat.epoch));
        let side = self.loopback.side(&self.loopback.database.home);
        let port = self.loopback.node_of(shard.0, Arc::clone(&side)).await;
        let writer = ShardWriter::new(parts_on(&self.loopback.database, shard, seat.epoch, port as Arc<dyn ShardPort>))?;
        Ok(RunningShard::spawn(writer, side, seat.database))
    }

    async fn settle(&self, _database: Uuid, shard: ShardId, _running: &RunningShard) -> Result<()> {
        self.settled.lock().unwrap().push(shard);
        Ok(())
    }
}

use super::stage2b::parts_on;

/// One write to the shard's key `key` through the writer `node` runs.
async fn write(node: &ShardNode, shard: ShardId, key: &[u8]) -> Vec<Result<Receipt>> {
    node.handle(DB, shard).await.expect("the writer runs").transact(vec![delete(key, ONE)]).await.unwrap()
}

/// A database whose shard 1 owns the quarter from `0x40`, seated on `node` by the `Place` that gave it its ranges, with its
/// own database prepared and named by home.
async fn seated_on(loopback: &Loopback, node: &str) -> ShardId {
    let shard = ShardId(1);
    let home = &loopback.database.home;
    home.place_seated(vec![quarter(0x40)], shard, 1, node.to_owned()).await.unwrap();
    prepare_own(home, shard, &*loopback.shards(), HOME_DATABASE, 16).await.unwrap();
    shard
}

#[tokio::test]
async fn placement_assigns_a_node_exactly_the_shards_seated_on_it_and_n_equals_one_assigns_nothing() {
    let database = Database::new();
    let placement = database.home.placement();
    assert!(assigned(&placement, "node-a").is_empty(), "N = 1 has no placement: nothing is assigned and nothing runs");

    let looped = Loopback::new();
    let shard = ShardId(1);
    {
        let home = &looped.database.home;
        home.place(vec![quarter(0x40)], shard, 1).await.unwrap();
        prepare_own(home, shard, &*looped.shards(), HOME_DATABASE, 16).await.unwrap();
        assert!(assigned(&home.placement(), "node-a").is_empty(), "an unseated shard starts on no seated node: home seats it first");
        home.seat_unseated(shard, "node-a").await.unwrap();
        let placement = home.placement();
        assert_eq!(assigned(&placement, "node-a"), std::collections::BTreeMap::from([(shard, Assigned { epoch: 1, database: looped.database_of(1) })]));
        assert!(assigned(&placement, "node-b").is_empty(), "a node that is not the seat is assigned nothing");
    }
}

#[test]
fn a_plan_starts_what_is_assigned_and_not_running_and_stops_the_rest_and_restarts_a_changed_epoch() {
    let seat = |epoch| Assigned { epoch, database: uuid::Uuid::from_u128(0x9_0001) };
    let assigned_now = std::collections::BTreeMap::from([(ShardId(1), seat(2)), (ShardId(2), seat(1))]);
    let running = std::collections::BTreeMap::from([(ShardId(1), 1), (ShardId(3), 1)]);
    let plan = plan(&assigned_now, &running);
    assert_eq!(plan.stop, vec![ShardId(1), ShardId(3)], "a shard under another epoch and a shard no longer assigned stop");
    assert_eq!(plan.start, vec![(ShardId(1), seat(2)), (ShardId(2), seat(1))], "the changed epoch starts again with the new one");
    assert_eq!(crate::plan(&assigned_now, &std::collections::BTreeMap::from([(ShardId(1), 2), (ShardId(2), 1)])), Default::default(),
        "a node that runs what is assigned does nothing");
}

/// A split seats the receiver on node B: B starts the shard's writer from placement alone, and a write routed to it commits
/// in the shard's own database, reaching home only through the seam.
#[tokio::test]
async fn a_split_seats_a_receiver_on_node_b_which_starts_its_writer_and_commits_a_routed_write() {
    let loopback = Arc::new(Loopback::new());
    let shard = seated_on(&loopback, "node-b").await;
    let host = Host::on("node-b", &loopback);
    let node = host.node();
    let done = node.reconcile(DB, &loopback.database.home.placement()).await.unwrap();
    assert_eq!((done.started, done.stopped), (vec![shard], Vec::new()));
    assert_eq!(host.started(), vec![(shard, 1)]);
    assert_eq!(node.running(DB).await, std::collections::BTreeMap::from([(shard, 1)]));

    let answers = write(&node, shard, b"a").await;
    let written = version(&answers[0]);
    assert!(loopback.database.home.completeness(shard, Version(written)).await.unwrap(), "home sees the write complete through the seam");
    assert!(loopback.database.log.frames().iter().all(|(_, frame)| frame.coordinates.stream.ordinal() != 1), "the frame is in the shard's own database");
}

/// A pass is level-triggered: it needs no nudge, and repeating it changes nothing. A start that fails is left for the next
/// pass, which starts it. Every pass settles what each running writer owes.
#[tokio::test]
async fn the_reconciler_converges_after_a_lost_nudge_and_a_failed_start_and_settles_on_every_pass() {
    let loopback = Arc::new(Loopback::new());
    let shard = seated_on(&loopback, "node-b").await;
    let host = Host::on("node-b", &loopback);
    *host.refuse.lock().unwrap() = 1;
    let node = host.node();
    let placement = loopback.database.home.placement();
    assert!(node.reconcile(DB, &placement).await.is_err(), "home did not answer: the pass reports it");
    assert!(node.running(DB).await.is_empty());

    assert_eq!(node.reconcile(DB, &placement).await.unwrap().started, vec![shard], "the next pass, with no nudge, starts it");
    assert_eq!(node.reconcile(DB, &placement).await.unwrap(), Default::default(), "a pass over what runs starts and stops nothing");
    assert_eq!(host.started(), vec![(shard, 1)], "one start in all");
    assert_eq!(*host.settled.lock().unwrap(), vec![shard, shard], "the owed router witnesses are settled on each pass that finds the writer running");
}

/// A restart: a node that comes up with no memory of its writers starts them again from placement, taking the database over.
#[tokio::test]
async fn a_restarted_node_re_seats_its_shard_from_placement() {
    let loopback = Arc::new(Loopback::new());
    let shard = seated_on(&loopback, "node-b").await;
    let before = Host::on("node-b", &loopback);
    let first = before.node();
    let placement = loopback.database.home.placement();
    first.reconcile(DB, &placement).await.unwrap();
    let written = version(&write(&first, shard, b"a").await[0]);
    drop(first);

    let after = Host::on("node-b", &loopback);
    let second = after.node();
    assert_eq!(second.reconcile(DB, &placement).await.unwrap().started, vec![shard], "the restarted node seats the shard again");
    let next = version(&write(&second, shard, b"b").await[0]);
    assert!(next > written, "the shard resumes above what its database holds");
}

/// A seat transfer moves the shard from B to C. C's start takes the database over and home's epoch moves, so B's writer is
/// refused whether or not B ever hears of the transfer; once B reconciles it stops the shard.
#[tokio::test]
async fn a_seat_transfer_moves_the_writer_from_b_to_c_and_fences_b_even_if_it_never_receives_a_stop() {
    let loopback = Arc::new(Loopback::new());
    let shard = seated_on(&loopback, "node-b").await;
    let on_b = Host::on("node-b", &loopback);
    let b = on_b.node();
    b.reconcile(DB, &loopback.database.home.placement()).await.unwrap();
    version(&write(&b, shard, b"a").await[0]);

    let home = &loopback.database.home;
    let database = home.placement().stream_of(shard).unwrap().database();
    crate::fail_over_remote(home, &*loopback.shards(), database, shard, 1, &["node-c".to_owned()], "node-b", None).await.unwrap();
    let moved = loopback.database.home.placement();
    assert_eq!((moved.seat_of(shard), moved.epoch(shard)), (Some("node-c"), Some(2)));
    let on_c = Host::on("node-c", &loopback);
    let c = on_c.node();
    assert_eq!(c.reconcile(DB, &moved).await.unwrap().started, vec![shard], "C starts the shard under the new epoch");
    assert_eq!(on_c.started(), vec![(shard, 2)]);

    let refused = write(&b, shard, b"b").await;
    assert!(refused[0].is_err(), "B was never told to stop and is fenced all the same");
    let kept = version(&write(&c, shard, b"c").await[0]);
    assert!(loopback.database.home.completeness(shard, Version(kept)).await.unwrap(), "C's write commits");

    assert_eq!(b.reconcile(DB, &moved).await.unwrap().stopped, vec![shard], "B's next pass stops the shard it no longer holds");
    assert!(b.running(DB).await.is_empty());
}
