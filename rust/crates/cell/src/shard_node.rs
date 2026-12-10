//! The node's seated shards (SHARD-v2 R4): a node that placement seats for shard `S` of a database whose home runs elsewhere
//! runs `S`'s writer over `S`'s own Logkeeper database, reaching home through the peer front.
//!
//! Seating is level-triggered. Home's placement, written under the seat fence, is the durable truth, and [`NodeShards`] is
//! the one reconciler per node: each pass reads the placement of the databases the node may be seated for through
//! [`SeatSource`] and brings the writers it runs to what placement assigns it ([`rtdb_writer::shard::ShardNode::reconcile`]).
//! A pass runs on node start, on every interval, and at once on a [`nudge`](NodeShards::nudge), which a split, a merge or a
//! transfer sends the receiver's node; a nudge is an optimisation only, and one that is lost is made up by the next pass. A stop
//! on the old node of a transfer does not have to arrive: the new seat's takeover and home's epoch fence its writer.
//!
//! The node-level acts are the host's: [`NodeSeatedHost::start`] starts a writer ([`rtdb_writer::shard::start_seated`], over the
//! node's opener, its dial to home and its followed copy of home's head), and [`NodeSeatedHost::settle`] reports on every pass
//! each router witness a running writer still owes ([`crate::due_runner::node_executor::report_owed_shard_routers`], which reads
//! the erase ledger and the progress records, so a restart reports on its first pass and an erase fold is reported by the next).

use std::{collections::BTreeSet, sync::{Arc, Mutex}, time::Duration};

use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::{Db, Pool};
use rtdb_value::{coord::DatabaseId, error::Result};
use rtdb_writer::{DatabaseOpener, shard::{Assigned, HomeSide, HomeView, ReadTail, RunningShard, SeatedHost, ShardDatabases, ShardNode, StreamTail, assigned, start_seated}};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::database_handle::open_adapter_reader;
use crate::followers::Followers;

/// How long a node waits between two passes when nothing nudged it.
pub const PASS_EVERY: Duration = Duration::from_secs(5);

/// Where a node reads the placement of a database it may be seated for.
#[async_trait::async_trait]
pub trait SeatSource: Send + Sync {
    /// Home's placement of `database` as the node last followed it.
    async fn placement(&self, database: Uuid) -> Result<ShardPlacement>;
}

/// The one reconciler of the shards seated on a node.
pub struct NodeShards {
    node: String,
    shards: ShardNode,
    source: Arc<dyn SeatSource>,
    /// The databases this node may be seated for: where a pass looks. Entered by [`NodeShards::nudge`]; left once placement
    /// assigns the node nothing there and no writer of it runs.
    roll: Mutex<BTreeSet<Uuid>>,
    nudged: Notify,
}

impl NodeShards {
    pub fn new(node: String, host: Arc<dyn SeatedHost>, source: Arc<dyn SeatSource>) -> Arc<Self> {
        Arc::new(Self { shards: ShardNode::new(node.clone(), host), node, source, roll: Mutex::new(BTreeSet::new()), nudged: Notify::new() })
    }

    /// Asks for a pass over `database` now. Safe to lose: the next pass reads the same placement.
    pub fn nudge(&self, database: Uuid) {
        self.roll.lock().unwrap_or_else(|error| error.into_inner()).insert(database);
        self.nudged.notify_one();
    }

    /// One pass over every database on the roll: read its placement, reconcile the writers this node runs for it, and settle
    /// what they owe. A database whose placement cannot be read, or whose writers cannot start, stays on the roll for the next pass.
    pub async fn pass(&self) {
        let databases: Vec<Uuid> = self.roll.lock().unwrap_or_else(|error| error.into_inner()).iter().copied().collect();
        for database in databases {
            let placement = match self.source.placement(database).await {
                Ok(placement) => placement,
                Err(error) => {
                    tracing::debug!(code = %error.code, %database, "A seated shard's placement is not readable yet; the next pass asks again");
                    continue;
                }
            };
            if let Err(error) = self.shards.reconcile(database, &placement).await {
                tracing::warn!(code = %error.code, %database, "A seated shard did not reconcile; the next pass tries again");
                continue;
            }
            if assigned(&placement, &self.node).is_empty() && self.shards.running(database).await.is_empty() {
                self.roll.lock().unwrap_or_else(|error| error.into_inner()).remove(&database);
            }
        }
    }

    /// Passes until `cancellation`: on start, at every [`PASS_EVERY`], and on a nudge.
    pub async fn run(&self, monotonic: Arc<dyn rtdb_effects::Monotonic>, cancellation: CancellationToken) {
        loop {
            self.pass().await;
            tokio::select! {
                biased;
                () = cancellation.cancelled() => break,
                () = self.nudged.notified() => {}
                () = monotonic.sleep(PASS_EVERY) => {}
            }
        }
    }

    /// The shards this node runs for `database`, with the epoch each holds.
    pub async fn running(&self, database: Uuid) -> std::collections::BTreeMap<ShardId, u64> { self.shards.running(database).await }
}

/// The dial of a shard writer's node to the home of a database: re-resolved at each dial, since home moves.
pub trait HomeDial: Send + Sync {
    /// The home of `database` as `shard`'s writer reaches it, behind the resending that makes a lost call safe to repeat.
    fn home_of(&self, database: Uuid, shard: ShardId) -> Arc<dyn HomeSide>;
}

/// Home's followed head and its log, as a node that runs a shard of it reads them.
struct FollowedHome {
    handle: Arc<crate::database_handle::DatabaseHandle>,
    tail: Arc<dyn StreamTail>,
}

#[async_trait::async_trait]
impl HomeView for FollowedHome {
    async fn view(&self) -> Result<(HeadState, Arc<dyn StreamTail>)> {
        Ok((self.handle.current_head().await?.state().clone(), Arc::clone(&self.tail)))
    }
}

/// The node's followed copies of the databases it is seated for, which [`SeatSource`] and [`NodeSeatedHost`] read home's head
/// from.
pub struct SeatedFollowers {
    pool: Pool,
    logs: rtdb_log::PoolLog,
    opener: DatabaseOpener,
    followers: Followers,
}

impl SeatedFollowers {
    pub fn new(pool: Pool, logs: rtdb_log::PoolLog, opener: DatabaseOpener) -> Arc<Self> {
        Arc::new(Self { pool, logs, opener, followers: Followers::new(64) })
    }

    async fn followed(&self, database: Uuid) -> Result<Arc<crate::database_handle::DatabaseHandle>> {
        let db_id = DatabaseId::from_uuid(database);
        self.followers.follow(db_id, || open_adapter_reader(&self.pool, &self.logs, &self.opener, db_id)).await
    }
}

#[async_trait::async_trait]
impl SeatSource for SeatedFollowers {
    async fn placement(&self, database: Uuid) -> Result<ShardPlacement> {
        Ok(self.followed(database).await?.current_head().await?.shard_placement().clone())
    }
}

/// The node-level acts of a seated shard, over the node's opener (SHARD-v2 R4).
pub struct NodeSeatedHost {
    followers: Arc<SeatedFollowers>,
    dial: Arc<dyn HomeDial>,
}

impl NodeSeatedHost {
    pub fn new(followers: Arc<SeatedFollowers>, dial: Arc<dyn HomeDial>) -> Self { Self { followers, dial } }
}

#[async_trait::async_trait]
impl SeatedHost for NodeSeatedHost {
    async fn start(&self, database: Uuid, shard: ShardId, seat: Assigned) -> Result<RunningShard> {
        let opener = &self.followers.opener;
        let factory = opener.seated_factory(database).await?;
        let databases = opener.shard_databases(database, self.followers.logs.database(database)).await?;
        let tail: Arc<dyn StreamTail> = Arc::new(ReadTail(databases.reader(database).await?));
        let view = FollowedHome { handle: self.followers.followed(database).await?, tail };
        start_seated(&factory, self.dial.home_of(database, shard), databases as Arc<dyn ShardDatabases>, &view, shard, seat).await
    }

    async fn settle(&self, database: Uuid, _shard: ShardId, running: &RunningShard) -> Result<()> {
        let opener = self.followers.opener.clone();
        let own = running.database();
        running.handle().with_writer(move |writer| Box::pin(async move {
            crate::due_runner::node_executor::report_owed_shard_routers(&opener, writer, own, Db(database)).await
        })).await?
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_value::error::Anomaly;

    use super::*;

    /// A host that starts nothing: placement the tests hand out assigns this node no shard.
    struct Idle;

    #[async_trait::async_trait]
    impl SeatedHost for Idle {
        async fn start(&self, _database: Uuid, _shard: ShardId, _seat: Assigned) -> Result<RunningShard> {
            panic!("placement assigns this node no shard");
        }

        async fn settle(&self, _database: Uuid, _shard: ShardId, _running: &RunningShard) -> Result<()> { Ok(()) }
    }

    /// Placement as a test sets it: readable, or not yet.
    struct Source {
        readable: Mutex<bool>,
        reads: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl SeatSource for Source {
        async fn placement(&self, _database: Uuid) -> Result<ShardPlacement> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if *self.readable.lock().unwrap() {
                Ok(ShardPlacement::default())
            } else {
                Err(Anomaly::from_code(crate::errors::PEER_CACHE, "not followed yet".to_owned()))
            }
        }
    }

    fn node(readable: bool) -> (Arc<NodeShards>, Arc<Source>) {
        let source = Arc::new(Source { readable: Mutex::new(readable), reads: AtomicUsize::new(0) });
        (NodeShards::new("node-b".to_owned(), Arc::new(Idle), Arc::clone(&source) as Arc<dyn SeatSource>), source)
    }

    #[tokio::test]
    async fn a_pass_reads_only_the_databases_the_node_may_be_seated_for_and_n_equals_one_reads_none() {
        let (node, source) = node(true);
        node.pass().await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 0, "a node nobody nudged reads no placement: nothing is seated");
        node.nudge(Uuid::from_u128(1));
        node.pass().await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 1);
        node.pass().await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 1, "placement assigns the node nothing there: the database leaves the roll");
    }

    #[tokio::test]
    async fn a_placement_that_cannot_be_read_yet_stays_on_the_roll_and_a_lost_nudge_costs_one_pass() {
        let (node, source) = node(false);
        node.nudge(Uuid::from_u128(1));
        node.pass().await;
        node.pass().await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 2, "each pass asks again");
        *source.readable.lock().unwrap() = true;
        node.pass().await;
        node.pass().await;
        assert_eq!(source.reads.load(Ordering::SeqCst), 3, "once read, nothing is assigned and the roll is empty");
    }
}
