//! The liveness trigger of seat failover (SHARD-v2 §4 X9, §7): home's writer drives, from inside its shard runtime
//! ([`Sharded`](crate::Sharded)), the two rounds that fail over a seat nobody else will.
//!
//! - **A silent participant or coordinator** ([`fail_over_stalled`]): a shard an open cross-shard transaction has waited
//!   on past `slot_window_max` plus one detection interval is failed over, so its successor writes its `Xact` or copy
//!   (X6) and the X9 floor, every trim and R1's `collected_before` advance.
//! - **A shard that never registers** ([`complete_registration`]): after a home failover, a shard that has not
//!   registered the new home's epoch within one detection interval is failed over, and grants resume.
//!
//! Both go through the one failover, [`fail_over_remote`](crate::fail_over_remote): the `SeatHint` intent is recorded
//! before the reseat, the head CAS and home's fence are keyed by the seat epoch, and the node's reconciler
//! ([`ShardNode`](crate::multi::remote::seated::ShardNode)) starts the successor from placement. The successor is the live data-plane node
//! of the pool's membership ([`SeatCandidates`]) that rendezvous ranks first for the database, the shard and the new seat
//! epoch ([`successor_node`](crate::successor_node)), so drivers that read the same view choose the same node; with no
//! candidate the round fails nothing over. The timer here only decides *when to
//! look*. A decision it triggers is fenced by the seat epoch and placement, and no round reads a clock to decide
//! anything, so a round that runs late or twice changes nothing (the failover is keyed by epoch).
//!
//! The runtime that owns the driver exists only above one shard (`WriterCore::start_shards` refuses N = 1), so a database
//! of one shard has no timer. A shard this process runs itself is not driven here: only a shard placement seats on another
//! node is, the one whose successor the reconciler can start.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::error::Result;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use crate::multi::home::Home;
use crate::multi::own::own_log::ShardDatabases;
use crate::owner::reads::fresh::READ_PATIENCE;
use crate::multi::remote::topology::{Seat, complete_registration, fail_over_stalled};
use crate::multi::remote::seat_candidates::SeatCandidates;
use crate::multi::remote::seat_intents::{SeatIntents, Seating};
use crate::multi::topology::FailedOver;
use rtdb_format::log_record::shard::SLOT_WINDOW_MAX;

/// One detection interval (SHARD-v2 §4, §7): the period of the driver, and how long a shard may stay unregistered.
pub const DETECTION_INTERVAL: Duration = READ_PATIENCE;

/// The periods the driver runs on. Production uses [`Intervals::default`]; a test shortens both.
#[derive(Clone, Copy, Debug)]
pub struct Intervals {
    pub slot_window_max: Duration,
    pub detection: Duration,
}

impl Default for Intervals {
    fn default() -> Self { Self { slot_window_max: SLOT_WINDOW_MAX, detection: DETECTION_INTERVAL } }
}

/// Where the driver reads the seats it may fail over: from placement, at each round.
pub type SeatSource = Box<dyn Fn(&ShardPlacement) -> BTreeMap<ShardId, Seat> + Send + Sync>;

/// Every shard of `placement` with places whose stream lives in a database of its own and whose seat is a node other than
/// `node`: the shards whose writer this process does not run, and whose successor a node's reconciler starts.
pub(crate) fn seated_elsewhere(placement: &ShardPlacement, node: &str) -> BTreeMap<ShardId, Seat> {
    placement.shards()
        .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty())
        .filter_map(|shard| {
            let seat = placement.seat_of(shard).filter(|seat| *seat != node)?;
            let database = placement.stream_of(shard)?.database();
            Some((shard, Seat { database, node: seat.to_owned() }))
        })
        .collect()
}

/// What the driver runs over: home, the shards' databases and the node's seat journal.
#[derive(Clone)]
pub(crate) struct FailoverDriver {
    pub home: Arc<Home>,
    pub databases: Arc<dyn ShardDatabases>,
    pub seat_intents: Option<Arc<dyn SeatIntents>>,
    /// Where a successor is chosen from (SHARD-v2 §7): the pool's live data-plane nodes, read at each round.
    pub candidates: Arc<dyn SeatCandidates>,
    pub database: Uuid,
    pub node: String,
    pub intervals: Intervals,
    pub seats: Arc<SeatSource>,
}

impl FailoverDriver {
    /// The driver of a node's runtime: it fails over the shards placement seats on other nodes.
    pub(crate) fn of_node(
        home: Arc<Home>, databases: Arc<dyn ShardDatabases>, seat_intents: Option<Arc<dyn SeatIntents>>, candidates: Arc<dyn SeatCandidates>,
        database: Uuid, node: String,
    ) -> Self {
        let own = node.clone();
        let seats: SeatSource = Box::new(move |placement| seated_elsewhere(placement, &own));
        Self { home, databases, seat_intents, candidates, database, node, intervals: Intervals::default(), seats: Arc::new(seats) }
    }

    /// One round: the registration round, then the stalled round. A refusal is the round's alone; the next one asks again.
    pub(crate) async fn round(&self) -> Result<Vec<FailedOver>> {
        let placement = self.home.placement();
        let seats = (self.seats)(&placement);
        if seats.is_empty() {
            return Ok(Vec::new());
        }
        // The successor is chosen from the pool's live data-plane nodes (SHARD-v2 §7). With none, nothing fails over and the
        // next round asks again.
        let nodes = self.candidates.live();
        if nodes.is_empty() {
            return Ok(Vec::new());
        }
        let seating = self.seat_intents.as_deref().map(|intents| Seating { intents, database: self.database, pool: None });
        let mut failed = Vec::new();
        if !self.home.unregistered().is_empty() {
            failed.extend(complete_registration(&self.home, &*self.databases, self.intervals.detection, &nodes, &seats, seating).await?);
        }
        // A shard silent past `slot_window_max` (the coordinator has stopped waiting for it, X8) plus one detection interval.
        let window = self.intervals.slot_window_max + self.intervals.detection;
        failed.extend(fail_over_stalled(&self.home, &*self.databases, window, &nodes, &seats, seating).await?);
        Ok(failed)
    }

    /// Runs a round every detection interval until the handle drops. The first round is at once: a home that just failed
    /// over awaits its shards' registration from the start.
    pub(crate) fn spawn(self) -> AbortOnDropHandle<()> {
        AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                if let Err(error) = self.round().await {
                    tracing::warn!(code = %error.code.name, "A seat failover round did not finish; the next round asks again");
                }
                tokio::time::sleep(self.intervals.detection).await;
            }
        }))
    }
}
