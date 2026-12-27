//! A node's probe log: the empty Logkeeper database by which a node shows that its pool's keepers take a new segment.
//!
//! A roll fences the segment before it places the next one, so a roll that fails leaves its log without a writer. No node
//! may probe with the log that it serves from. A [`ProbeLog`] therefore computes its own database and takes none from its
//! caller. The register takes no segment for it that could hold a record (the scoped head register).
//!
//! [`NodeProbe`] rolls it for the other nodes of the pool, at most once a minute ([`pace`]). A roll that fails changes
//! nothing but the probe log and what this object remembers, so the node serves on.

use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::{HeadReads, SegmentId};
use logkeeper_effects::Monotonic;
use rtdb_effects::HeldSince;
use rtdb_log::node_heads::NodeHeads;
use rtdb_log::probe::probe_step;
use rtdb_log::served::LogDomain;
use rtdb_served::served::Revocations;
use rtdb_value::error::{Anomaly, Result};
use pace::{LastRoll, Reply, reply};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pace;

/// How long a roll may take. Longer counts as a failed one.
const ROLL_WITHIN: Duration = Duration::from_secs(20);

/// Passive Object: the probe log of one node. It keeps no writer between two rolls.
pub struct ProbeLog {
    heads: Arc<NodeHeads>,
    reads: Arc<dyn HeadReads>,
}

impl ProbeLog {
    /// The probe log of the node of `heads`. The same handle places the segments of the node's served log, so both ask
    /// keepers in the same zones.
    pub fn of(heads: Arc<NodeHeads>, reads: Arc<dyn HeadReads>) -> Self { Self { heads, reads } }

    pub async fn roll(&self) -> Result<SegmentId> {
        self.heads.roll_probe(self.reads.as_ref()).await
    }
}

/// The last roll, and whether it is known that its segment was taken.
type Rolled = (HeldSince, bool);

/// Monitor Object: what this node answers when another one of its pool asks whether the keepers take a new segment.
pub struct NodeProbe {
    log: ProbeLog,
    served: Arc<Revocations<LogDomain>>,
    clock: Arc<dyn Monotonic>,
    last: parking_lot::Mutex<Option<Rolled>>,
    turn: tokio::sync::Mutex<()>,
}

impl NodeProbe {
    /// `served` is the node's own served log. The probe only looks whether it works.
    pub fn new(log: ProbeLog, served: Arc<Revocations<LogDomain>>, clock: Arc<dyn Monotonic>) -> Self {
        Self { log, served, clock, last: parking_lot::Mutex::default(), turn: tokio::sync::Mutex::new(()) }
    }

    /// How long ago the roll began that shows that the keepers take a new segment. An error is no such word: the roll
    /// failed, or this node's own served log doesn't work.
    pub async fn ask(&self) -> Result<Duration> {
        // One question at a time rolls, and those that waited get its answer.
        let _turn = self.turn.lock().await;
        let last = *self.last.lock();
        let seen = last.map(|(began, took)| LastRoll {
            age: probe_step::millis(began.elapsed(self.clock.as_ref()).as_millis()), took,
        });
        match reply(self.served.works(), seen) {
            Reply::Refuse => return Err(no_word("The asked node's own served log does not work")),
            Reply::Repeat { took } => return probe_step::repeat(took, last)
                .map(|(began, _)| began.elapsed(self.clock.as_ref()))
                .ok_or_else(|| no_word("The last probe of the keepers failed")),
            Reply::Roll => {}
        }
        let began = HeldSince::now(self.clock.as_ref());
        // Noted before the roll, so one whose question is cut off counts as failed and is not tried again at once.
        *self.last.lock() = Some(probe_step::started(began));
        let rolled = match logkeeper_effects::within(self.clock.as_ref(), ROLL_WITHIN, self.log.roll()).await {
            Some(rolled) => rolled,
            None => Err(no_word("The probe of the keepers took too long")),
        };
        if let Err(error) = rolled {
            tracing::warn!(code = %error.code.name, "The keepers did not take a segment of this node's probe log");
            return Err(error);
        }
        *self.last.lock() = Some(probe_step::confirmed(began));
        Ok(began.elapsed(self.clock.as_ref()))
    }
}

fn no_word(why: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, why)
}


/// What the asked node said.
pub enum Word {
    /// The keepers took a segment. Its roll began this long before the answer.
    Took(Duration),
    /// It refused, did not answer, or said something else.
    None,
    /// The pool has no such node.
    Nobody,
}

/// Ask one of the pool's other writers whether its keepers accepted a segment.
#[async_trait::async_trait]
pub trait PeerProbes: Send + Sync {
    async fn ask(&self, nth: u8) -> Word;
}
