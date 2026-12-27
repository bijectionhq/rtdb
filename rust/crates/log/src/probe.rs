//! A node's probe log: the empty Logkeeper database by which a node shows that its pool's keepers take a new segment.
//!
//! A roll fences the segment before it places the next one, so a roll that fails leaves its log without a writer. No node
//! may probe with the log that it serves from. A [`ProbeLog`] therefore computes its own database and takes none from its
//! caller. The register takes no segment for it that could hold a record ([`crate::scoped_head`]).
//!
//! [`NodeProbe`] rolls it for the other nodes of the pool, at most once a minute ([`pace`]). A roll that fails changes
//! nothing but the probe log and what this object remembers, so the node serves on.

#[path = "probe_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod probe_step;

use std::sync::Arc;
use std::time::Duration;

use logkeeper_effects::Monotonic;
use logkeeper_contract::{Birth, Digest32, HeadReads, Heads, Lsn, Next, NodeId, SealEnvelope, SegmentId};
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId}};
use rtdb_effects::HeldSince;
use rtdb_value::error::{Anomaly, Result};

use crate::log_address;
use crate::node_heads::NodeHeads;
use crate::served::Revocations;
use pace::{LastRoll, Reply, reply};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pace;

/// How long a roll may take. Longer counts as a failed one.
const ROLL_WITHIN: Duration = Duration::from_secs(20);

/// Its hash domain. Neither this nor the served log's is a prefix of the other, so the two IDs of a node differ.
const DOMAIN: &[u8] = b"rtdb/probe-log\0";

/// The digest that the birth of a probe log states. No root is behind it.
const PROBE_ROOT: Digest32 = *b"rtdb/probe-log has no state root";

/// The probe log of the node named `node`. Its ID is the first 16 bytes of `SHA-256(DOMAIN ‖ cell ‖ "\0" ‖ node)`.
pub(crate) fn node_probe_log(cell: CellName, pool: PoolId, node: NodeId) -> DbRef {
    crate::served::node_log(DOMAIN, cell, pool, node)
}

/// Passive Object: the probe log of one node. It keeps no writer between two rolls.
pub struct ProbeLog {
    heads: Arc<NodeHeads>,
    reads: Arc<dyn HeadReads>,
}

impl ProbeLog {
    /// The probe log of the node of `heads`. The same handle places the segments of the node's served log, so both ask
    /// keepers in the same zones.
    pub fn of(heads: Arc<NodeHeads>, reads: Arc<dyn HeadReads>) -> Self { Self { heads, reads } }

    /// Places one new empty segment on the pool's keepers, and answers its ID once a quorum of them created it and the head
    /// names it. The log is born on first use. An error says that the keepers, the key home or the register did not do their
    /// part this time.
    pub async fn roll(&self) -> Result<SegmentId> {
        let db = self.heads.probe();
        let log = log_address::log_ref(db);
        let head = match self.reads.head(&log).await.map_err(crate::log_error)? {
            Some(head) => head,
            None => match self.heads.birth(&log, Birth::empty(log_address::log_id(db.db), PROBE_ROOT)).await {
                Ok(head) => head,
                // Another roll can have won the birth, or this one landed without an answer.
                Err(error) => probe_step::after_birth(self.reads.head(&log).await.map_err(crate::log_error)?, error)
                    .map_err(crate::write_error)?,
            },
        };
        let empty = Next::Open { checkpoint: None, last_allowed: probe_step::empty_end().map(Lsn) };
        let sealed = self.heads.seal(SealEnvelope::new(&log, head.version, empty)).await.map_err(crate::write_error)?;
        let (installed, writer) = sealed.into_parts();
        let named = installed.value.segment().map(|segment| segment.id.0);
        let written = writer.as_ref().map(|owner| owner.segment().id.0);
        probe_step::installed(named, written).map(SegmentId)
            .ok_or_else(|| no_word("The probe log's new segment has no writer"))
    }
}

/// The last roll, and whether it is known that its segment was taken.
type Rolled = (HeldSince, bool);

/// Monitor Object: what this node answers when another one of its pool asks whether the keepers take a new segment.
pub struct NodeProbe {
    log: ProbeLog,
    served: Arc<Revocations>,
    clock: Arc<dyn Monotonic>,
    last: parking_lot::Mutex<Option<Rolled>>,
    turn: tokio::sync::Mutex<()>,
}

impl NodeProbe {
    /// `served` is the node's own served log. The probe only looks whether it works.
    pub fn new(log: ProbeLog, served: Arc<Revocations>, clock: Arc<dyn Monotonic>) -> Self {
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
    Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, why)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_has_two_logs_and_another_node_has_two_others() {
        let at = || crate::memory::named("cell", "p1");
        let logs = |node| {
            [node_probe_log(at().cell, at().pool, node), crate::served::node_served_log(at().cell, at().pool, node)]
        };
        let ids: std::collections::BTreeSet<_> =
            [NodeId(1), NodeId(2)].into_iter().flat_map(logs).map(|log| log.db).collect();
        assert_eq!(ids.len(), 4);
    }
}
