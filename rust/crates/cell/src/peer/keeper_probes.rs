//! What another node of the pool says about the keepers, for a node whose served log is broken.
//!
//! The node can't tell from its own log whether its segment lost its keepers or the keepers take nothing at all. Another
//! node can: it places an empty segment of its own ([`rtdb_log::probe`]) and says how long ago it began to.

#[path = "keeper_probes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keeper_probes_step;

use std::time::Duration;

use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
use rtdb_cell_records::records::ControlRecords;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::Result;

use super::{Answer, Dialer, Request};
use keeper_probes_step::Selection;

/// How long one node may take: longer than its roll of the probe log takes at most.
pub const ASK_WITHIN: Duration = Duration::from_secs(30);

/// What the asked node said.
pub enum Word {
    /// The keepers took a segment. Its roll began this long before the answer.
    Took(Duration),
    /// It refused, did not answer, or said something else.
    None,
    /// The pool has no such node.
    Nobody,
}

/// Passive Object: asks the other nodes of `node`'s pool.
pub struct KeeperProbes {
    dialer: Dialer,
    records: ControlRecords,
    cell: Cell,
    pool: Pool,
    node: NodeId,
}

impl KeeperProbes {
    /// `dialer` waits for [`ASK_WITHIN`].
    pub fn new(dialer: Dialer, records: ControlRecords, cell: Cell, pool: Pool, node: NodeId) -> Self {
        Self { dialer, records, cell, pool, node }
    }

    /// Asks the `nth` other node, in the order that this node's ID ranks them.
    pub async fn ask(&self, nth: u8) -> Word {
        self.answer(nth).await.unwrap_or_else(|error| {
            tracing::warn!(nth, code = %error.code.name, "Another node of the pool did not say that the keepers take a segment");
            Word::None
        })
    }

    async fn answer(&self, nth: u8) -> Result<Word> {
        let now = rtdb_cell_records::timing::wall_millis(self.dialer.wall());
        let Some(view) = Membership::published(&self.records, &self.pool).await? else { return Ok(Word::Nobody) };
        let others = view.writer_peers(&self.cell, &self.pool, self.node.as_str(), now, None);
        let mut remaining = nth;
        let Some(node) = others.into_iter().find(|peer| {
            match keeper_probes_step::select_peer(remaining, peer.node() == &self.node) {
                Selection::Ask => true,
                Selection::Skip(next) => {
                    remaining = next;
                    false
                }
            }
        }) else {
            return Ok(Word::Nobody);
        };
        self.probe(&node).await
    }

    async fn probe(&self, node: &rtdb_cell_membership::membership::WriterPeer) -> Result<Word> {
        let budget = DispatchBudget::within(self.dialer.monotonic(), ASK_WITHIN);
        match self.dialer.request_writer_peer(node, &Request::ProbeKeepers, &budget).await? {
            Answer::KeepersTook { age_millis } => {
                let (seconds, nanos) = keeper_probes_step::age(age_millis);
                Ok(Word::Took(Duration::new(seconds, nanos)))
            }
            Answer::Refused(error) => Err(error),
            Answer::Verdict(_) | Answer::KeysProved(_) | Answer::Done | Answer::Acted(_)
            | Answer::GrantRootRotated(_) | Answer::Read(_) | Answer::RoutesAppended(_)
            | Answer::FenceRecovery(_) | Answer::PartnerRecovery(_) | Answer::RecoveryImageShipped(_)
            | Answer::Maintenance { .. } | Answer::ScopeJob(_) | Answer::ReceiptBirth(_)
            | Answer::ReceiptBirthsReclaimed { .. } | Answer::PoolKek(_)
            | Answer::RefusedUnrecorded(_) => Ok(Word::None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Duration, Selection, keeper_probes_step};

    #[test]
    fn only_other_writers_advance_the_rank() {
        let mut rank = u8::MAX;
        for _ in 0..u8::MAX {
            assert!(matches!(keeper_probes_step::select_peer(rank, true), Selection::Skip(n) if n == rank));
            let Selection::Skip(next) = keeper_probes_step::select_peer(rank, false) else { panic!() };
            rank = next;
        }
        assert!(matches!(keeper_probes_step::select_peer(rank, false), Selection::Ask));
    }

    #[test]
    fn keeper_age_retains_the_full_millisecond_range() {
        for millis in [0, 1, 999, 1000, 1001, u64::MAX] {
            let (seconds, nanos) = keeper_probes_step::age(millis);
            assert_eq!(Duration::new(seconds, nanos), Duration::from_millis(millis));
        }
    }
}
