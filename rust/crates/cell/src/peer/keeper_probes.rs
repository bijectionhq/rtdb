//! What another node of the pool says about the keepers, for a node whose served log is broken.
//!
//! The node can't tell from its own log whether its segment lost its keepers or the keepers take nothing at all. Another
//! node can: it places an empty segment of its own ([`rtdb_log::probe`]) and says how long ago it began to.

use std::time::Duration;

use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
use rtdb_cell_records::records::ControlRecords;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::Result;

use super::{Answer, Dialer, Request};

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
        let Some(node) = others.into_iter().filter(|peer| peer.node() != &self.node).nth(usize::from(nth)) else {
            return Ok(Word::Nobody);
        };
        let budget = DispatchBudget::within(self.dialer.monotonic(), ASK_WITHIN);
        match self.dialer.request_writer_peer(&node, &Request::ProbeKeepers, &budget).await? {
            Answer::KeepersTook { age_millis } => Ok(Word::Took(Duration::from_millis(age_millis))),
            Answer::Refused(error) => Err(error),
            _ => Ok(Word::None),
        }
    }
}
