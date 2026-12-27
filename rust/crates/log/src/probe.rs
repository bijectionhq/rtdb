//! Placement of empty segments under the node’s distinct probe identity.

#[path = "probe_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod probe_step;

use logkeeper_contract::{Birth, Digest32, HeadReads, Heads, Lsn, Next, NodeId, SealEnvelope, SegmentId};
use rtdb_domain::{names::CellName, placement::{DbRef, PoolId}};
use rtdb_value::error::{Anomaly, Result};

use crate::log_address;
use crate::node_heads::NodeHeads;

/// Its hash domain. Neither this nor the served log's is a prefix of the other, so the two IDs of a node differ.
const DOMAIN: &[u8] = b"rtdb/probe-log\0";

/// The digest that the birth of a probe log states. No root is behind it.
const PROBE_ROOT: Digest32 = *b"rtdb/probe-log has no state root";

/// The probe log of the node named `node`. Its ID is the first 16 bytes of `SHA-256(DOMAIN ‖ cell ‖ "\0" ‖ node)`.
pub(crate) fn node_probe_log(cell: CellName, pool: PoolId, node: NodeId) -> DbRef {
    crate::served::node_log(DOMAIN, cell, pool, node)
}

impl NodeHeads {
    /// Places one new empty segment on the pool's keepers, and answers its ID once a quorum of them created it and the head
    /// names it. The log is born on first use. An error says that the keepers, the key home or the register did not do their
    /// part this time.
    pub async fn roll_probe(&self, reads: &dyn HeadReads) -> Result<SegmentId> {
        let db = self.probe();
        let log = log_address::log_ref(db);
        let head = match reads.head(&log).await.map_err(crate::log_error)? {
            Some(head) => head,
            None => match self.birth(&log, Birth::empty(log_address::log_id(db.db), PROBE_ROOT)).await {
                Ok(head) => head,
                // Another roll can have won the birth, or this one landed without an answer.
                Err(error) => probe_step::after_birth(reads.head(&log).await.map_err(crate::log_error)?, error)
                    .map_err(crate::write_error)?,
            },
        };
        let empty = Next::Open { checkpoint: None, last_allowed: probe_step::empty_end().map(Lsn) };
        let sealed = self.seal(SealEnvelope::new(&log, head.version, empty)).await.map_err(crate::write_error)?;
        let (installed, writer) = sealed.into_parts();
        let named = installed.value.segment().map(|segment| segment.id.0);
        let written = writer.as_ref().map(|owner| owner.segment().id.0);
        probe_step::installed(named, written).map(SegmentId)
            .ok_or_else(|| no_word("The probe log's new segment has no writer"))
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
