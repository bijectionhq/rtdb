//! A node's probe log: the empty Logkeeper database by which a node shows that its pool's keepers take a new segment.
//!
//! A roll fences the segment before it places the next one, so a roll that fails leaves its log without a writer. No node
//! may probe with the log that it serves from. A [`ProbeLog`] therefore computes its own database and takes none from its
//! caller. The register takes no segment for it that could hold a record ([`crate::scoped_head`]).

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{Birth, CellId, DbRef, HeadReads, Heads, Lsn, Next, NodeId, PoolId, SealEnvelope, SegmentId};
use rtdb_value::error::{Anomaly, Result};

/// Its hash domain. Neither this nor the served log's is a prefix of the other, so the two IDs of a node differ.
const DOMAIN: &[u8] = b"rtdb/probe-log\0";

/// The bytes that the birth of a probe log names. Nobody reads them.
const PROBE_ROOT: &[u8] = b"probe";

/// The probe log of the node named `node`. Its ID is the first 16 bytes of `SHA-256(DOMAIN ‖ cell ‖ "\0" ‖ node)`.
pub(crate) fn node_probe_log(cell: CellId, pool: PoolId, node: NodeId) -> DbRef {
    crate::served::node_log(DOMAIN, cell, pool, node)
}

/// Passive Object: the probe log of one node. It keeps no writer between two rolls.
pub struct ProbeLog {
    heads: Arc<dyn Heads>,
    reads: Arc<dyn HeadReads>,
    db: DbRef,
}

impl ProbeLog {
    /// The probe log of `node`. `heads` places its segments as it places those of the node's served log, so both ask keepers
    /// in the same zones.
    pub fn of(heads: Arc<dyn Heads>, reads: Arc<dyn HeadReads>, cell: CellId, pool: PoolId, node: NodeId) -> Self {
        Self { heads, reads, db: node_probe_log(cell, pool, node) }
    }

    /// Places one new empty segment on the pool's keepers, and answers its ID once a quorum of them created it and the head
    /// names it. The log is born on first use. An error says that the keepers, the key home or the register did not do their
    /// part this time.
    pub async fn roll(&self) -> Result<SegmentId> {
        let head = match self.reads.head(&self.db).await.map_err(crate::log_error)? {
            Some(head) => head,
            None => match self.heads.birth(&self.db, Birth::empty(self.db.db, Bytes::from_static(PROBE_ROOT))).await {
                Ok(head) => head,
                // Another roll can have won the birth, or this one landed without an answer.
                Err(error) => self.reads.head(&self.db).await.map_err(crate::log_error)?
                    .ok_or_else(|| crate::write_error(error))?,
            },
        };
        let empty = Next::Hot { checkpoint: None, last_allowed: Some(Lsn(0)) };
        let sealed = self.heads.seal(SealEnvelope::new(&self.db, head.version, empty)).await.map_err(crate::write_error)?;
        let (installed, writer) = sealed.into_parts();
        let named = installed.value.segment().map(|segment| segment.id);
        match writer {
            Some(writer) if named == Some(writer.segment().id) => Ok(writer.segment().id),
            _ => Err(Anomaly::from_code(crate::errors::LOG_UNAVAILABLE, "The probe log's new segment has no writer")),
        }
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::DomainId;

    use super::*;

    #[test]
    fn a_node_has_two_logs_and_another_node_has_two_others() {
        let cell = || CellId::new("cell").unwrap();
        let pool = || logkeeper_testkit::pool_in(DomainId::new("d1").unwrap(), "p1");
        let logs = |node| [node_probe_log(cell(), pool(), node), crate::served::node_served_log(cell(), pool(), node)];
        let ids: std::collections::BTreeSet<_> =
            [NodeId(1), NodeId(2)].into_iter().flat_map(logs).map(|log| log.db.0).collect();
        assert_eq!(ids.len(), 4);
    }
}
