//! The evidence that lets the awake timer seat over a writer that is neither live nor settled absent.

use logkeeper_contract::Refusal;
use rtdb_cell_membership::membership::HotWriter;
use rtdb_log::{QuorumFenced, log_error};
use rtdb_store::register::Db;
use rtdb_value::error::Result;

use crate::lifecycle::acts::Handed;

/// A keeper-confirmed fence of the segment in one checked Hot revision. Only [`certified_predecessor`] makes one.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ConfirmedSegmentFence {
    database: Db,
    predecessor: Handed,
}

impl ConfirmedSegmentFence {
    /// The database, and the exact revision that a handoff may seal over.
    pub(super) fn into_handoff(self) -> (Db, Handed) { (self.database, self.predecessor) }
}

/// The exact `Hot` revision `subject` names, recoverable once a read-only quorum-fence round of its own segment
/// certified, and verified again where it was read, that no position above its fenced end ever commits. An unknown
/// round is neither "the writer is live" nor a fence, so it recovers nothing and the due retries. A certificate for
/// another segment contradicts the checked head: it is `Corrupted`, never a basis.
pub(super) fn certified_predecessor(db: Db, subject: &HotWriter, fenced: QuorumFenced) -> Result<Option<ConfirmedSegmentFence>> {
    match fenced {
        QuorumFenced::Certified { segment, end, chain } if segment == subject.segment() => {
            tracing::info!(
                %db, version = subject.version(), segment = %segment.0, end = end.0, chain = ?chain,
                "A quorum of the unresolved writer's segment is fenced; recovering its exact Hot predecessor",
            );
            Ok(Some(ConfirmedSegmentFence {
                database: db,
                predecessor: Handed { version: subject.version(), last_writer: subject.writer() },
            }))
        }
        QuorumFenced::Certified { .. } => Err(log_error(Refusal::Corrupted)),
        QuorumFenced::Unknown => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_contract::{Lsn, SegmentId};

    use super::*;

    fn unresolved_writer(segment: u128) -> (Db, HotWriter) {
        let db = logkeeper_contract::DbRef {
            cell: logkeeper_contract::CellId::new("c1").unwrap(),
            pool: logkeeper_contract::PoolId::new(
                logkeeper_contract::DomainId::new("d1").unwrap(), logkeeper_contract::PoolName::new("p1").unwrap(),
            ),
            db: logkeeper_contract::DbId(101),
        };
        let subject = HotWriter::named(
            db, 6, SegmentId(segment), [4; 32], rtdb_store::register::NodeId::new("unresolved-writer"),
        );
        (Db(uuid::Uuid::from_u128(101)), subject)
    }

    #[test]
    fn a_not_live_writer_under_a_certified_quorum_fence_is_seated_over_its_exact_revision() {
        let (db, subject) = unresolved_writer(9);
        let certified = QuorumFenced::Certified { segment: SegmentId(9), end: Lsn(12), chain: [5; 32] };
        let Some(recovered) = certified_predecessor(db, &subject, certified).unwrap() else { panic!("a certified fence seats") };
        assert_eq!(recovered.into_handoff(), (db, Handed { version: 6, last_writer: [4; 32] }));
    }

    #[test]
    fn a_not_live_writer_under_an_unknown_quorum_fence_leaves_the_awake_due_to_retry() {
        let (db, subject) = unresolved_writer(9);
        assert_eq!(certified_predecessor(db, &subject, QuorumFenced::Unknown).unwrap(), None);
    }

    #[test]
    fn a_certificate_for_another_segment_is_corrupted_never_a_basis() {
        let (db, subject) = unresolved_writer(9);
        let foreign = QuorumFenced::Certified { segment: SegmentId(10), end: Lsn(12), chain: [5; 32] };
        let error = certified_predecessor(db, &subject, foreign).unwrap_err();
        assert_eq!(error, log_error(Refusal::Corrupted));
    }
}
