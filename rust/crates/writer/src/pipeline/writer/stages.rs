//! The writer queue pairs each staged decision with its waiting caller.
//! Log confirmation binds that prefix to the interval released for Apply.

pub(super) mod binding;
pub(super) mod publish_order;
pub(super) mod queue;
pub(super) mod reply;
pub(super) mod sparse;

use super::*;
use crate::pipeline::cut_evidence::{FullEvidence, RolledEvidence, packs_due};
#[cfg(verus_keep_ghost)]
use crate::pipeline::cut_evidence::obligations;

/// Log quorum confirmation -> Apply handoff: one quorum-acknowledged batch bound to its writer
/// epoch and waiting callers. The accepted frames own the only copy of the confirmed interval.
pub(super) struct LoggedGroup {
    writer_epoch: AppendAuthority,
    accepted: super::append::Accepted,
    waiters: Vec<Work>,
}

impl LoggedGroup {
    /// Validates quorum confirmation invariants before handing the batch to Apply.
    /// Returns the original waiters alongside the error if any invariant fails so callers are
    /// always settled rather than dropped.
    pub(super) fn confirm(
        writer_epoch: AppendAuthority,
        accepted: super::append::Accepted,
        waiters: Vec<Work>,
        through: Lsn,
    ) -> std::result::Result<Self, (Vec<Work>, Anomaly)> {
        // Acknowledgment already checked every position and epoch before releasing the batch.
        if !accepted.confirms(writer_epoch, through, waiters.len()) {
            return Err((waiters, order_error("The logged writer, end and waiter count must match the acknowledged group")));
        }
        Ok(Self { writer_epoch, accepted, waiters })
    }

    pub(super) fn into_parts(self) -> (AppendAuthority, super::append::Accepted, Vec<Work>) {
        (self.writer_epoch, self.accepted, self.waiters)
    }
}

/// Apply output handed back to the burst loop to enqueue deferred full-pack evidence and answer
/// waiting callers in exact submission order.
pub(super) struct AppliedGroup {
    receipts: Vec<Receipt>,
    interval: (u64, u64),
    full_evidence: Option<super::super::cut_evidence::FullEvidenceWork>,
}

impl AppliedGroup {
    pub(super) fn new(
        receipts: Vec<Receipt>,
        interval: (u64, u64),
        full_evidence: Option<super::super::cut_evidence::FullEvidenceWork>,
    ) -> Self {
        Self { receipts, interval, full_evidence }
    }

    pub(super) fn into_parts(
        self,
    ) -> (Vec<Receipt>, (u64, u64), Option<super::super::cut_evidence::FullEvidenceWork>) {
        (self.receipts, self.interval, self.full_evidence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::submission::Staged;
    use crate::pipeline::tests::put;

    fn test_work(key: u8) -> Work {
        let (reply, _rx) = oneshot::channel();
        Work {
            request: put(key, i64::from(key), "stage"),
            claims: VerifiedClaims::default(),
            origin: Origin::Local(reply),
            prefetched: None,
            timing: None,
            force_stamped: false,
            preparation: Preparation::Pinned,
        }
    }

    fn test_append(at: u64, epoch: u64) -> Append {
        Append {
            witness_ceiling: None,
            decided_wall_us: None,
            genesis: None,
            idle_time: None,
            version: Version(at),
            at: Lsn(at),
            entry: Entry {
                epoch: WriterEpoch(epoch),
                record: Record::Beacon,
                fork: None,
                sections: Default::default(),
                witnessed: Vec::new(),
                coordinates: FrameCoordinates::aligned(i64::try_from(at).unwrap()),
            },
            head_removals: Default::default(),
            rewind: None,
            automatic_expiries: BTreeMap::new(),
            reaction_edits: false,
            reaction_receipts: None,
            armed_expiry_micros: None,
            admit_before: None,
            family_mask_read: rtdb_fold_core::erasure::LedgerMark::empty(),
            skip_deadline_decode: false,
            deferred_entry: None,
            staged_tx: None,
            _admission: None,
        }
    }

    #[test]
    fn resolved_group_drains_contiguous_prefix_within_capacity_and_epoch() {
        let mut staged = VecDeque::from([
            Staged { work: test_work(1), write: test_append(10, 3) },
            Staged { work: test_work(2), write: test_append(11, 3) },
            Staged { work: test_work(3), write: test_append(12, 4) },
            Staged { work: test_work(4), write: test_append(14, 4) },
        ]);
        assert!(queue::drain(&mut staged, 0, 0, Append::stamp, |_| 1).is_none());
        assert_eq!(staged.len(), 4);

        let (waiters, writes, end) = queue::drain(&mut staged, 4, 2, Append::stamp, |_| 1).unwrap();
        assert_eq!((waiters.len(), writes.len(), end), (2, 2, 11));
        assert_eq!(staged.len(), 2);

        let (_, writes, end) = queue::drain(&mut staged, 4, 2, Append::stamp, |_| 1).unwrap();
        assert_eq!((writes.len(), end), (1, 12));
        assert_eq!(staged.len(), 1);

        let (_, writes, end) = queue::drain(&mut staged, 1, 0, Append::stamp, |_| 1).unwrap();
        assert_eq!((writes.len(), end), (1, 14));
        assert!(queue::drain(&mut staged, 1, 8, Append::stamp, |_| 1).is_none());
    }

    #[tokio::test]
    async fn logged_group_checks_invariants_and_returns_waiters_on_mismatch() {
        use crate::test_support::{Cell, DATABASE};
        use super::super::append::Accepted;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let seat = writer.db_log.seat().unwrap();
        let epoch = AppendAuthority { epoch: WriterEpoch(5) };

        let accepted = Accepted::for_stage(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1)], Lsn(11),
        ).err().expect("waiter count mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = Accepted::for_stage(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1), test_work(2)], Lsn(12),
        ).err().expect("through mismatch must fail");
        assert_eq!(returned.len(), 2);

        let accepted = Accepted::for_stage(seat, vec![test_append(10, 6)], 6, 10);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1)], Lsn(10),
        ).err().expect("epoch mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = Accepted::for_stage(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let logged = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1), test_work(2)], Lsn(11),
        ).ok().expect("valid logged group");
        let (writer, accepted, waiters) = logged.into_parts();
        assert_eq!(writer.epoch, WriterEpoch(5));
        assert_eq!(waiters.len(), 2);
        assert!(accepted.confirms(writer, Lsn(11), waiters.len()));
    }

    #[test]
    fn applied_group_preserves_receipts_and_positions() {
        let applied = AppliedGroup::new(Vec::new(), (10, 11), None);
        let (receipts, interval, evidence) = applied.into_parts();
        assert!(receipts.is_empty());
        assert_eq!(interval, (10, 11));
        assert!(evidence.is_none());
    }
}
