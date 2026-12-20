//! Narrow, private stage-handoff values for the in-process `Resolve -> Log -> Apply` burst pipeline.
//!
//! Each value enforces its stage boundary invariants at construction so illegal combinations
//! (empty groups, waiter/write count mismatches, non-contiguous log positions, mixed writer epochs,
//! or digest/endpoint mismatches) are unrepresentable downstream.

use super::*;
use super::submission::Staged;

/// Resolve -> Log handoff: a non-empty, contiguous slice of decided writes sharing one writer epoch,
/// paired 1-to-1 with their waiting callers in submission order.
pub(super) struct ResolvedGroup {
    waiters: Vec<Work>,
    writes: Vec<Append>,
    through: Lsn,
}

impl ResolvedGroup {
    /// Drains the longest contiguous prefix from `staged` within `capacity` that shares the front's
    /// writer epoch. Returns `None` when `staged` is empty or `capacity` is zero.
    pub(super) fn drain(staged: &mut VecDeque<Staged>, capacity: usize) -> Option<Self> {
        Self::drain_bounded(staged, capacity, u64::MAX, |_| 0)
    }

    /// Drains the longest contiguous prefix from `staged` within `capacity` and `max_bytes`
    /// (always admitting at least the front item) that shares the front's writer epoch.
    pub(super) fn drain_bounded(
        staged: &mut VecDeque<Staged>,
        capacity: usize,
        max_bytes: u64,
        estimate_bytes: impl Fn(&Staged) -> u64,
    ) -> Option<Self> {
        let front = staged.front()?;
        if capacity == 0 {
            return None;
        }
        let epoch = front.write.entry.epoch;
        let mut position = front.write.at;
        let mut writes = Vec::with_capacity(staged.len().min(capacity));
        let mut waiters = Vec::with_capacity(staged.len().min(capacity));
        let mut batch_bytes = 0u64;
        while writes.len() < capacity
            && staged.front().is_some_and(|next| next.write.at == position && next.write.entry.epoch == epoch)
        {
            let next_bytes = estimate_bytes(staged.front().expect("checked queue"));
            if !writes.is_empty() && batch_bytes.saturating_add(next_bytes) > max_bytes {
                break;
            }
            let Staged { work, write } = staged.pop_front().expect("checked queue");
            batch_bytes = batch_bytes.saturating_add(next_bytes);
            position = Lsn(write.at.0.saturating_add(1));
            writes.push(write);
            waiters.push(work);
        }
        let through = writes.last()?.at;
        Some(Self { waiters, writes, through })
    }

    /// Constructs a [`ResolvedGroup`] from already-paired waiters and writes, checking all stage
    /// boundary invariants explicitly.
    #[cfg(test)]
    pub(super) fn new(waiters: Vec<Work>, writes: Vec<Append>) -> Result<Self> {
        let first = writes.first().ok_or_else(|| order_error("The resolved group is empty"))?;
        if waiters.len() != writes.len() {
            return Err(order_error("The resolved group's waiters and writes must have equal length"));
        }
        let epoch = first.entry.epoch;
        let base = first.at.0;
        for (offset, write) in writes.iter().enumerate() {
            let expected = base
                .checked_add(offset as u64)
                .ok_or_else(|| order_error("The resolved group's log positions overflowed"))?;
            if write.at.0 != expected {
                return Err(order_error("The resolved group's log positions must be contiguous"));
            }
            if write.entry.epoch != epoch {
                return Err(order_error("The resolved group must belong to one writer epoch"));
            }
        }
        let through = writes.last().expect("checked non-empty").at;
        Ok(Self { waiters, writes, through })
    }

    #[cfg(test)]
    pub(super) fn through(&self) -> Lsn {
        self.through
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.writes.len()
    }

    pub(super) fn into_parts(self) -> (Vec<Work>, Vec<Append>, Lsn) {
        (self.waiters, self.writes, self.through)
    }
}

/// Log quorum confirmation -> Apply handoff: one quorum-acknowledged batch bound to its writer
/// epoch, exact frame digests, waiting callers, confirmed tail LSN, and pre-pop submitted frontier.
pub(super) struct LoggedGroup {
    writer_epoch: AppendAuthority,
    accepted: super::append::Accepted,
    frame_digests: Vec<[u8; 32]>,
    waiters: Vec<Work>,
    through: Lsn,
    claimed: Option<(WriterEpoch, Lsn)>,
}

impl LoggedGroup {
    /// Validates quorum confirmation invariants before handing the batch to Apply.
    /// Returns the original waiters alongside the error if any invariant fails so callers are
    /// always settled rather than dropped.
    pub(super) fn confirm(
        writer_epoch: AppendAuthority,
        accepted: super::append::Accepted,
        frame_digests: Vec<[u8; 32]>,
        waiters: Vec<Work>,
        through: Lsn,
        claimed: Option<(WriterEpoch, Lsn)>,
    ) -> std::result::Result<Self, (Vec<Work>, Anomaly)> {
        let writes = accepted.writes();
        let Some(last) = writes.last() else {
            return Err((waiters, order_error("The logged group is empty")));
        };
        if writes.len() != waiters.len() {
            return Err((waiters, order_error("The logged group's waiters and writes must have equal length")));
        }
        if frame_digests.len() != writes.len() {
            return Err((waiters, order_error("The logged group does not index every frame")));
        }
        if last.at != through {
            return Err((waiters, order_error("The logged group does not end at its confirmed LSN")));
        }
        if writes.iter().any(|write| write.entry.epoch != writer_epoch.epoch) {
            return Err((waiters, order_error("The logged group belongs to a different writer epoch")));
        }
        if !writes.windows(2).all(|pair| pair[0].at.0.checked_add(1) == Some(pair[1].at.0)) {
            return Err((waiters, order_error("The logged group's log positions must be contiguous")));
        }
        Ok(Self { writer_epoch, accepted, frame_digests, waiters, through, claimed })
    }

    pub(super) fn writer_epoch(&self) -> AppendAuthority {
        self.writer_epoch
    }

    pub(super) fn through(&self) -> Lsn {
        self.through
    }

    pub(super) fn claimed(&self) -> Option<(WriterEpoch, Lsn)> {
        self.claimed
    }

    pub(super) fn into_parts(
        self,
    ) -> (
        AppendAuthority,
        super::append::Accepted,
        Vec<[u8; 32]>,
        Vec<Work>,
        Lsn,
        Option<(WriterEpoch, Lsn)>,
    ) {
        (self.writer_epoch, self.accepted, self.frame_digests, self.waiters, self.through, self.claimed)
    }
}

/// Apply output handed back to the burst loop to enqueue deferred full-pack evidence and answer
/// waiting callers in exact submission order.
pub(super) struct AppliedGroup {
    receipts: Vec<Receipt>,
    positions: std::ops::RangeInclusive<u64>,
    full_evidence: Option<super::super::cut_evidence::FullEvidenceWork>,
}

impl AppliedGroup {
    pub(super) fn new(
        receipts: Vec<Receipt>,
        positions: std::ops::RangeInclusive<u64>,
        full_evidence: Option<super::super::cut_evidence::FullEvidenceWork>,
    ) -> Self {
        Self { receipts, positions, full_evidence }
    }

    pub(super) fn into_parts(
        self,
    ) -> (Vec<Receipt>, std::ops::RangeInclusive<u64>, Option<super::super::cut_evidence::FullEvidenceWork>) {
        (self.receipts, self.positions, self.full_evidence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

    fn bind_writes(seat: &rtdb_log::segment_log::SeatedLog, writes: Vec<Append>, epoch: u64, through: u64) -> super::super::append::Accepted {
        let charges = vec![64; writes.len()];
        let cut = acknowledged::Cut { log_number: 1, epoch, through };
        super::super::append::Accepted {
            batch: acknowledged::bind(cut, through, writes, charges, [7u8; 32]).expect("valid acknowledged cut"),
            writer: Arc::clone(&seat.writer),
            packets: Vec::new(),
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
        assert!(ResolvedGroup::drain(&mut staged, 0).is_none());
        assert_eq!(staged.len(), 4);

        let first = ResolvedGroup::drain(&mut staged, 4).expect("drains contiguous epoch-3 prefix");
        assert_eq!(first.len(), 2);
        assert_eq!(first.through(), Lsn(11));
        assert_eq!(staged.len(), 2);

        let second = ResolvedGroup::drain(&mut staged, 4).expect("drains single epoch-4 write before gap");
        assert_eq!(second.len(), 1);
        assert_eq!(second.through(), Lsn(12));
        assert_eq!(staged.len(), 1);

        let third = ResolvedGroup::drain(&mut staged, 1).expect("drains final write");
        assert_eq!(third.len(), 1);
        assert_eq!(third.through(), Lsn(14));
        assert!(ResolvedGroup::drain(&mut staged, 4).is_none());
    }

    #[test]
    fn resolved_group_rejects_empty_mismatched_noncontiguous_and_mixed_epoch_inputs() {
        assert!(ResolvedGroup::new(vec![], vec![]).is_err());
        assert!(ResolvedGroup::new(vec![test_work(1)], vec![test_append(5, 1), test_append(6, 1)]).is_err());
        assert!(ResolvedGroup::new(
            vec![test_work(1), test_work(2)],
            vec![test_append(5, 1), test_append(7, 1)],
        ).is_err());
        assert!(ResolvedGroup::new(
            vec![test_work(1), test_work(2)],
            vec![test_append(5, 1), test_append(6, 2)],
        ).is_err());
        let valid = ResolvedGroup::new(
            vec![test_work(1), test_work(2)],
            vec![test_append(5, 2), test_append(6, 2)],
        ).unwrap();
        assert_eq!(valid.through(), Lsn(6));
    }

    #[tokio::test]
    async fn logged_group_checks_invariants_and_returns_waiters_on_mismatch() {
        use crate::test_support::{Cell, DATABASE};
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let seat = writer.db_log.seat().unwrap();
        let epoch = AppendAuthority { epoch: WriterEpoch(5) };

        let accepted = bind_writes(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![[1u8; 32]; 2], vec![test_work(1)], Lsn(11), Some((WriterEpoch(5), Lsn(11))),
        ).err().expect("waiter count mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = bind_writes(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![[1u8; 32]], vec![test_work(1), test_work(2)], Lsn(11), None,
        ).err().expect("digest count mismatch must fail");
        assert_eq!(returned.len(), 2);

        let accepted = bind_writes(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![[1u8; 32]; 2], vec![test_work(1), test_work(2)], Lsn(12), None,
        ).err().expect("through mismatch must fail");
        assert_eq!(returned.len(), 2);

        let accepted = bind_writes(seat, vec![test_append(10, 6)], 6, 10);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![[1u8; 32]], vec![test_work(1)], Lsn(10), None,
        ).err().expect("epoch mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = bind_writes(seat, vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let logged = LoggedGroup::confirm(
            epoch, accepted, vec![[1u8; 32]; 2], vec![test_work(1), test_work(2)], Lsn(11), Some((WriterEpoch(5), Lsn(15))),
        ).ok().expect("valid logged group");
        assert_eq!(logged.writer_epoch().epoch, WriterEpoch(5));
        assert_eq!(logged.through(), Lsn(11));
        assert_eq!(logged.claimed(), Some((WriterEpoch(5), Lsn(15))));
    }

    #[test]
    fn applied_group_preserves_receipts_and_positions() {
        let applied = AppliedGroup::new(Vec::new(), 10..=11, None);
        let (receipts, positions, evidence) = applied.into_parts();
        assert!(receipts.is_empty());
        assert_eq!(positions.map(Lsn).collect::<Vec<_>>(), vec![Lsn(10), Lsn(11)]);
        assert!(evidence.is_none());
    }
}
