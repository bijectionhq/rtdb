//! The writer queue pairs each staged decision with its waiting caller.
//! Log confirmation binds that prefix to the interval released for Apply.

#[path = "stages_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stages_step;

pub(super) mod answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod binding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod publish_order;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod queue;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod reply;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod sparse;

use super::*;
use answer::{AcknowledgedEnd, Answer};
use publish_order::Released;
use rtdb_domain::retry_identity::RetryIdentity;
use crate::pipeline::cut_evidence::{FullEvidence, PackSpan, RolledEvidence, packs_due};
#[cfg(verus_keep_ghost)]
use crate::pipeline::cut_evidence::obligations;

/// Keep the acknowledged packets through the Log → Apply handoff. Each names the physical writer that sent it and its
/// revocation state: an epoch alone cannot identify the capability that received the answer.
pub(in crate::pipeline) struct Accepted {
    pub(super) batch: crate::acknowledged::Acknowledged<Append>,
    pub(super) packets: Vec<rtdb_log::segment_log::PacketSettlement>,
    pub(super) records: Arc<rtdb_log::segment_log::SealedRows>,
}

impl Accepted {
    pub(super) fn confirms(&self, writer: AppendAuthority, through: Lsn, count: usize) -> bool {
        self.batch.confirms(writer.epoch, through, count)
    }

    #[cfg(test)]
    pub(super) fn for_stage(writes: Vec<Append>, epoch: u64, through: u64) -> Self {
        let frames = writes.into_iter().map(|write| crate::acknowledged::Frame::new(write, &[0; 64], [1; 32], [2; 32])).collect();
        let through = Lsn(through);
        let cut = crate::acknowledged::Cut { database: DatabaseId::from_log_number(1), epoch: WriterEpoch(epoch), through, offset: 0 };
        Self {
            batch: crate::acknowledged::bind(cut, through, frames, [7; 32], Append::stamp).expect("valid acknowledged cut"),
            packets: Vec::new(),
            records: Arc::default(),
        }
    }
}

/// Log quorum confirmation -> Apply handoff: one quorum-acknowledged batch bound to its writer
/// epoch and waiting callers. The accepted frames own the only copy of the confirmed interval.
pub(super) struct LoggedGroup {
    writer_epoch: AppendAuthority,
    accepted: Accepted,
    waiters: Vec<Work>,
}

impl LoggedGroup {
    /// Validates quorum confirmation invariants before handing the batch to Apply.
    /// Returns the original waiters alongside the error if any invariant fails so callers are
    /// always settled rather than dropped.
    pub(super) fn confirm(
        writer_epoch: AppendAuthority,
        accepted: Accepted,
        waiters: Vec<Work>,
        through: Lsn,
    ) -> std::result::Result<Self, (Vec<Work>, Anomaly)> {
        // Acknowledgment already checked every position and epoch before releasing the batch.
        if !accepted.confirms(writer_epoch, through, waiters.len()) {
            return Err((waiters, order_error("The logged writer, end and waiter count must match the acknowledged group")));
        }
        Ok(Self { writer_epoch, accepted, waiters })
    }

    pub(super) fn into_parts(self) -> (AppendAuthority, Accepted, Vec<Work>) {
        stages_step::logged(self.writer_epoch, self.accepted, self.waiters)
    }
}

/// The receipts one publication installed, with the group they may be answered through. Only
/// `Writes::acknowledge_publication` makes one, after the writer's acknowledged end reached the group's own end.
#[derive(Debug)]
pub(in crate::pipeline) struct Published {
    released: Released,
    receipts: Vec<Receipt>,
}

impl Published {
    pub(super) fn new(released: Released, receipts: Vec<Receipt>) -> Self {
        let (released, receipts) = stages_step::published(released, receipts);
        Self { released, receipts }
    }

    /// The answer of the one write a serial append carried: the only original receipt under `key` at `position`.
    pub(super) fn only(self, key: &RetryIdentity, position: Lsn) -> Option<Answer> {
        let receipt = reply::unique(
            self.receipts, self.released.database().0, self.released.offset(), position.0, key,
        )?;
        Answer::acknowledged(&self.released, receipt)
    }

    /// A recovered prefix or reload may leave holes in the fresh answers.
    /// Validate the entire ordered projection before giving any caller credit.
    /// A later receipt stays pending until its own physical position is visited. The released group places each receipt
    /// itself, so no prefix is read again.
    pub(super) fn slots(self) -> BurstAnswers {
        let (first, end) = self.released.interval();
        BurstAnswers {
            slots: sparse::slots(
                VecDeque::from(self.receipts), first.0, end.0, self.released.database().0, self.released.offset(),
            ),
            released: self.released,
        }
    }

    #[cfg(test)]
    pub(in crate::pipeline) fn receipts(self) -> Vec<Receipt> { self.receipts }

    /// Receipts of `database`'s entries `first..=through`, as if a group of them had been published on the line every
    /// genesis starts, where a version is its position.
    #[cfg(test)]
    pub(super) fn fixture(database: [u8; 16], (first, through): (u64, u64), receipts: Vec<Receipt>) -> Self {
        let frames = (first..=through)
            .map(|at| crate::acknowledged::Frame::new(Lsn(at), &[0], [1; 32], [2; 32])).collect();
        let (epoch, through) = (WriterEpoch(5), Lsn(through));
        let cut = crate::acknowledged::Cut { database: DatabaseId(database), epoch, through, offset: 0 };
        let settled = crate::acknowledged::bind(cut, through, frames, [7; 32], |at| (*at, epoch))
            .expect("a contiguous group").settled();
        let owned = || publish_order::owned(
            &settled, rtdb_log::seat::PacketsHeldNow::fixture(settled.database(), settled.epoch(), settled.through()),
        ).expect("an owned group");
        let kept = owned().installed().authorized(Some(epoch)).expect("the group's writer")
            .due(through, 1, Lsn(0)).kept(None, None).expect("no pack is due");
        let released = kept.confirmed(owned()).and_then(|confirmed| confirmed.released(through));
        Self { released: released.expect("a released group"), receipts }
    }
}

/// The answers of one published group, one slot per waiter in position order.
pub(super) struct BurstAnswers {
    released: Released,
    slots: sparse::Slots,
}

impl BurstAnswers {
    pub(super) fn answer(&mut self, key: &RetryIdentity) -> Option<Answer> {
        let receipt = self.slots.answer(key)?;
        Answer::acknowledged(&self.released, receipt)
    }
}

/// What a decision answers when it appends nothing.
pub(in crate::pipeline) type Unsent = stages_step::Decision<Answer, Receipt>;

impl Unsent {
    /// Whether this was judged at a cut of this database above the writer's acknowledged end. A stored receipt never waits,
    /// and neither does a cut of another database: it is refused at once.
    pub(super) fn awaits(&self, database: &WriterCore) -> bool {
        let Some(receipt) = stages_step::pending(self) else { return false; };
        if !stages_step::check_prefix(receipt.replayed) { return false; }
        let end = AcknowledgedEnd::of(database).map(|end| end.awaits(receipt.basis));
        stages_step::awaits(end.ok())
    }

    /// Takes the evidence a judged receipt needs, at its decision and not later: the writer applies nothing in between.
    pub(super) async fn opened(self, database: &WriterCore) -> Result<Self> {
        match stages_step::opening(self) {
            Err(receipt) => database.open_judged(receipt).await,
            Ok(opened) => Ok(opened),
        }
    }

    pub(super) async fn answer(self, database: &WriterCore) -> Result<Answer> {
        match self.opened(database).await? {
            Self::Current(answer) => Ok(answer),
            Self::Judged(receipt) | Self::Waiting(receipt) =>
                stages_step::unappended(Answer::unappended(receipt, &AcknowledgedEnd::of(database)?)).ok_or_else(no_writer),
        }
    }

    #[cfg(test)]
    pub(in crate::pipeline) fn receipt(self) -> Receipt {
        match self {
            Self::Current(answer) => answer.into_receipt(),
            Self::Judged(receipt) | Self::Waiting(receipt) => receipt,
        }
    }
}

/// Apply output handed back to the burst loop to enqueue deferred full-pack evidence and answer
/// waiting callers in exact submission order.
pub(super) struct AppliedGroup(stages_step::Applied<Published, super::super::cut_evidence::FullEvidenceWork>);

impl AppliedGroup {
    pub(super) fn new(
        published: Published,
        full_evidence: Option<super::super::cut_evidence::FullEvidenceWork>,
    ) -> Self {
        Self(stages_step::applied(published, full_evidence))
    }

    pub(super) fn into_parts(
        self,
    ) -> (Published, Option<super::super::cut_evidence::FullEvidenceWork>) {
        stages_step::release(self.0)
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
            preparation: Preparation::Pinned,
        }
    }

    fn test_append(at: u64, epoch: u64) -> Append {
        let mut write = Append::undecided(Version(at), Lsn(at), WriterEpoch(epoch), Record::Beacon);
        write.entry.coordinates = FrameCoordinates::aligned(i64::try_from(at).unwrap());
        write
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
        assert_eq!((waiters.len(), writes.len(), end), (2, 2, Lsn(11)));
        assert_eq!(staged.len(), 2);

        let (_, writes, end) = queue::drain(&mut staged, 4, 2, Append::stamp, |_| 1).unwrap();
        assert_eq!((writes.len(), end), (1, Lsn(12)));
        assert_eq!(staged.len(), 1);

        let (_, writes, end) = queue::drain(&mut staged, 1, 0, Append::stamp, |_| 1).unwrap();
        assert_eq!((writes.len(), end), (1, Lsn(14)));
        assert!(queue::drain(&mut staged, 1, 8, Append::stamp, |_| 1).is_none());
    }

    #[test]
    fn logged_group_checks_invariants_and_returns_waiters_on_mismatch() {
        let epoch = AppendAuthority::fixture(5);

        let accepted = Accepted::for_stage(vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1)], Lsn(11),
        ).err().expect("waiter count mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = Accepted::for_stage(vec![test_append(10, 5), test_append(11, 5)], 5, 11);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1), test_work(2)], Lsn(12),
        ).err().expect("through mismatch must fail");
        assert_eq!(returned.len(), 2);

        let accepted = Accepted::for_stage(vec![test_append(10, 6)], 6, 10);
        let (returned, _) = LoggedGroup::confirm(
            epoch, accepted, vec![test_work(1)], Lsn(10),
        ).err().expect("epoch mismatch must fail");
        assert_eq!(returned.len(), 1);

        let accepted = Accepted::for_stage(vec![test_append(10, 5), test_append(11, 5)], 5, 11);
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
        let applied = AppliedGroup::new(Published::fixture([1; 16], (10, 11), Vec::new()), None);
        let (published, evidence) = applied.into_parts();
        assert!(published.receipts.is_empty());
        assert_eq!(published.released.interval(), (Lsn(10), Lsn(11)));
        assert!(evidence.is_none());
    }
}
