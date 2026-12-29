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

/// What the log acknowledged, on its way to Apply. The tenure tells which writer sent it: its records carry the epoch of the
/// generation that took them, which a roll moves.
pub(in crate::pipeline) struct Accepted {
    pub(super) tenure: AppendAuthority,
    pub(super) batch: crate::acknowledged::Acknowledged<Append>,
    pub(super) verified: rtdb_log::VerifiedAppend,
    pub(super) packet: rtdb_log::CommittedPacket,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
impl publish_order::HeldNow {
    /// The caller asked the seat whether it still owns the append acknowledged by this cursor.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_spec(out => ensures
        out.owner() == end.spec_database(),
        out.tenure() == epoch,
        out.at() == end.spec_through(),
    ))]
    pub(super) fn of(end: &rtdb_log::LogCursor, epoch: rtdb_storage_encoding::coord::WriterEpoch) -> Self {
        Self::from_position(end.database(), epoch, end.through())
    }
}

impl Accepted {
    pub(super) fn confirms(&self, writer: AppendAuthority, through: Lsn, count: usize) -> bool {
        stages_step::confirmed_group(
            writer.epoch.0, self.tenure.epoch.0, self.batch.confirms(self.batch.settled().epoch(), through, count),
        )
    }
}

/// Log confirmation -> Apply handoff: one acknowledged batch bound to its writer
/// epoch and waiting callers. The accepted frames own the only copy of the confirmed interval.
pub(super) struct LoggedGroup {
    writer_epoch: AppendAuthority,
    accepted: Accepted,
    waiters: Vec<Work>,
}

impl LoggedGroup {
    /// Validates the confirmation before handing the batch to Apply.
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
            .map(|at| crate::acknowledged::Frame::new(Lsn(at), 1, [1; 32])).collect();
        let (epoch, through) = (WriterEpoch(5), Lsn(through));
        let cut = crate::acknowledged::Cut { database: DatabaseId(database), epoch, through, offset: 0 };
        let settled = crate::acknowledged::bind(cut, through, frames, [7; 32], |at| (*at, epoch))
            .expect("a contiguous group").settled();
        let owned = || publish_order::owned(&settled, publish_order::HeldNow::fixture(&settled)).expect("an owned group");
        let authorized = owned().installed().authorized(Some(epoch)).expect("the group's writer");
        let released = authorized.confirmed(owned()).and_then(|confirmed| confirmed.released(through));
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
