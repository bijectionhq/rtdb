//! What the writer may answer a caller. An [`Answer`] has three makers, and the reply path takes nothing else.
//!
//! - [`Answer::acknowledged`]: the original receipt of a write, only at a position of the group whose log acknowledgement
//!   [`Released`] stands for. This is the only way to answer a write applied for the first time.
//! - [`Answer::recorded`] and [`Answer::retried`]: a stored receipt, only with the evidence that it is still current.
//! - [`Answer::unappended`]: a decision that appended nothing, only once the prefix it was judged on is acknowledged.

#![allow(unexpected_cfgs)]

use super::publish_order::Released;
use rtdb_tx::transact::Receipt;
#[cfg(not(verus_keep_ghost))]
use crate::pipeline::receipt_evidence::{CurrentReceipts, Recorded};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A receipt that may leave the writer.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(crate) struct Answer(Receipt);

/// How far the prefix the writer applied reaches. Apply takes only acknowledged entries, so every version at or below it
/// is acknowledged. It stays true: the applied prefix is only extended.
pub(crate) struct AcknowledgedEnd { version: u64 }

#[cfg(not(verus_keep_ghost))]
impl AcknowledgedEnd {
    /// Reads the applied state itself, and is the only maker. An opened root can reach a version past its last frame, so
    /// this is the state's own cut and not the version of the last frame.
    pub(in crate::pipeline) fn of(database: &crate::pipeline::WriterCore) -> rtdb_value::error::Result<Self> {
        database.require_prefix()?;
        Ok(Self { version: database.durable_transactions()?.cut().basis.position() })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AcknowledgedEnd {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version <= self.through())))]
    pub(crate) fn reaches(&self, version: u64) -> bool { version <= self.version }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl AcknowledgedEnd {
        pub(crate) closed spec fn through(&self) -> u64 { self.version }
    }

    impl Answer {
        pub(crate) closed spec fn receipt_value(&self) -> Receipt { self.0 }
    }

    /// `receipt` is an original of `database` at an entry of the released group, on the line that maps position `p` to
    /// version `p + offset`.
    pub(crate) open spec fn original_in(receipt: Receipt, released: Released, database: [u8; 16], offset: i64) -> bool {
        &&& !receipt.request_local()
        &&& receipt.basis.database.0 == database
        &&& released.positions().0 < receipt.basis.version.0 - offset <= released.positions().1
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answer {
    /// The original receipt of an entry of the released group. A replay, a refusal without a record, a receipt of
    /// another database and a position outside the group are not answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == original_in(receipt, *released, database, offset),
            out matches Some(answer) ==> answer.receipt_value() == receipt,
    ))]
    pub(crate) fn acknowledged(released: &Released, receipt: Receipt, database: [u8; 16], offset: i64) -> Option<Self> {
        let version = receipt.basis.position();
        if !receipt.original_at(database, version) { return None; }
        let position = version as i128 - offset as i128;
        if position < 0 || position > u64::MAX as i128 || !released.holds(position as u64) { return None; }
        Some(Self(receipt))
    }

    /// The answer of a decision that appended nothing. It names the version it was judged at, so it waits until the
    /// writer acknowledged that version: before, a caller would learn of a write that may never be stored. A replay is
    /// not such an answer. The receipt comes back when it may not be answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == (!receipt.replayed && receipt.basis.version.0 <= acknowledged.through()),
            out matches Ok(answer) ==> answer.receipt_value() == receipt,
            out matches Err(kept) ==> kept == receipt,
    ))]
    pub(crate) fn unappended(receipt: Receipt, acknowledged: &AcknowledgedEnd) -> Result<Self, Receipt> {
        if !receipt.replayed && acknowledged.reaches(receipt.basis.position()) { Ok(Self(receipt)) } else { Err(receipt) }
    }

    /// The same answer at the version its caller may see: a label scope moves nothing else.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.receipt_value() == (Receipt { basis, ..self.receipt_value() }),
    ))]
    pub(crate) fn projected(self, basis: rtdb_value::coord::Cut) -> Self {
        let mut receipt = self.0;
        receipt.basis = basis;
        Self(receipt)
    }

    /// Ends the answer's custody: the receipt goes to its caller.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.receipt_value()))]
    pub(crate) fn into_receipt(self) -> Receipt { self.0 }
}

/// An answer is read as its receipt and never written as one.
#[cfg(not(verus_keep_ghost))]
impl std::ops::Deref for Answer {
    type Target = Receipt;

    fn deref(&self) -> &Receipt { &self.0 }
}

/// Verus area `receipt_evidence` proves when the evidence opens a stored receipt. The type checker alone carries it here.
#[cfg(not(verus_keep_ghost))]
impl Answer {
    pub(in crate::pipeline) fn recorded(stored: Recorded<Receipt>, current: &CurrentReceipts) -> rtdb_value::error::Result<Self> {
        stored.answer(current).map(Self)
    }

    /// The stored receipt of the same request, or the one another request left under its key.
    pub(in crate::pipeline) fn retried(
        stored: Recorded<rtdb_tx::transact::RetryVerdict>, current: &CurrentReceipts,
    ) -> rtdb_value::error::Result<Result<Self, Receipt>> {
        use rtdb_tx::transact::RetryVerdict;
        Ok(match stored.answer(current)? {
            RetryVerdict::Replay(receipt) => Ok(Self(receipt)),
            RetryVerdict::KeyConflict(receipt) => Err(receipt),
        })
    }

    #[cfg(test)]
    pub(in crate::pipeline) fn fixture(receipt: Receipt) -> Self { Self(receipt) }
}
