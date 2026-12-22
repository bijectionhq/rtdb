//! What the writer may answer a caller. An [`Answer`] has three makers, and the reply path takes nothing else.
//!
//! - [`Answer::acknowledged`]: the original receipt of a write, only at a position of the group whose log acknowledgement
//!   [`Released`] stands for, in that group's own database. This is the only way to answer a write applied for the first time.
//! - [`Answer::recorded`] and [`Answer::retried`]: a stored receipt, only with the evidence that it is still current.
//! - [`Answer::unappended`]: a decision that appended nothing, only once the prefix it was judged on is acknowledged.

#![allow(unexpected_cfgs)]

use super::publish_order::Released;
use logkeeper_contract::Lsn;
use rtdb_tx::transact::Receipt;
use rtdb_value::coord::{Cut, Version};
#[cfg(not(verus_keep_ghost))]
use crate::pipeline::receipt_evidence::{CurrentReceipts, Recorded};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A receipt that may leave the writer.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(crate) struct Answer(Receipt);

/// The database and version the prefix the writer applied reaches. Apply takes only acknowledged entries, so every version
/// of that database at or below it is acknowledged. It stays true: the applied prefix is only extended.
#[derive(Clone, Copy)]
pub(crate) struct AcknowledgedEnd { cut: Cut }

#[cfg(not(verus_keep_ghost))]
impl AcknowledgedEnd {
    /// Reads the applied state itself, and is the only maker. An opened root can reach a version past its last frame, so
    /// this is the state's own cut and not the version of the last frame.
    pub(in crate::pipeline) fn of(database: &crate::pipeline::WriterCore) -> rtdb_value::error::Result<Self> {
        database.require_prefix()?;
        Ok(Self { cut: database.durable_transactions()?.cut().basis })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AcknowledgedEnd {
    /// Whether the prefix holds `version` of its own database's line.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version.0 <= self.end().version.0)))]
    pub(crate) fn reaches(&self, version: Version) -> bool { version.0 <= self.cut.version.0 }

    /// Whether the prefix holds `cut`: the same database, at or below its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (cut.database == self.end().database && cut.version.0 <= self.end().version.0),
    ))]
    pub(crate) fn covers(&self, cut: Cut) -> bool { cut.database.same(self.cut.database) && self.reaches(cut.version) }
}

#[cfg(verus_keep_ghost)]
verus! {
    impl AcknowledgedEnd {
        pub(crate) closed spec fn end(&self) -> Cut { self.cut }
    }

    impl Answer {
        pub(crate) closed spec fn receipt_value(&self) -> Receipt { self.0 }
    }

    /// `receipt` is an original of the released group's database at an entry of that group, on the line that maps position
    /// `p` to version `p + offset`.
    pub(crate) open spec fn original_in(receipt: Receipt, released: Released, offset: i64) -> bool {
        &&& !receipt.request_local()
        &&& receipt.basis.database == released.group().owner()
        &&& released.group().start().0 < receipt.basis.version.0 - offset <= released.group().end().0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Answer {
    /// The original receipt of an entry of the released group. A replay, a refusal without a record, a receipt of
    /// another database and a position outside the group are not answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == original_in(receipt, *released, offset),
            out matches Some(answer) ==> answer.receipt_value() == receipt,
    ))]
    pub(crate) fn acknowledged(released: &Released, receipt: Receipt, offset: i64) -> Option<Self> {
        let version = receipt.basis.position();
        if !receipt.original_at(released.database().0, version) { return None; }
        let position = version as i128 - offset as i128;
        if position < 0 || position > u64::MAX as i128 || !released.holds(Lsn(position as u64)) { return None; }
        Some(Self(receipt))
    }

    /// The answer of a decision that appended nothing. It names the cut it was judged at, so it waits until this
    /// database's writer acknowledged that cut: before, a caller would learn of a write that may never be stored. A replay is
    /// not such an answer. The receipt comes back when it may not be answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == (!receipt.replayed && receipt.basis.database == acknowledged.end().database
                && receipt.basis.version.0 <= acknowledged.end().version.0),
            out matches Ok(answer) ==> answer.receipt_value() == receipt,
            out matches Err(kept) ==> kept == receipt,
    ))]
    pub(crate) fn unappended(receipt: Receipt, acknowledged: &AcknowledgedEnd) -> Result<Self, Receipt> {
        if !receipt.replayed && acknowledged.covers(receipt.basis) { Ok(Self(receipt)) } else { Err(receipt) }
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
