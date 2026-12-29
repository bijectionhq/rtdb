//! What the writer may answer a caller. An [`Answer`] has three makers, and the reply path takes nothing else.
//!
//! - [`Answer::acknowledged`]: the original receipt of a write, only at a position of the group whose log acknowledgement
//!   [`Released`] stands for, in that group's own database. This is the only way to answer a write applied for the first time.
//! - [`Answer::recorded`] and [`Answer::retried`]: a stored receipt, only with the evidence that it is still current.
//! - [`Answer::unappended`]: a decision that appended nothing, only once the prefix it was judged on is acknowledged.

#![allow(unexpected_cfgs)]

use super::publish_order::Released;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_fold_core::ancestry::Ancestor;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_storage_encoding::coord::Cut;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::pipeline::receipt_evidence::{ReceiptsNow, Recorded};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A receipt that may leave the writer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Answer<R = rtdb_submit::submit::Refusal, G = rtdb_submit::submit::Guard>(Receipt<R, G>);

/// The database and version the prefix the writer applied reaches, with the databases whose history that prefix continues.
/// Apply takes only acknowledged entries, so every version of that database at or below it is acknowledged. It stays true:
/// the applied prefix is only extended, and a database never changes its ancestors.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct AcknowledgedEnd<'a> { cut: Cut, ancestors: &'a [Ancestor] }

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<'a> AcknowledgedEnd<'a> {
    /// Reads the applied state itself, and is the only maker. An opened root can reach a version past its last frame, so
    /// this is the state's own cut and not the version of the last frame.
    pub(in crate::pipeline) fn of(database: &'a crate::pipeline::WriterCore) -> rtdb_value::error::Result<Self> {
        database.require_prefix()?;
        let state = database.durable_transactions()?;
        Ok(Self { cut: state.cut().basis, ancestors: state.head().meta.ancestors() })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AcknowledgedEnd<'_> {
    /// Whether the prefix holds `cut`: the same database, at or below its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == covers_spec(cut.database == self.end().database, cut.version.0, self.end().version.0),
            out == (cut.database == self.end().database && cut.version.0 <= self.end().version.0),
    ))]
    pub(crate) fn covers(&self, cut: Cut) -> bool {
        cut.database.same(self.cut.database) && cut.version.0 <= self.cut.version.0
    }

    /// Whether this prefix will hold `cut` only later: the same database, above its end. A cut of another database never
    /// comes, so nothing waits for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == awaits_spec(cut.database == self.end().database, cut.version.0, self.end().version.0),
            out == (cut.database == self.end().database && self.end().version.0 < cut.version.0),
    ))]
    pub(crate) fn awaits(&self, cut: Cut) -> bool {
        cut.database.same(self.cut.database) && self.cut.version.0 < cut.version.0
    }

    /// Whether the prefix holds the decision a stored receipt names. A fork child and a replacement keep the receipts of
    /// their ancestors, and such a receipt keeps the database that issued it, so the decision is on this history only at or
    /// below the position the two databases share.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == holds_spec(self.end().database.0 == origin.database.0,
                rtdb_fold_core::ancestry::inherited(self.lineage(), origin.database.0, origin.version.0),
                origin.version.0, self.end().version.0),
            out == (origin.version.0 <= self.end().version.0 && (self.end().database.0 == origin.database.0
                || rtdb_fold_core::ancestry::inherited(self.lineage(), origin.database.0, origin.version.0))),
    ))]
    pub(crate) fn holds(&self, origin: Cut) -> bool {
        origin.version.0 <= self.cut.version.0
            && Ancestor::contains_origin(self.ancestors, self.cut.database.0, origin.database.0, origin.version.0)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: acknowledged_end = RTDB.Writer.Outcome.coversCut
    pub(crate) open spec fn covers_spec(same: bool, judged: u64, applied: u64) -> bool {
        same && judged <= applied
    }

    // lean-link: acknowledged_end = RTDB.Writer.Outcome.awaitsCut
    pub(crate) open spec fn awaits_spec(same: bool, judged: u64, applied: u64) -> bool {
        same && applied < judged
    }

    // lean-link: acknowledged_end = RTDB.Writer.Outcome.holdsReceipt
    pub(crate) open spec fn holds_spec(same: bool, inherited: bool, origin: u64, applied: u64) -> bool {
        origin <= applied && (same || inherited)
    }

    // lean-link: acknowledged_end = RTDB.Writer.Outcome.unappended
    pub(crate) open spec fn unappended_spec(replayed: bool, same: bool, judged: u64, applied: u64) -> bool {
        !replayed && covers_spec(same, judged, applied)
    }

    impl AcknowledgedEnd<'_> {
        pub(crate) closed spec fn end(&self) -> Cut { self.cut }
        /// The databases this one's history continues, nearest first.
        pub(crate) closed spec fn lineage(&self) -> Seq<Ancestor> { self.ancestors@ }
    }

    impl<R, G> Answer<R, G> {
        pub(crate) closed spec fn receipt_value(&self) -> Receipt<R, G> { self.0 }
    }

    /// `receipt` is an original of the released group's database at an entry of that group, on the group's own line.
    pub(crate) open spec fn original_in<R, G>(receipt: Receipt<R, G>, released: Released) -> bool {
        &&& !receipt.request_local()
        &&& receipt.basis.database == released.group().owner()
        &&& released.group().start().0 < receipt.basis.version.0 - released.group().line() <= released.group().end().0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, G> Answer<R, G> {
    /// The original receipt of an entry of the released group. A replay, a refusal without a record, a receipt of
    /// another database and a position outside the group are not answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == original_in(receipt, *released),
            out matches Some(answer) ==> answer.receipt_value() == receipt,
    ))]
    pub(crate) fn acknowledged(released: &Released, receipt: Receipt<R, G>) -> Option<Self> {
        let version = receipt.basis.position();
        if !receipt.original_at(released.database().0, version) { return None; }
        let position = version as i128 - released.offset() as i128;
        if position < 0 || position > u64::MAX as i128 || !released.holds(Lsn(position as u64)) { return None; }
        Some(Self(receipt))
    }

    /// The answer of a decision that appended nothing. It names the cut it was judged at, so it waits until this
    /// database's writer acknowledged that cut: before, a caller would learn of a write that may never be stored. A replay is
    /// not such an answer. The receipt comes back when it may not be answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == unappended_spec(receipt.replayed, receipt.basis.database == acknowledged.end().database,
                receipt.basis.version.0, acknowledged.end().version.0),
            (out is Ok) == (!receipt.replayed && receipt.basis.database == acknowledged.end().database
                && receipt.basis.version.0 <= acknowledged.end().version.0),
            out matches Ok(answer) ==> answer.receipt_value() == receipt,
            out matches Err(kept) ==> kept == receipt,
    ))]
    pub(crate) fn unappended(receipt: Receipt<R, G>, acknowledged: &AcknowledgedEnd) -> Result<Self, Receipt<R, G>> {
        if !receipt.replayed && acknowledged.covers(receipt.basis) { Ok(Self(receipt)) } else { Err(receipt) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.receipt_value().replayed))]
    pub(crate) fn replayed(&self) -> bool { self.0.replayed }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.receipt_value().basis.version.0))]
    pub(crate) fn position(&self) -> u64 { self.0.basis.position() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.receipt_value().erasure is Some)))]
    pub(crate) fn has_erasure(&self) -> bool { self.0.erasure.is_some() }

    /// Ends the answer's custody: the receipt goes to its caller.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.receipt_value()))]
    pub(crate) fn into_receipt(self) -> Receipt<R, G> { self.0 }
}

/// Verus area `receipt_evidence` proves when the evidence opens a stored receipt. The type checker alone carries it here.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Answer {
    pub(in crate::pipeline) fn recorded(stored: Recorded<Receipt>, current: &ReceiptsNow) -> rtdb_value::error::Result<Self> {
        stored.answer(current).map(Self)
    }

    /// The stored receipt of the same request, or the one another request left under its key.
    pub(in crate::pipeline) fn retried(
        stored: Recorded<rtdb_tx::transact::RetryVerdict>, current: &ReceiptsNow,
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

#[test]
fn a_stored_receipt_is_held_only_on_the_history_of_this_database() {
    let (own, parent, other) = ([1; 16], [2; 16], [3; 16]);
    let ancestors = [Ancestor { database_id: parent, forked_at: 5 }];
    let end = AcknowledgedEnd { cut: Cut::new(own, 9), ancestors: &ancestors };
    assert!(end.holds(Cut::new(own, 9)));
    assert!(!end.holds(Cut::new(own, 10)));
    assert!(end.holds(Cut::new(parent, 5)), "an inherited receipt keeps the database that issued it");
    assert!(!end.holds(Cut::new(parent, 6)), "the parent decided this after the fork");
    assert!(!end.holds(Cut::new(other, 4)));
    assert!(end.covers(Cut::new(own, 9)) && !end.covers(Cut::new(parent, 5)));
    assert!(end.awaits(Cut::new(own, 10)) && !end.awaits(Cut::new(own, 9)));
    assert!(!end.awaits(Cut::new(other, 10)), "nothing brings a version of another database");
}

#[test]
fn an_inherited_receipt_neither_waits_nor_covers_a_local_judgment() {
    let (own, parent) = ([1; 16], [2; 16]);
    let ancestors = [Ancestor { database_id: parent, forked_at: u64::MAX }];
    let end = AcknowledgedEnd { cut: Cut::new(own, u64::MAX - 1), ancestors: &ancestors };
    for version in [0, u64::MAX - 1, u64::MAX] {
        let inherited = Cut::new(parent, version);
        assert_eq!(end.holds(inherited), version < u64::MAX);
        assert!(!end.covers(inherited) && !end.awaits(inherited));
        let local = Cut::new(own, version);
        assert_eq!(end.covers(local), version < u64::MAX);
        assert_eq!(end.awaits(local), version == u64::MAX);
    }
}
