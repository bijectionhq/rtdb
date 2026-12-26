//! A receipt lookup that found nothing, as a value. A decision that appends takes one, so no decision can append for a
//! key it did not look up (`RTDB.System.CommitStep.Judges`).

#[path = "vacant_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod vacant_step;

use std::marker::PhantomData;

use super::super::state::View;
use super::*;

/// The slot of one key had no receipt in the view `'v`. Only [`Slot::read`] makes it.
///
/// A decision ([`super::super::state::Decide`]) is written for every `'v`, and the lifetime is invariant. So it can
/// return only a lookup of the view it was given, and none of another view or of an earlier round.
pub(crate) struct Vacant<'v> {
    anchor: Place,
    namespace: Option<[u8; 32]>,
    key: RetryIdentity,
    view: PhantomData<fn(&'v ()) -> &'v ()>,
}

/// What a view holds in the slot of one key: its receipt, a redacted one included, or nothing.
pub(crate) type Slot<'v, R = Retained<StoredReceipt>> = vacant_step::Lookup<R, Vacant<'v>>;

impl<'v> Slot<'v> {
    /// A lookup that missed a read is an error here, never a vacant slot.
    pub(in crate::transact) fn read(view: &View<'v>, anchor: Place, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Self> {
        Ok(match find_receipt_at(view.reads, anchor, key, namespace)? {
            Some(stored) => Self::Taken(stored),
            None => Self::Vacant(Vacant { anchor, namespace, key: key.clone(), view: PhantomData }),
        })
    }
}

/// One decision looked its key up and found nothing. Only [`Vacant::spend`] makes it, and it is not `Clone`.
///
/// Each prepared append holds one, and a decision that moves to a later head takes its own along. So a decision is prepared
/// from a lookup or from an earlier preparation, and from one of them once.
#[must_use]
pub(crate) struct LookedUp(());

impl<R> Slot<'_, R> {
    pub(in crate::transact) fn taken(self) -> Option<R> {
        vacant_step::taken_receipt(self)
    }
}

#[cfg(test)]
#[test]
fn retaining_a_refusal_is_distinct_from_missing_a_receipt() {
    let withheld: Slot<'_, std::result::Result<u64, u64>> = Slot::Taken(Err(7));
    assert_eq!(withheld.taken(), Some(Err(7)));
    let empty: vacant_step::Lookup<std::result::Result<u64, u64>, ()> = vacant_step::Lookup::Vacant(());
    assert_eq!(vacant_step::taken_receipt(empty), None);
}

impl Vacant<'_> {
    /// Spends the lookup on the decision that `tx` records. `None` when `tx` writes its receipt into another slot.
    pub(in crate::transact) fn spend(self, tx: &ResolvedTransact) -> Option<LookedUp> {
        receipts_step::can_spend(
            self.anchor == tx.anchor(),
            same_slot(self.key.as_bytes(), self.namespace, tx.receipt.key.as_bytes(), tx.receipt_namespace),
        ).then_some(LookedUp(()))
    }

    /// The slot of a record that a test builds without a decision.
    #[cfg(test)]
    pub(in crate::transact) fn assumed(tx: &ResolvedTransact) -> Self {
        Self { anchor: tx.anchor(), namespace: tx.receipt_namespace, key: tx.receipt.key.clone(), view: PhantomData }
    }
}
