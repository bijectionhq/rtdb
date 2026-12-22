//! A receipt lookup that found nothing, as a value. A decision that appends takes one, so no decision can append for a
//! key it did not look up (`RTDB.System.CommitStep.Judges`).

use std::marker::PhantomData;

use super::super::state::View;
use super::*;

/// The slot of one key had no receipt in the view `'v`. Only [`Slot::read`] makes it.
///
/// [`super::super::state::prepare`] runs a decision for every `'v`, and the lifetime is invariant. So a decision can
/// return only a lookup of the view it was given, and none of another view or of an earlier round.
pub(crate) struct Vacant<'v> {
    anchor: Place,
    namespace: Option<[u8; 32]>,
    key: RetryIdentity,
    view: PhantomData<fn(&'v ()) -> &'v ()>,
}

/// What a view holds in the slot of one key: its receipt, a redacted one included, or nothing.
pub(crate) enum Slot<'v, R = Retained<StoredReceipt>> {
    Taken(R),
    Vacant(Vacant<'v>),
}

impl<'v> Slot<'v> {
    /// A lookup that missed a read is an error here, never a vacant slot.
    pub(in crate::transact) fn read(view: &View<'v>, anchor: Place, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Result<Self> {
        Ok(match find_receipt_at(view.reads, anchor, key, namespace)? {
            Some(stored) => Self::Taken(stored),
            None => Self::Vacant(Vacant { anchor, namespace, key: key.clone(), view: PhantomData }),
        })
    }
}

impl<R> Slot<'_, R> {
    pub(in crate::transact) fn taken(self) -> Option<R> {
        match self {
            Self::Taken(stored) => Some(stored),
            Self::Vacant(_) => None,
        }
    }
}

impl Vacant<'_> {
    /// Whether `tx` writes its receipt into this slot.
    pub(in crate::transact) fn is_slot_of(&self, tx: &ResolvedTransact) -> bool {
        self.anchor == tx.anchor()
            && same_slot(self.key.as_bytes(), self.namespace, tx.receipt.key.as_bytes(), tx.receipt_namespace)
    }

    /// The slot of a record that a test builds without a decision.
    #[cfg(test)]
    pub(in crate::transact) fn assumed(tx: &ResolvedTransact) -> Self {
        Self { anchor: tx.anchor(), namespace: tx.receipt_namespace, key: tx.receipt.key.clone(), view: PhantomData }
    }
}
