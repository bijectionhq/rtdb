use super::*;

use rtdb_index::fold_meta::EraseBy;

impl TransactState {
    pub fn pending_erasure(&self) -> Option<Basis> {
        self.pending_erasure.as_ref().map(|pending| pending.receipt.receipt.basis)
    }

    /// The unscoped transaction key of the pending erase, under which the adapter records what it erased.
    pub fn pending_erasure_key(&self) -> Option<&[u8]> {
        self.pending_erasure.as_ref().filter(|pending| pending.key.namespace.is_none()).map(|pending| pending.key.key.as_slice())
    }

    pub fn pending_erasure_installation(&self) -> Option<(Basis, InstalledReceipt)> {
        let pending = self.pending_erasure.as_ref()?;
        Some((pending.receipt.receipt.basis, pending.receipt.installed?))
    }

    /// Folds the `EraseRecorded` that arms the pending erase's receipt. Its `rtdb$receipts` row keeps the `Pending` it
    /// committed with: [`Self::settle_erasure`] reads it as armed from here on.
    pub fn arm_erasure(&mut self, basis: Basis) -> Result<()> {
        let pending = self.pending_erasure.as_ref().ok_or_else(invalid_record)?;
        if pending.receipt.receipt.basis != basis || pending.receipt.receipt.erasure != Some(Erasure::Pending) {
            return Err(invalid_record());
        }
        self.pending_erasure = None;
        Ok(())
    }

    /// A stored erase receipt as of this fold: armed once its erase is no longer pending, under its legal deadline.
    pub(super) fn settle_erasure(&self, mut receipt: Receipt) -> Receipt {
        if receipt.erasure == Some(Erasure::Pending) && self.pending_erasure() != Some(receipt.basis) {
            receipt.erasure = Some(Erasure::Armed { unreadable_by: erasure_deadline(&self.head().meta, receipt.basis.position()) });
        }
        receipt
    }
}

/// The δ_e an erase receipt at `position` is armed under; one whose deadline has passed is unreadable already.
fn erasure_deadline(meta: &FoldMeta, position: u64) -> Timestamp {
    // A timed erase's receipt follows its record by one position.
    [position, position.saturating_sub(1)].into_iter()
        .find_map(|at| match meta.erasure().erase_by(at) {
            EraseBy::Due(deadline) => Some(deadline),
            EraseBy::Passed | EraseBy::Unknown => None,
        })
        .unwrap_or(Timestamp::MIN)
}
