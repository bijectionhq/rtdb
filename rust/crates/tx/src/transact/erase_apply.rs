use rtdb_fold_persisted::meta::FoldMetaView;
use super::*;

use rtdb_reclaim::erase::{
    arm::{RecordEraseRefusal, admit_erase_recorded},
    receipt::settle_pending,
};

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
    pub fn arm_erasure(&mut self, at: u64, ledger_at: u64, masked_through: u64) -> Result<()> {
        self.admit_recorded_erase(at, ledger_at, masked_through)?;
        self.pending_erasure = None;
        Ok(())
    }

    pub fn admit_recorded_erase(&self, at: u64, ledger_at: u64, masked_through: u64) -> Result<rtdb_reclaim::erase::arm::RecordedErase> {
        let pending = self.pending_erasure.as_ref().map(|pending| {
            let receipt = &pending.receipt.receipt;
            (receipt.basis.position(), receipt.erasure)
        });
        let database = rtdb_types::adapter::log_database_id(self.cut().basis.database_id());
        admit_erase_recorded(database, at, ledger_at, masked_through, pending).map_err(|refusal| match refusal {
            RecordEraseRefusal::WrongPosition => crate::replay::invalid("An erase is recorded where no erase receipt is pending"),
            RecordEraseRefusal::InvalidReceipt => invalid_record(),
            RecordEraseRefusal::Unmasked => crate::replay::invalid("An erase acknowledgement requires a masking mark covering its ledger entry"),
        })
    }

    /// A stored erase receipt as of this fold: armed once its erase is no longer pending, under its legal deadline.
    pub(super) fn settle_erasure(&self, mut receipt: Receipt) -> Receipt {
        let meta = &self.head().meta;
        receipt.erasure = settle_pending(receipt.erasure, receipt.basis, self.pending_erasure(), |at| meta.erase_by(at));
        receipt
    }
}
