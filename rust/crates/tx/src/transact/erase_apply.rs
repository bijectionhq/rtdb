use super::*;

impl TransactState {
    pub fn pending_erasure(&self) -> Option<Basis> {
        let key = self.pending_erasure.as_ref()?;
        self.receipts
            .get(&key.namespace)?
            .get(&key.key)
            .map(|stored| stored.receipt.basis)
    }

    pub fn pending_erasure_installation(&self) -> Option<(Basis, InstalledReceipt)> {
        let key = self.pending_erasure.as_ref()?;
        let stored = self.receipts.get(&key.namespace)?.get(&key.key)?;
        Some((stored.receipt.basis, stored.installed?))
    }

    pub fn arm_erasure(&mut self, basis: Basis, unreadable_by: Timestamp) -> Result<()> {
        let key = self.pending_erasure.as_ref().ok_or_else(invalid_record)?;
        let receipt = &mut self
            .receipts
            .get_mut(&key.namespace)
            .and_then(|receipts| receipts.get_mut(&key.key))
            .ok_or_else(invalid_record)?
            .receipt;
        if receipt.basis != basis || receipt.erasure != Some(Erasure::Pending) {
            return Err(invalid_record());
        }
        receipt.erasure = Some(Erasure::Armed { unreadable_by });
        self.pending_erasure = None;
        Ok(())
    }
}

pub(super) fn erasure_pending() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb/erasure-pending",
        "The erase receipt is waiting for durable key retirement",
    )
}
