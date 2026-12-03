use super::*;

/// The `rtdb$receipts` row an armed erase receipt replaces its pending one with. The holder
/// writes it as an ordinary update in its next batch; nothing else reads the pending row.
pub struct ReceiptUpdate {
    pub table: TableRef,
    pub iid: rtdb_types::Iid,
    pub cells: StructFields<Value>,
}

impl TransactState {
    pub fn pending_erasure(&self) -> Option<Basis> {
        self.pending_erasure.as_ref().map(|pending| pending.receipt.receipt.basis)
    }

    pub fn pending_erasure_installation(&self) -> Option<(Basis, InstalledReceipt)> {
        let pending = self.pending_erasure.as_ref()?;
        Some((pending.receipt.receipt.basis, pending.receipt.installed?))
    }

    pub fn arm_erasure(&mut self, basis: Basis, unreadable_by: Timestamp) -> Result<ReceiptUpdate> {
        let pending = self.pending_erasure.as_ref().ok_or_else(invalid_record)?;
        if pending.receipt.receipt.basis != basis || pending.receipt.receipt.erasure != Some(Erasure::Pending) {
            return Err(invalid_record());
        }
        let mut armed = pending.receipt.clone();
        armed.receipt.erasure = Some(Erasure::Armed { unreadable_by });
        let namespace = pending.key.namespace;
        let iid = rtdb_temporal::time_map::receipt_iid(namespace, &armed.receipt.key);
        let cells = StructFields::from([
            ("_id".into(), Value::Binary(iid.0.to_vec())),
            (holder::RECEIPT_COLUMN.into(), Value::Binary(armed.encode()?)),
        ]);
        self.pending_erasure = None;
        Ok(ReceiptUpdate { table: receipts_table(), iid, cells })
    }
}

pub(super) fn erasure_pending() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb/erasure-pending",
        "The erase receipt is waiting for durable key retirement",
    )
}
