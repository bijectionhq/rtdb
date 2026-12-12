//! Adapter retry evidence at the prefetched cut.

use super::*;

pub(super) fn read(view: &View<'_>, stored: Option<&StoredReceipt>, log: LogId, retention: std::time::Duration)
    -> Result<Option<RetainedReceipt>>
{
    let Some(stored) = stored else { return Ok(None); };
    if receipt_expired(stored.receipt.system_time, retention, view.meta().witnessed_lo()) {
        return Ok(Some(RetainedReceipt::Expired));
    }
    retained(stored, log).map(Some)
}

/// A stored receipt as the adapter retains it. A receipt whose body was redacted answers only its position.
fn retained(stored: &StoredReceipt, db_log: LogId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let Some(fingerprint) = stored.fingerprint.digest() else { return Ok(RetainedReceipt::Redacted { position }); };
    let head = Head { cut: LogCut { log: db_log, through: position }, time: Some(receipt.system_time) };
    let recorded = receipt.adapter.as_ref().and_then(|evidence| evidence.recorded(head)).ok_or_else(|| crate::ledger::conflicting_key_with(receipt))?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}
