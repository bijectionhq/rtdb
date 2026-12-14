//! Adapter retry evidence at the prefetched cut.

use super::*;

pub(in crate::transact) fn retry_adapter(
    cut: Cut, meta: &rtdb_fold_persisted::history::DbHead, request: &GuardedWrite, stored: &StoredReceipt,
    configured_retention: std::time::Duration,
) -> Result<Receipt> {
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let submit = &adapter.submit;
    let log = LogId::of(rtdb_value::coord::DatabaseId(cut.basis.database_id()));
    let retention = adapter_receipt_retention(configured_retention, meta.readable_window());
    let retained = if receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo()) {
        RetainedReceipt::Expired
    } else {
        retained(stored, log)?
    };
    let compared = if submit.database_id != log.bytes() {
        Err(Refusal::HistoryRegressed { head: Head { cut: LogCut { log, through: cut.basis.version() }, time: Some(cut.system_time) } })
    } else if crate::adapter::submission_key(&adapter.principal, &submit.retry_key, adapter.publication_manifest) != request.key {
        Err(Refusal::EvidenceUnavailable)
    } else {
        SubmitJudge::compare_receipt(Some(retained), adapter.work.as_ref(), || crate::adapter::ordered_fingerprint(adapter, submit, request.client_admission_digest())
            .map(|digest| adapter.visibility.bind_submit_fingerprint(digest)))
    };
    match compared {
        Ok(Some(_)) => Ok(replay(&stored.receipt)),
        Err(refusal) => Ok(answer(&request.key, cut, Evidence::Unrecorded(refusal))),
        Ok(None) => Err(invalid_record()),
    }
}

/// A stored receipt as the adapter retains it. A receipt whose body was redacted answers only its position.
fn retained(stored: &StoredReceipt, db_log: LogId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let Some(fingerprint) = stored.fingerprint.digest() else { return Ok(RetainedReceipt::Redacted { position }); };
    let head = Head { cut: LogCut { log: db_log, through: position }, time: Some(receipt.system_time) };
    let recorded = receipt.adapter.as_ref().and_then(|evidence| evidence.recorded(head)).ok_or_else(crate::transact::receipts::conflicting_key)?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}
