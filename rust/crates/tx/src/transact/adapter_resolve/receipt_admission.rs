//! Adapter retry evidence at the prefetched cut.

use super::*;

pub(in crate::transact) fn retry_adapter(
    cut: Cut, meta: &rtdb_fold_persisted::history::DbHead, request: &GuardedWrite,
    stored: &crate::transact::receipts::Retained<StoredReceipt>, configured_retention: std::time::Duration,
) -> Result<Receipt> {
    use crate::transact::receipts::Retained;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let submit = &adapter.submit;
    let log = LogId::of(rtdb_value::coord::DatabaseId(cut.basis.database_id()));
    let retention = adapter_receipt_retention(configured_retention, meta.readable_window());
    let retained = match stored.as_ref() {
        row if row.expired(&request.key, retention, meta.effective_retry_floor()) => RetainedReceipt::Expired,
        Retained::Expired { .. } => RetainedReceipt::Expired,
        // A row whose body a family erase redacted answers its position only (`spec/erasure.allium`).
        Retained::Redacted { position, .. } => RetainedReceipt::Redacted { position: Version(position) },
        Retained::Body(stored) => retained(stored, log)?,
    };
    let compared = check_slot(cut, adapter, &request.key).and_then(|()| {
        SubmitJudge::compare_receipt(Some(retained), adapter.work.as_ref(), || crate::adapter::ordered_fingerprint(adapter, submit, request.client_admission_digest()))
    });
    match compared {
        Ok(Some(_)) => match stored {
            Retained::Body(stored) => Ok(replay(&stored.receipt)),
            Retained::Redacted { .. } | Retained::Expired { .. } => Err(invalid_record()),
        },
        Err(refusal) => Ok(answer(&request.key, cut, Evidence::Unrecorded(refusal))),
        Ok(None) => Err(invalid_record()),
    }
}

/// A stored receipt body as the adapter retains it. A redacted row has no body and answers its position only.
fn retained(stored: &StoredReceipt, db_log: LogId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let fingerprint = stored.fingerprint;
    let head = Head { cut: LogCut { log: db_log, through: position }, time: Some(receipt.system_time) };
    let evidence = receipt.adapter.clone().or_else(|| retired_sources_evidence(receipt));
    let recorded = evidence.and_then(|evidence| evidence.recorded(head)).ok_or_else(crate::transact::receipts::conflicting_key)?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}

/// The adapter evidence of the firing gate's frameless `ReactionSourcesRetired` refusal, decided from the stored
/// receipt alone: it records no frame, so its stored receipt carries no adapter evidence, and every answer site (the
/// fresh answer, an exact retry and each `TxStatus`) projects it here without storing it.
pub fn retired_sources_evidence(receipt: &Receipt) -> Option<Evidence> {
    match (&receipt.adapter, &receipt.outcome) {
        (None, Outcome::Refused { error })
            if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired)) =>
        {
            Some(Evidence::Refused(Refusal::Reaction(Box::new(error.clone()))))
        }
        _ => None,
    }
}

pub(super) fn check_slot(cut: Cut, adapter: &AdapterSubmission, key: &RetryIdentity) -> std::result::Result<(), Refusal> {
    let log = LogId::of(cut.basis.database);
    let submit = &adapter.submit;
    if submit.database_id != log.bytes() {
        return Err(Refusal::HistoryRegressed { head: Head { cut: LogCut { log, through: cut.basis.version() }, time: Some(cut.system_time) } });
    }
    if crate::adapter::submission_key(&adapter.principal, &submit.retry_key, adapter.publication_manifest) != *key {
        return Err(Refusal::EvidenceUnavailable);
    }
    Ok(())
}
