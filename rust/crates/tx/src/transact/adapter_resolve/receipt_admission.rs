//! Adapter retry evidence at the prefetched cut.

#[path = "receipt_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_admission_step;
#[path = "receipt_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

use super::*;

pub(in crate::transact) fn retry_adapter<S: std::borrow::Borrow<adapter::Submit>>(
    cut: Cut, meta: &rtdb_fold_persisted::history::DbHead, request: &GuardedWriteOf<S>,
    stored: crate::transact::receipts::Retained<StoredReceipt>, configured_retention: std::time::Duration,
) -> Result<Receipt> {
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let submit = adapter.submit.borrow();
    let retention = adapter_receipt_retention(configured_retention, meta.readable_window());
    let retained = retained_row(stored.at_floor(&request.key, retention, meta.witnessed_lower()))?;
    let compared = check_slot(cut, adapter, &request.key).and_then(|()| {
        SubmitJudge::compare_receipt(Some(retained), adapter.work.as_ref(), || crate::adapter::ordered_fingerprint(adapter, submit))
    });
    match compared {
        Ok(Some(original)) => Ok(original.into_replay()),
        Err(refusal) => Ok(answer(&request.key, cut, Evidence::Unrecorded(refusal))),
        Ok(None) => Err(invalid_record()),
    }
}

/// What the judge compares of a row at the floor of its retention.
fn retained_row(row: crate::transact::receipts::Retained<StoredReceipt>) -> Result<RetainedReceipt<Receipt>> {
    use crate::transact::receipts::Retained;
    match row {
        Retained::Expired { .. } => Ok(RetainedReceipt::Expired),
        // A row whose body a family erase redacted answers its position only (`spec/erasure.allium`).
        Retained::Redacted { position, .. } => Ok(RetainedReceipt::Redacted { position: Version(position) }),
        Retained::Body(stored) => retained(stored),
    }
}

/// Pass the validated commit image through the judge to its matching request.
fn retained(stored: StoredReceipt) -> Result<RetainedReceipt<Receipt>> {
    let receipt = &stored.receipt;
    if receipt.adapter.is_none() {
        return Err(crate::transact::receipts::conflicting_key());
    }
    crate::transact::outcome::check_adapter_receipt(receipt)?;
    Ok(RetainedReceipt::Comparable { fingerprint: stored.fingerprint, recorded: stored.receipt })
}

pub(super) fn check_slot<S: std::borrow::Borrow<adapter::Submit>>(cut: Cut, adapter: &AdapterSubmissionOf<S>, key: &RetryIdentity) -> std::result::Result<(), Refusal> {
    check_seat(cut, &adapter.principal, adapter.submit.borrow(), key)
}

/// [`check_slot`] of a request, or of what a record keeps of one.
pub(super) fn check_seat(cut: Cut, principal: &[u8; 32], submit: &adapter::Submit, key: &RetryIdentity) -> std::result::Result<(), Refusal> {
    use receipt_step::Seat;
    let log = LogId::of(cut.basis.database);
    let same_history = !receipt_admission_step::wrong_log(submit.database_id, log.bytes());
    match receipt_step::seat(same_history, same_history && is_own_key(principal, submit, key)) {
        Seat::ForeignHistory => {
            let (log, through, time) = receipt_admission_step::regressed_head(log, cut.basis.version(), cut.system_time);
            Err(Refusal::HistoryRegressed { head: Head { cut: LogCut { log, through }, time } })
        }
        Seat::WrongKey => Err(Refusal::EvidenceUnavailable),
        Seat::Matched => Ok(()),
    }
}

/// Whether `key` is the receipt key of `submit` under `principal`.
fn is_own_key(principal: &[u8; 32], submit: &adapter::Submit, key: &RetryIdentity) -> bool {
    let expected = rtdb_submit::submit::receipt_key(principal, &submit.retry_key);
    receipt_admission_step::matches_slot(
        matches!(&expected, RetryIdentity::Bounded(_)), expected.as_bytes(),
        matches!(key, RetryIdentity::Bounded(_)), key.as_bytes(),
    )
}

#[cfg(test)]
#[test]
fn retry_seats_compare_the_lifetime_every_byte_and_the_whole_log() {
    use receipt_admission_step::{matches_slot, regressed_head, wrong_log};
    let word = [7u8; 64];
    for bounded in [false, true] {
        assert!(matches_slot(bounded, &word, bounded, &word));
        assert!(!matches_slot(bounded, &word, !bounded, &word));
        assert!(!matches_slot(bounded, &word[..63], bounded, &word));
        assert!(!matches_slot(bounded, &word, bounded, &word[..63]));
        for i in 0..word.len() {
            let mut other = word;
            other[i] ^= 1;
            assert!(!matches_slot(bounded, &word, bounded, &other));
        }
    }
    let log = [4u8; 32];
    assert!(!wrong_log(log, log));
    for i in 0..log.len() {
        let mut other = log;
        other[i] ^= 1;
        assert!(wrong_log(other, log));
    }
    assert_eq!(regressed_head(log, u64::MAX, -1), (log, u64::MAX, Some(-1)));
}

#[cfg(test)]
#[test]
fn history_precedes_key_comparison() {
    use receipt_step::{Seat, seat};
    assert!(matches!(seat(false, false), Seat::ForeignHistory));
    assert!(matches!(seat(false, true), Seat::ForeignHistory));
    assert!(matches!(seat(true, false), Seat::WrongKey));
    assert!(matches!(seat(true, true), Seat::Matched));
}
