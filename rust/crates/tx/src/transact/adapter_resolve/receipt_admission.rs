//! Adapter retry evidence at the prefetched cut.

#[path = "receipt_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_admission_step;
#[path = "receipt_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_step;

use super::*;

pub(in crate::transact) fn retry_adapter(
    cut: Cut, meta: &rtdb_fold_persisted::history::DbHead, request: &GuardedWrite,
    stored: crate::transact::receipts::Retained<StoredReceipt>, configured_retention: std::time::Duration,
) -> Result<Receipt> {
    use crate::transact::receipts::Retained;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let submit = &adapter.submit;
    let retention = adapter_receipt_retention(configured_retention, meta.readable_window());
    let retained = match stored.at_floor(&request.key, retention, meta.witnessed_lower()) {
        Retained::Expired { .. } => RetainedReceipt::Expired,
        // A row whose body a family erase redacted answers its position only (`spec/erasure.allium`).
        Retained::Redacted { position, .. } => RetainedReceipt::Redacted { position: Version(position) },
        Retained::Body(stored) => retained(stored)?,
    };
    let compared = check_slot(cut, adapter, &request.key).and_then(|()| {
        SubmitJudge::compare_receipt(Some(retained), adapter.work.as_ref(), || crate::adapter::ordered_fingerprint(adapter, submit, request.client_admission_digest()))
    });
    match compared {
        Ok(Some(original)) => Ok(original.into_replay()),
        Err(refusal) => Ok(answer(&request.key, cut, Evidence::Unrecorded(refusal))),
        Ok(None) => Err(invalid_record()),
    }
}

/// Pass the validated commit image through the judge to its matching request.
fn retained(stored: StoredReceipt) -> Result<RetainedReceipt<Receipt>> {
    let receipt = &stored.receipt;
    if !receipt_step::comparable(receipt.adapter.is_some(), receipt.sources_retired()) {
        return Err(crate::transact::receipts::conflicting_key());
    }
    crate::transact::outcome::check_adapter_receipt(receipt)?;
    Ok(RetainedReceipt::Comparable { fingerprint: stored.fingerprint, recorded: stored.receipt })
}

fn retirement(error: &Anomaly) -> bool {
    error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired))
}

impl Receipt {
    pub(in crate::transact) fn sources_retired(&self) -> bool {
        self.frameless_refusal().is_some_and(retirement)
    }

    /// Only the firing gate's frameless refusal needs derived evidence.
    /// Answer it from the stored outcome on the first reply and every retry.
    pub fn into_answer(self) -> Self {
        self.project_answer(|error| retirement(error).then(|| Refusal::Reaction(Box::new(error.clone()))))
    }
}

pub(super) fn check_slot(cut: Cut, adapter: &AdapterSubmission, key: &RetryIdentity) -> std::result::Result<(), Refusal> {
    check_seat(cut, &adapter.principal, &adapter.submit, key)
}

/// [`check_slot`] of a request, or of what a record keeps of one.
pub(super) fn check_seat(cut: Cut, principal: &[u8; 32], submit: &adapter::Submit, key: &RetryIdentity) -> std::result::Result<(), Refusal> {
    use receipt_step::Seat;
    let log = LogId::of(cut.basis.database);
    let same_history = !receipt_admission_step::wrong_log(submit.database_id, log.bytes());
    let same_key = same_history && {
        let expected = rtdb_typed::submit::receipt_key(principal, &submit.retry_key);
        receipt_admission_step::matches_slot(
            matches!(&expected, RetryIdentity::Bounded(_)), expected.as_bytes(),
            matches!(key, RetryIdentity::Bounded(_)), key.as_bytes(),
        )
    };
    match receipt_step::seat(same_history, same_key) {
        Seat::ForeignHistory => {
            let (log, through, time) = receipt_admission_step::regressed_head(log, cut.basis.version(), cut.system_time);
            Err(Refusal::HistoryRegressed { head: Head { cut: LogCut { log, through }, time } })
        }
        Seat::WrongKey => Err(Refusal::EvidenceUnavailable),
        Seat::Matched => Ok(()),
    }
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
fn history_precedes_key_comparison_and_retirement_is_the_only_frameless_exception() {
    use receipt_step::{Seat, comparable, seat};
    assert!(matches!(seat(false, false), Seat::ForeignHistory));
    assert!(matches!(seat(false, true), Seat::ForeignHistory));
    assert!(matches!(seat(true, false), Seat::WrongKey));
    assert!(matches!(seat(true, true), Seat::Matched));
    assert!(!comparable(false, false));
    assert!(comparable(false, true));
    assert!(comparable(true, false));
}
