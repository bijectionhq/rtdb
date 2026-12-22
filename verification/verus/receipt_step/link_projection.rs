// Projections of `admit_receipt_step` and `finish_receipt_step` onto `RTDB.Cell.ReceiptRace.{admitStep, finishStep}`
// for `verification/rtdb/link` (`areas/receipt_step`). A receipt is projected to whether it is held, whether it is
// of this request (the model's fingerprint 0, another request's 1), and its recorded outcome, if finished.
use crate::production::{
    ExistingReceipt, FinishReceiptStep, ReceiptAdmissionStep, admit_receipt_step, finish_receipt_step,
};
use vstd::prelude::*;

verus! {

/// `admitStep`, coded: 0 dispatch, 1 expired, 2 skewed, 3 conflict, 4 replay of the recorded outcome.
// lean-link: receipt_step = RTDB.Cell.ReceiptRace.admitStep
pub open spec fn admission_code(
    issued_at: int, now: int, max_skew: int, watermark: int,
    present: bool, same: bool, finished: bool, recorded: int,
) -> (int, int) {
    if issued_at <= watermark { (1, 0) }
    else if now + max_skew < issued_at { (2, 0) }
    else if !present { (0, 0) }
    else if !same { (3, 0) }
    else if finished { (4, recorded) }
    else { (0, 0) }
}

/// `finishStep`, coded: 0 recorded (own outcome), 1 replay of the winner, 2 conflict, 3 unavailable.
// lean-link: receipt_step = RTDB.Cell.ReceiptRace.finishStep
pub open spec fn finish_code(
    dispatched: int, applied: bool, present: bool, same: bool, finished: bool, recorded: int,
) -> (int, int) {
    if applied { (0, dispatched) }
    else if !present { (3, 0) }
    else if !same { (2, 0) }
    else if finished { (1, recorded) }
    else { (3, 0) }
}

pub fn receipt_admission_projects_to_the_link(
    issued_at: i64, now: i64, max_skew: i64, watermark: i64,
    present: bool, same: bool, finished: bool, recorded: u64,
) {
    let record = ExistingReceipt { fingerprint_matches: same, outcome: if finished { Some(recorded) } else { None } };
    let existing = if present { Some(&record) } else { None };
    let step = admit_receipt_step(issued_at, now, max_skew, watermark, existing);
    let ghost observed = match step {
        ReceiptAdmissionStep::Dispatch => (0int, 0int),
        ReceiptAdmissionStep::Expired => (1int, 0int),
        ReceiptAdmissionStep::FutureSkew => (2int, 0int),
        ReceiptAdmissionStep::Conflict => (3int, 0int),
        ReceiptAdmissionStep::Replay(outcome) => (4int, outcome as int),
    };
    assert(observed == admission_code(issued_at as int, now as int, max_skew as int, watermark as int,
        present, same, finished, recorded as int));
}

pub fn receipt_finish_projects_to_the_link(
    dispatched: u64, applied: bool, present: bool, same: bool, finished: bool, recorded: u64,
) {
    let record = ExistingReceipt { fingerprint_matches: same, outcome: if finished { Some(recorded) } else { None } };
    let held = if present { Some(&record) } else { None };
    let step = finish_receipt_step(dispatched, applied, held);
    let ghost observed = match step {
        FinishReceiptStep::Recorded(outcome) => (0int, outcome as int),
        FinishReceiptStep::ReplayWinner(outcome) => (1int, outcome as int),
        FinishReceiptStep::Conflict => (2int, 0int),
        FinishReceiptStep::Unavailable => (3int, 0int),
    };
    assert(observed == finish_code(dispatched as int, applied, present, same, finished, recorded as int));
}

}
