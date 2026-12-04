use rtdb_tx::transact::{
    Outcome, Receipt, STORE_BOUND, STORE_CLAIM, STORE_CLOSED_BY_OWN_ERASURE, STORE_OUTSIDE_EARLY,
    STORE_OUTSIDE_LATE,
};
use rtdb_types::{
    Result,
    store::append::{AppendDecision, AppendError, AppendOutcome, AppendReceipt, AppendRefusal},
};

pub fn append_decision(result: Result<Receipt>) -> AppendDecision {
    result.map(append_receipt).map_err(|error| {
        if error.code == STORE_OUTSIDE_EARLY {
            AppendError::OutsideEarly
        } else if error.code == STORE_OUTSIDE_LATE {
            AppendError::OutsideLate
        } else {
            AppendError::Other(error)
        }
    })
}

pub(super) fn append_receipt(receipt: Receipt) -> AppendReceipt {
    let outcome = match receipt.outcome {
        Outcome::Then => AppendOutcome::Then,
        Outcome::Otherwise { failed } => AppendOutcome::Otherwise { failed },
        Outcome::StoreDenied => AppendOutcome::Denied,
        Outcome::StoreWriterClosed { .. } => AppendOutcome::WriterClosed,
        Outcome::Refused { error } => {
            let kind = match error.code.as_str() {
                STORE_CLOSED_BY_OWN_ERASURE => AppendRefusal::OwnErasure,
                STORE_BOUND => AppendRefusal::Bound,
                STORE_CLAIM => AppendRefusal::Claim,
                _ => AppendRefusal::Other,
            };
            AppendOutcome::Refused { error, kind }
        }
    };
    AppendReceipt { key: receipt.key, basis: receipt.basis, reading: receipt.store_reading, outcome }
}
