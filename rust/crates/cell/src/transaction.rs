mod native_request;
pub use native_request::native_transaction;

use rtdb_tx::transact::{Erasure, FundedReceipt, Outcome, Receipt, STORE_DENIAL_COMMITTED};
use rtdb_types::{Anomaly, transaction_api::{DecisionClockEvidence, NativeOutcome, NativeReceipt}};

pub fn native_receipt(receipt: Receipt) -> NativeReceipt {
    let outcome = match receipt.outcome {
        Outcome::Then => NativeOutcome::Then,
        Outcome::Otherwise { failed } => NativeOutcome::Otherwise { failed },
        Outcome::Refused { error } => NativeOutcome::Refused(error),
        Outcome::StoreWriterClosed { .. } => NativeOutcome::Refused(Anomaly::fault(
            "rtdb.store/writer-close", "Read this disposition through the Store writer fence interface",
        )),
        Outcome::StoreDenied => NativeOutcome::Refused(Anomaly::fault(
            STORE_DENIAL_COMMITTED, "Read this denial through the Store append interface",
        )),
    };
    NativeReceipt {
        key: receipt.key,
        basis: receipt.basis,
        system_time: receipt.system_time,
        outcome,
        replayed: receipt.replayed,
        unreadable_by: match receipt.erasure {
            Some(Erasure::Armed { unreadable_by }) => Some(unreadable_by),
            _ => None,
        },
    }
}

pub fn decision_clock_evidence(receipt: FundedReceipt) -> DecisionClockEvidence {
    DecisionClockEvidence {
        booking: receipt.booking(),
        predecessor: receipt.predecessor(),
        reading: receipt.reading(),
        before: receipt.before(),
    }
}

#[cfg(test)]
#[test]
fn native_receipt_keeps_an_armed_erase_deadline_and_the_applied_basis() {
    let basis = rtdb_types::rtdb_v1::Basis::new([2; 16], 9);
    let time = rtdb_types::Timestamp(50);
    let receipt = native_receipt(Receipt {
        key: vec![3; 16],
        basis,
        system_time: time,
        outcome: Outcome::Then,
        replayed: true,
        erasure: Some(Erasure::Armed { unreadable_by: rtdb_types::Timestamp(60) }),
        decision_clock: None,
        store_reading: None,
        adapter: None,
    });
    assert_eq!(receipt.basis, basis);
    assert_eq!(receipt.system_time, time);
    assert_eq!(receipt.unreadable_by, Some(rtdb_types::Timestamp(60)));
    assert!(matches!(receipt.outcome, NativeOutcome::Then));
    assert!(receipt.replayed);
}
