use std::sync::Arc;

mod custody_command;
mod native_request;
pub use custody_command::custody_command;
pub use native_request::native_transaction;

use rtdb_tx::transact::{FundedReceipt, Guard, Op, Receipt, Transact, Window, STORE_DENIAL_COMMITTED};
use {rtdb_reclaim::erase::settlement::Erasure, rtdb_tx::transaction_api::settlement::Outcome};
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, position::WireBasis as Basis},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_tx::{adapter_request::Evidence, transaction_api::{AppointmentEvidence, DecisionClockEvidence, NativeOutcome, NativeReceipt, NativeTxStatus}},
    rtdb_keys::claims::Claim,
    rtdb_fold_persisted::scoped_hold::ScopedHoldCommand,
};

/// The settled transaction observed through the cell's writer port.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    pub erasure: Option<Erasure>,
    pub store_reading: Option<Timestamp>,
    pub adapter: Option<Evidence>,
    decision_clock: Option<FundedReceipt>,
}

impl From<Receipt> for OrderedReceipt {
    fn from(receipt: Receipt) -> Self {
        let Receipt { key, basis, system_time, outcome, replayed, erasure, store_reading, adapter, decision_clock } = receipt;
        Self { key, basis, system_time, outcome, replayed, erasure, store_reading, adapter, decision_clock }
    }
}

impl OrderedReceipt {
    pub fn into_kernel_receipt(self) -> Receipt {
        let Self { key, basis, system_time, outcome, replayed, erasure, store_reading, adapter, decision_clock } = self;
        Receipt { key, basis, system_time, outcome, replayed, erasure, store_reading, adapter, decision_clock }
    }
}

pub fn native_receipt(receipt: OrderedReceipt) -> NativeReceipt {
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

fn decision_clock_evidence(receipt: FundedReceipt) -> DecisionClockEvidence {
    DecisionClockEvidence {
        booking: receipt.booking(),
        predecessor: receipt.predecessor(),
        reading: receipt.reading(),
        before: receipt.before(),
    }
}

pub fn native_status(
    receipt: OrderedReceipt, decision_owner: Option<[u8; 32]>, appointment_owner: Option<[u8; 32]>,
) -> NativeTxStatus {
    if receipt.decision_clock.is_some_and(FundedReceipt::is_appointment) {
        return native_appointment_status(receipt, appointment_owner);
    }
    let decision_clock = receipt.decision_clock
        .filter(|offer| decision_owner.is_some_and(|owner| offer.belongs_to(owner)))
        .map(decision_clock_evidence);
    NativeTxStatus::Ordinary { receipt: native_receipt(receipt), decision_clock }
}

pub fn native_appointment_status(receipt: OrderedReceipt, owner: Option<[u8; 32]>) -> NativeTxStatus {
    let Some(offer) = receipt.decision_clock.filter(|offer| {
        offer.is_appointment() && owner.is_some_and(|owner| offer.belongs_to(owner))
    }) else {
        return NativeTxStatus::UnknownAppointment;
    };
    let (Some(cut), Some(log)) = (offer.appointment_cut(), offer.appointment_log_cutoff()) else {
        return NativeTxStatus::UnsupportedAppointment;
    };
    let evidence = AppointmentEvidence {
        booking: offer.booking(),
        basis: cut.basis,
        reading: offer.reading(),
        decision_before: offer.before(),
        log,
    };
    NativeTxStatus::Appointment { receipt: native_receipt(receipt), evidence }
}

/// An owned request to the cell's ordered writer.
#[derive(Clone)]
pub struct OrderedTransaction(Transact);

impl From<Transact> for OrderedTransaction {
    fn from(request: Transact) -> Self {
        Self(request)
    }
}

impl OrderedTransaction {
    pub fn from_native(request: rtdb_tx::transaction_api::request::Transact, memory: Arc<MemoryReservation>) -> Result<Self> {
        let transaction = native_transaction(request, memory);
        if transaction.uses_reviewed_custody() {
            return Err(rtdb_tx::transaction_api::branches_retired());
        }
        Ok(Self(transaction))
    }

    pub fn scoped_hold(command: ScopedHoldCommand, memory: Arc<MemoryReservation>) -> Self {
        let mut request = Transact::scoped_hold(command);
        request.request_memory = Some(memory);
        Self(request)
    }

    pub fn ordinary(&self) -> Result<()> {
        if self.0.contains_response_release() {
            return Err(crate::custody_retirement::release_unavailable());
        }
        Ok(())
    }

    pub fn encode_peer(&self) -> Result<Vec<u8>> {
        rtdb_tx::transact::peer::encode(&self.0)
    }

    pub fn decode_peer(bytes: &[u8]) -> Result<Self> {
        rtdb_tx::transact::peer::decode(bytes).map(Self)
    }

    pub fn into_kernel_request(self) -> Transact {
        self.0
    }
}

/// Effects materialized against one admitted read and ready for writer submission.
pub struct ResolvedEffects(Vec<Op>);

impl From<Vec<Op>> for ResolvedEffects {
    fn from(ops: Vec<Op>) -> Self {
        Self(ops)
    }
}

impl ResolvedEffects {
    pub fn guarded(self, key: Vec<u8>, claim: Claim, fingerprint: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<OrderedTransaction> {
        let mut request = Transact {
            key, require: Vec::new(), window: Window::default(), guards: vec![Guard::Unchanged(claim)], ops: self.0,
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: Some(fingerprint), request_memory: None, anchor: Default::default(),
        };
        let bytes = request.canonical_request()?.as_bytes().len();
        request.request_memory = Some(memory.reserve(bytes)?);
        Ok(request.into())
    }
}

#[cfg(test)]
#[test]
fn native_receipt_keeps_an_armed_erase_deadline_and_the_applied_basis() {
    let basis = rtdb_value::position::WireBasis::new([2; 16], 9);
    let time = rtdb_value::timestamp::Timestamp(50);
    let receipt = native_receipt(Receipt {
        key: vec![3; 16],
        basis,
        system_time: time,
        outcome: Outcome::Then,
        replayed: true,
        erasure: Some(Erasure::Armed { unreadable_by: rtdb_value::timestamp::Timestamp(60) }),
        decision_clock: None,
        store_reading: None,
        adapter: None,
    }.into());
    assert_eq!(receipt.basis, basis);
    assert_eq!(receipt.system_time, time);
    assert_eq!(receipt.unreadable_by, Some(rtdb_value::timestamp::Timestamp(60)));
    assert!(matches!(receipt.outcome, NativeOutcome::Then));
    assert!(receipt.replayed);
}
