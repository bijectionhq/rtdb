use std::sync::Arc;

mod native_request;
pub use native_request::native_transaction;

use rtdb_tx::transact::{FundedReceipt, Guard, Op, Receipt, Transact, Window, STORE_DENIAL_COMMITTED};
use rtdb_tx::transaction_api::request::Anchor;
use {rtdb_reclaim::erase::settlement::Erasure, rtdb_tx::transaction_api::settlement::Outcome};
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::Cut as Basis},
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

/// An owned request to the cell's ordered writer, with the anchor a native client named for it, which the database's
/// writer turns into its place.
#[derive(Clone)]
pub struct OrderedTransaction(Transact, Option<Anchor>);

impl From<Transact> for OrderedTransaction {
    fn from(request: Transact) -> Self {
        Self(request, None)
    }
}

impl OrderedTransaction {
    pub fn from_native(mut request: rtdb_tx::transaction_api::request::Transact, memory: Arc<MemoryReservation>) -> Result<Self> {
        let anchor = request.anchor.take();
        let transaction = native_transaction(request, memory);
        if transaction.uses_reviewed_custody() {
            return Err(rtdb_tx::transaction_api::branches_retired());
        }
        Ok(Self(transaction, anchor))
    }

    pub fn scoped_hold(command: ScopedHoldCommand, memory: Arc<MemoryReservation>) -> Self {
        let mut request = Transact::scoped_hold(command);
        request.request_memory = Some(memory);
        Self(request, None)
    }

    /// The anchor the request's client named, which [`Self::anchored`] places.
    pub fn anchor(&self) -> Option<&Anchor> { self.1.as_ref() }

    /// The request anchored at the place its client's anchor names in a lineage keyed by `keys` (SHARD-v1 §11 F8).
    /// A request whose client named no anchor keeps the anchor it holds, `Home` unless it was built anchored.
    pub fn anchored(self, keys: &rtdb_keys::lineage::LineageKeys) -> Transact {
        let Self(mut request, anchor) = self;
        if let Some(anchor) = anchor { request.anchor = anchor.place(keys); }
        request
    }

    pub fn ordinary(&self) -> Result<()> {
        if self.0.contains_response_release() {
            return Err(Anomaly::new(
                rtdb_value::error::AnomalyCategory::Unavailable,
                "rtdb/unavailable",
                "The original custody provider is unavailable",
            ));
        }
        Ok(())
    }

    /// The request as one node forwards it to another. Refuses a request whose client anchor is not yet placed, because
    /// the peer encoding carries only its place.
    pub fn encode_peer(&self) -> Result<Vec<u8>> {
        if self.1.is_some() {
            return Err(Anomaly::fault("rtdb.place/anchor-unplaced", "A request is forwarded before its anchor is placed"));
        }
        rtdb_tx::transact::peer::encode(&self.0)
    }

    pub fn decode_peer(bytes: &[u8]) -> Result<Self> {
        rtdb_tx::transact::peer::decode(bytes).map(|request| Self(request, None))
    }

    /// The request as built. Only [`Self::from_native`] takes a client anchor, which the database handle places with
    /// [`Self::anchored`] before it reaches the writer.
    pub fn into_kernel_request(self) -> Transact {
        self.0
    }
}

/// Effects materialized against one admitted read and ready for writer submission, with the place their request is
/// anchored at: `Home` at one shard, and across shards a place of the shard they resolved on, which routes the request
/// to it (SHARD-v1 §3).
pub struct ResolvedEffects(Vec<Op>, rtdb_value::id::Place);

impl From<Vec<Op>> for ResolvedEffects {
    fn from(ops: Vec<Op>) -> Self {
        Self(ops, rtdb_value::id::Place::Home)
    }
}

impl ResolvedEffects {
    /// These effects anchored at `anchor`, a place of the shard they resolved on (SHARD-v1 §3).
    pub fn anchored_at(self, anchor: rtdb_value::id::Place) -> Self {
        Self(self.0, anchor)
    }

    /// The place their request is anchored at, where its receipt lives (SHARD-v1 §7).
    pub fn anchor(&self) -> rtdb_value::id::Place {
        self.1
    }

    pub fn guarded(self, key: Vec<u8>, claim: Claim, fingerprint: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<OrderedTransaction> {
        let mut request = Transact {
            key, require: Vec::new(), window: Window::default(), guards: vec![Guard::Unchanged(claim)], ops: self.0,
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: Some(fingerprint), request_memory: None, anchor: self.1,
        };
        let bytes = request.canonical_request()?.as_bytes().len();
        request.request_memory = Some(memory.reserve(bytes)?);
        Ok(request.into())
    }
}

#[cfg(test)]
#[test]
fn native_receipt_keeps_an_armed_erase_deadline_and_the_applied_basis() {
    let basis = rtdb_value::coord::Cut::new([2; 16], 9);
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

#[cfg(test)]
#[test]
fn a_native_anchor_is_placed_at_its_locality_value_and_no_anchor_keeps_home() {
    use rtdb_tx::transaction_api::request as wire;
    use rtdb_value::id::{EntityId, Place};

    let memory = MemoryBudget::new(1 << 20);
    let request = |anchor| wire::Transact {
        key: vec![1; 16], require: vec![], window: wire::Window::default(), requires: vec![], guards: vec![],
        ops: vec![], otherwise: vec![], anchor,
    };
    let keys = rtdb_testkit::keys::lineage_keys();
    let anchor = wire::Anchor { group: String::new(), locality: EntityId::String("acme".into()) };
    let anchored = OrderedTransaction::from_native(request(Some(anchor.clone())), memory.reserve(64).unwrap()).unwrap();
    assert_eq!(anchored.anchor(), Some(&anchor));
    assert!(anchored.encode_peer().is_err(), "an unplaced anchor does not travel");
    let placed = anchored.anchored(&keys);
    assert_eq!(placed.anchor, Place::At(keys.place("", &EntityId::String("acme".into()))));
    assert_eq!(placed.anchor, keys.place_of(&rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }, &EntityId::String("acme".into())),
        "the anchor names the place of the rows its locality value places");

    let grouped = wire::Anchor { group: "accounts".into(), ..anchor };
    let grouped = OrderedTransaction::from_native(request(Some(grouped)), memory.reserve(64).unwrap()).unwrap().anchored(&keys);
    assert_ne!(grouped.anchor, placed.anchor, "a group names its own place");

    let home = OrderedTransaction::from_native(request(None), memory.reserve(64).unwrap()).unwrap();
    assert!(home.anchor().is_none());
    assert_eq!(home.anchored(&keys).anchor, Place::Home);
}
