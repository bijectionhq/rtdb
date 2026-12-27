use std::sync::Arc;

mod native_request;
#[path = "transaction_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_step;
pub use native_request::native_transaction;

use rtdb_tx::transact::{CatalogEffect, Effects, Guard, RowEffect, GuardedWrite, Window};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_tx_contract::transaction_api::request::Anchor;
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use {rtdb_value::error::{Anomaly, Result}, rtdb_domain::retry_identity::RetryIdentity};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tx_contract::transaction_api::{NativeOutcome, NativeReceipt};
use rtdb_domain::claim::evidence::Claim;
use transaction_step::Forward;
pub(super) use transaction_step::{ScopedVisibility, anchor_place, local_admission, scoped_visibility};

pub fn native_receipt(receipt: Receipt) -> NativeReceipt {
    let outcome = match receipt.outcome {
        Outcome::Then => NativeOutcome::Then,
        Outcome::Otherwise { failed } => NativeOutcome::Otherwise { failed },
        Outcome::Refused { error } => NativeOutcome::Refused(error),
    };
    NativeReceipt {
        key: receipt.key,
        basis: receipt.basis,
        system_time: receipt.system_time,
        outcome,
        replayed: receipt.replayed,
        unreadable_by: receipt.erasure,
        cancelled_deadlines: receipt.cancelled_deadlines,
        admission: receipt.admission,
    }
}

/// An owned request to the cell's ordered writer, with the anchor a native client named for it, which the database's
/// writer turns into its place.
#[derive(Clone)]
pub struct OrderedTransaction {
    request: GuardedWrite,
    anchor: Option<Anchor>,
    visibility: Option<rtdb_domain::scope::DecisionScope>,
    namespace: Option<[u8; 32]>,
}

impl From<GuardedWrite> for OrderedTransaction {
    fn from(request: GuardedWrite) -> Self {
        Self { request, anchor: None, visibility: None, namespace: None }
    }
}

impl OrderedTransaction {
    pub fn from_native(mut request: rtdb_tx_contract::transaction_api::request::ClientWrite, memory: Arc<MemoryReservation>) -> Result<Self> {
        let anchor = request.anchor.take();
        let transaction = native_transaction(request, memory);
        Ok(Self { anchor, ..Self::from(transaction) })
    }

    pub fn uses_erasure(&self) -> bool { self.request.uses_erasure() }

    /// Whether its decision depends on stored rows that the request does not give: a guard, or a put only of an absent
    /// row. Its answer then tells the caller about them.
    pub fn reads_rows(&self) -> bool { self.request.reads_for_decision() }

    pub fn uses_other_writes(&self) -> bool { self.request.effect_use().writes }

    /// Records the admitting Permit's provenance with the request's client tag for the writer to commit with each
    /// event. A tagged request needs that provenance; its caller refuses one without it before ordering.
    pub fn with_permit_provenance(mut self, provenance: Option<rtdb_domain::admission::PermitProvenance>) -> Result<Self> {
        self.request = self.request.with_permit_provenance(provenance)?;
        Ok(self)
    }

    pub fn carries_client_tag(&self) -> bool { self.request.client_admission_tag.is_some() }

    /// Carries the admitted authority with the request through local ordered submission and retries.
    pub fn with_visibility(mut self, visibility: rtdb_domain::scope::DecisionScope) -> Self {
        self.visibility = Some(visibility);
        self
    }

    pub fn with_receipt_namespace(mut self, namespace: [u8; 32]) -> Self {
        self.namespace = Some(namespace);
        self
    }

    pub(super) fn receipt_namespace(&self) -> Option<[u8; 32]> { self.namespace }

    pub(super) fn take_visibility(&mut self) -> Option<rtdb_domain::scope::DecisionScope> {
        self.visibility.take()
    }

    pub(super) fn require_unrestricted_decision(&self) -> Result<()> {
        if self.decides_restricted() { Err(restricted_decision()) } else { Ok(()) }
    }

    fn decides_restricted(&self) -> bool {
        let unrestricted = self.visibility.as_ref().map(|visibility| visibility.is_unrestricted());
        transaction_step::decides_restricted(unrestricted, self.request.reads_for_decision())
    }

    /// The anchor the request's client named, which [`Self::anchored`] places.
    pub fn anchor(&self) -> Option<&Anchor> { self.anchor.as_ref() }

    /// The fingerprint that a ledger keeps of this request at `place`.
    pub fn recorded_fingerprint(&self, place: rtdb_value::id::Place) -> Result<[u8; 32]> { self.request.recorded_fingerprint(place) }

    /// The request anchored at the place its client's anchor names in a lineage keyed by `keys` (SHARD-v1 §11 F8).
    /// A request whose client named no anchor keeps the anchor it holds, `Home` unless it was built anchored.
    pub fn anchored(self, keys: &rtdb_keys::lineage::LineageKeys) -> GuardedWrite {
        let Self { mut request, anchor, .. } = self;
        request.anchor = transaction_step::anchor_place(anchor.map(|anchor| place_of(&anchor, keys)), request.anchor);
        request
    }

    /// The request as one node forwards it to another. Refuses a request whose client anchor is not yet placed, because
    /// the peer encoding carries only its place.
    pub fn encode_peer(&self) -> Result<Vec<u8>> {
        match transaction_step::forward(self.decides_restricted(), self.anchor.is_some()) {
            Forward::Restricted => Err(restricted_decision()),
            Forward::Unplaced => Err(Anomaly::from_code(crate::errors::ANCHOR_UNPLACED, "A request is forwarded before its anchor is placed")),
            Forward::Encoded => rtdb_tx::transact::peer::encode(&self.request),
        }
    }

    /// The request as built. Only [`Self::from_native`] takes a client anchor, which the database handle places with
    /// [`Self::anchored`] before it reaches the writer.
    #[cfg(any(test, feature = "test-support"))]
    pub fn into_kernel_request(self) -> GuardedWrite {
        self.request
    }
}

/// The place that `anchor` names in a lineage keyed by `keys`: the place that every row placed under its group with its
/// locality value takes.
pub(crate) fn place_of(anchor: &Anchor, keys: &rtdb_keys::lineage::LineageKeys) -> rtdb_value::id::Place {
    rtdb_value::id::Place::At(keys.place(&anchor.group, &anchor.locality))
}

fn restricted_decision() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTRICTED_PEER_DECISION, "The peer decision port does not accept restricted decision visibility")
}

/// Typed catalog and row effects materialized against one admitted read and ready for writer submission, with the place
/// their request is anchored at: `Home` at one shard, and across shards a place of the shard they resolved on, which
/// routes the request to it (SHARD-v1 §3).
pub struct ResolvedEffects(Vec<CatalogEffect>, Vec<RowEffect>, rtdb_value::id::Place);

impl From<(Vec<CatalogEffect>, Vec<RowEffect>)> for ResolvedEffects {
    fn from((catalog_effects, row_effects): (Vec<CatalogEffect>, Vec<RowEffect>)) -> Self {
        Self(catalog_effects, row_effects, rtdb_value::id::Place::Home)
    }
}

impl ResolvedEffects {
    /// The effects of one erase of the rows `ids` of `table`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn erasing(table: rtdb_value::id::TableRef, ids: Vec<rtdb_value::id::EntityId>) -> Self {
        Self::from((Vec::new(), vec![RowEffect::Erase { table, ids, permit_digest: None }]))
    }

    /// These effects anchored at `anchor`, a place of the shard they resolved on (SHARD-v1 §3).
    #[cfg(any(test, feature = "test-support"))]
    pub fn anchored_at(self, anchor: rtdb_value::id::Place) -> Self {
        Self(self.0, self.1, anchor)
    }

    /// The place their request is anchored at, where its receipt lives (SHARD-v1 §7).
    pub fn anchor(&self) -> rtdb_value::id::Place {
        self.2
    }

    /// Whether this resolved write carries neither catalog nor row mutations.
    pub fn is_empty(&self) -> bool {
        transaction_step::changes_nothing(self.0.len(), self.1.len())
    }

    /// The request deciding these effects under `key`, whose receipt the writer answers until the horizon the key carries
    /// and refuses at or past it (Pass E's `RetryKey`), guarded by `claim`.
    pub fn guarded(self, key: RetryIdentity, claim: Claim, fingerprint: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<OrderedTransaction> {
        let then = Effects { catalog: self.0, rows: self.1 };
        let mut request = GuardedWrite {
            key, require: Vec::new(), window: Window::default(), guards: vec![Guard::Unchanged(claim)], then,
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: Some(fingerprint), request_memory: None, client_admission_tag: None, write_admission: None, anchor: self.2,
        };
        let bytes = request.canonical_request()?.as_bytes().len();
        request.request_memory = Some(memory.reserve(bytes)?);
        Ok(request.into())
    }
}

#[cfg(test)]
#[test]
fn native_receipt_keeps_the_armed_erase_deadline_and_row_deadline_cancellations() {
    let basis = rtdb_value::coord::Cut::new([2; 16], 9);
    let time = rtdb_value::timestamp::Timestamp(50);
    let cancelled = rtdb_typed_model::submit::CancelledDeadline {
        address: rtdb_typed_model::submit::RowDeadlineAddress {
            key: rtdb_typed_model::submit::Key { table: rtdb_value::id::TableRef::new("app", "orders"), bytes: vec![1].into() },
            role: "expiry".into(),
        },
        armed: rtdb_history::row_deadline::Armed { at_micros: 55, event_id: uuid::Uuid::from_u128(1) },
    };
    let receipt = native_receipt(Receipt {
        key: RetryIdentity::perpetual([3; 16]).unwrap(),
        basis,
        system_time: time,
        outcome: Outcome::Then,
        replayed: true,
        erasure: Some(rtdb_value::timestamp::Timestamp(60)),
        adapter: None,
        cancelled_deadlines: vec![cancelled.clone()],
        reservation_guard: None, admission: None, decision: None,
    });
    assert_eq!(receipt.basis, basis);
    assert_eq!(receipt.system_time, time);
    assert_eq!(receipt.unreadable_by, Some(rtdb_value::timestamp::Timestamp(60)));
    assert_eq!(receipt.cancelled_deadlines, [cancelled]);
    assert!(matches!(receipt.outcome, NativeOutcome::Then));
    assert!(receipt.replayed);
}

#[cfg(test)]
#[test]
fn a_native_anchor_is_placed_at_its_locality_value_and_no_anchor_keeps_home() {
    use rtdb_tx_contract::transaction_api::request as wire;
    use rtdb_value::id::{EntityId, Place};

    let memory = MemoryBudget::new(1 << 20);
    let request = |anchor| wire::ClientWrite {
        key: RetryIdentity::perpetual([1; 16]).unwrap(), require: vec![], window: wire::Window::default(), requires: vec![], guards: vec![],
        then: wire::Branch::default(), otherwise: wire::Branch::default(), anchor, client_admission_tag: None,
    };
    let keys = rtdb_keys::memory::lineage_keys();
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
