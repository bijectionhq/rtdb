//! The commitment a decision's frame header signs, and the opening that proves a reply's outcome under it.
//!
//! The header survives erasure, so the commitment is salted. The salt is random, travels only with the record and its
//! receipt row, and is given to the caller the decision answered.
//! The commitment also binds the digest of the request as the caller sent it, so a decision of another request recorded
//! under the same retry key cannot pass as the answer.

use rtdb_value::{hash::Digest, retry_identity::RetryIdentity};

use super::{Refusal, WindowSide};

#[path = "decision_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod decision_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod layout;
mod leaf;
pub use layout::{Binding, Outcome, RefusalClass};

const DOMAIN: &[u8] = b"rtdb/decision/v1\0";

impl RefusalClass {
    /// `None` for a refusal the writer never records.
    pub fn of(refusal: &Refusal) -> Option<Self> {
        use rtdb_value::error::{ConflictKind, Kind};
        match refusal {
            Refusal::OutsideWindow(WindowSide::Early) => Some(Self::OutsideEarly),
            Refusal::OutsideWindow(WindowSide::Late) => Some(Self::OutsideLate),
            Refusal::ClockExhausted => Some(Self::ClockExhausted),
            Refusal::Fence(_) => Some(Self::Fence),
            Refusal::Reaction(error) => Self::of_cause(error.is(&Kind::Conflict(ConflictKind::ReactionSourcesRetired)), refusal),
            Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } | Refusal::NotAfterPredecessor { .. } | Refusal::LeadsTooFar
            | Refusal::BasisRetired { .. } | Refusal::BasisAfterPredecessor { .. } | Refusal::AssertFailed { .. }
            | Refusal::CounterBound { .. } | Refusal::CounterType { .. } | Refusal::ZeroVector { .. } | Refusal::RowDeadline { .. } | Refusal::Expired { .. }
            | Refusal::RowAbsent { .. } | Refusal::UnknownTable { .. } | Refusal::IndexBuilding { .. } | Refusal::StageHeld { .. }
            | Refusal::InvalidMutation { .. } | Refusal::IncompatibleDefinition { .. } | Refusal::RetryUnverifiable { .. }
            | Refusal::KeyConflict | Refusal::KeyExpired | Refusal::InvalidKey | Refusal::Erased { .. }
            | Refusal::BindingClosed { .. } | Refusal::BindingConflict { .. } | Refusal::BindingProposalExpired { .. }
            | Refusal::DescendantBindingUnread { .. } | Refusal::BindingProbeRetired | Refusal::BindingUnread { .. }
            | Refusal::BindingParked | Refusal::GenerationBelowFloor { .. } | Refusal::HistoryRegressed { .. }
            | Refusal::EvidenceUnavailable | Refusal::StoredContradiction { .. } | Refusal::ProtectedRowUnreadable
            | Refusal::InvalidReadWitness { .. } | Refusal::ErasedAggregateField | Refusal::InvalidPredicate { .. }
            | Refusal::At { .. } | Refusal::ReservationDeferred { .. } | Refusal::CapacityExceeded(_) | Refusal::Unauthorized
            | Refusal::Unsupported { .. } | Refusal::BoundUnread { .. } | Refusal::HoldDestinationsUnread(_)
            | Refusal::Duplicate { .. } | Refusal::ConstraintAboveWriter | Refusal::UniqueUnread(_)
            | Refusal::ScopedHoldersUnread(_) | Refusal::ScopedEvidenceMoved | Refusal::ArmObservationsUnread(_)
            | Refusal::IncarnationChanged | Refusal::UnitIdTooShort
            | Refusal::HoldUnfound { .. } => Self::of_cause(false, refusal),
        }
    }

    fn of_cause(sources_retired: bool, refusal: &Refusal) -> Option<Self> {
        match decision_step::recorded(sources_retired, refusal.bound_denial().is_some()) {
            decision_step::Recorded::SourcesRetired => Some(Self::SourcesRetired),
            decision_step::Recorded::Capacity => Some(Self::Capacity),
            decision_step::Recorded::Never => None,
        }
    }
}

impl Binding {
    pub fn to_bytes(self) -> [u8; 64] {
        decision_step::joined(&self.salt, &self.request)
    }

    pub fn from_bytes(bytes: &[u8; 64]) -> Self {
        Self { salt: decision_step::salt_of(bytes), request: decision_step::request_of(bytes) }
    }
}

impl std::fmt::Debug for Binding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { out.write_str("Binding") }
}

/// The commitment to `outcome` recorded under the receipt key `key` ([`super::receipt_key`]).
/// `None` where the evidence is not an applied batch's.
pub fn commitment(binding: &Binding, key: &RetryIdentity, outcome: &Outcome<'_>) -> Option<Digest> {
    layout::commitment(DOMAIN, binding, key.as_bytes(), outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{AddResult, Branch, Evidence};
    use rtdb_value::{coord::{LogCut, LogId, DatabaseId, Version}, timestamp::Timestamp};

    fn applied() -> Evidence {
        Evidence::Applied {
            head: super::super::Head {
                cut: LogCut { log: LogId::of(DatabaseId([1; 16])), through: Version(3) }, time: Some(Timestamp(9)),
            },
            branch: Branch::Primary, batch_digest: [2; 32],
            adds: vec![AddResult { mutation_ordinal: 0, effective_delta: 5 }], condition_adds: Vec::new(),
            row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: vec![[4; 16]], fit_denials: Vec::new(), fences: Vec::new(),
        }
    }

    fn binding(salt: u8, request: u8) -> Binding { Binding { salt: [salt; 32], request: [request; 32] } }

    #[test]
    fn every_part_of_an_outcome_changes_its_commitment() {
        let key = RetryIdentity::perpetual([7; 16]).unwrap();
        let of = |evidence: &Evidence, admission: Option<&[u8]>| {
            commitment(&binding(6, 1), &key, &Outcome::Applied { evidence, admission }).unwrap()
        };
        let base = applied();
        let mut seen = vec![of(&base, None), of(&base, Some(b"admission"))];
        let edit = |change: fn(&mut Evidence)| {
            let mut evidence = applied();
            change(&mut evidence);
            of(&evidence, None)
        };
        seen.push(edit(|evidence| if let Evidence::Applied { branch, .. } = evidence { *branch = Branch::Alternative; }));
        seen.push(edit(|evidence| if let Evidence::Applied { batch_digest, .. } = evidence { batch_digest[0] ^= 1; }));
        seen.push(edit(|evidence| if let Evidence::Applied { adds, .. } = evidence { adds[0].effective_delta = 6; }));
        seen.push(edit(|evidence| if let Evidence::Applied { adds, condition_adds, .. } = evidence { std::mem::swap(adds, condition_adds); }));
        seen.push(edit(|evidence| if let Evidence::Applied { erasures, .. } = evidence { erasures.clear(); }));
        seen.push(commitment(&binding(6, 2), &key, &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        assert_eq!(Binding::from_bytes(&binding(6, 2).to_bytes()), binding(6, 2));
        seen.push(commitment(&binding(5, 1), &key, &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        seen.push(commitment(&binding(6, 1), &RetryIdentity::perpetual([8; 16]).unwrap(), &Outcome::Applied { evidence: &base, admission: None }).unwrap());
        for class in [RefusalClass::OutsideEarly, RefusalClass::OutsideLate, RefusalClass::ClockExhausted,
            RefusalClass::Capacity, RefusalClass::Fence, RefusalClass::SourcesRetired]
        {
            seen.push(commitment(&binding(6, 1), &key, &Outcome::Refused(class)).unwrap());
        }
        let distinct = seen.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(distinct.len(), seen.len());
        let unrecorded = Evidence::Unrecorded(Refusal::ClockExhausted);
        assert!(commitment(&binding(6, 1), &key, &Outcome::Applied { evidence: &unrecorded, admission: None }).is_none());
        assert_eq!(RefusalClass::of(&Refusal::KeyConflict), None);
    }
}
