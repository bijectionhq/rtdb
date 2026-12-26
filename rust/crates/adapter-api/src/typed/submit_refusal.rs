use bytes::Bytes;
use rtdb_typed::{fence::FenceRefusal, generation_floor::GenerationFloor, submit as tx};
use rtdb_value::coord::DatabaseId;

use crate::data::v1::{self as proto, Empty, refusal::{self, Reason}};
use crate::typed::{self as typed_wire, append};

#[path = "submit_refusal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_refusal_step;
use submit_refusal_step::{Gap, Named, Report, Unnamed, binding_coordinates};

pub fn submit_cut_to_wire(database: DatabaseId, head: tx::Head) -> proto::Cut {
    proto::Cut {
        database_id: Bytes::copy_from_slice(&database.0),
        position: Some(head.cut.through.0),
        time_micros: head.time.map(|time| time.0),
    }
}

fn wire_site(site: tx::SubmitSite) -> proto::SubmitSite {
    match site {
        tx::SubmitSite::Condition => proto::SubmitSite::Condition,
        tx::SubmitSite::Primary => proto::SubmitSite::Primary,
        tx::SubmitSite::Alternative => proto::SubmitSite::Alternative,
    }
}

/// The refusal of a write under a fence, with the state that the judge read, if there is one.
fn fence_refusal(cause: FenceRefusal) -> Reason {
    match cause {
        FenceRefusal::Fenced { fence, current } => Reason::Fenced(refusal::Fenced {
            epoch: None,
            fence: Some(typed_wire::fences::id_to_wire(fence)),
            current: current.map(|state| typed_wire::fences::value_to_wire(state.value)),
            raised_at: current.map(|state| state.raised_at.0),
        }),
        FenceRefusal::FencesUnconfirmed { fence } => Reason::FencesUnconfirmed(refusal::FencesUnconfirmed {
            fence: Some(typed_wire::fences::id_to_wire(fence)),
        }),
        FenceRefusal::FencesUnenrolled { fence } => Reason::FencesUnenrolled(refusal::FencesUnenrolled {
            fence: Some(typed_wire::fences::id_to_wire(fence)),
        }),
    }
}

/// The refusal of the operation `mutation`, or the `unnamed` one where its ordinal does not fit on the wire.
fn naming(mutation: usize, unnamed: Unnamed, reason: impl FnOnce(u32) -> Reason) -> Reason {
    match submit_refusal_step::named(mutation, unnamed) {
        Named::At(ordinal) => reason(ordinal),
        Named::History => Reason::IncompleteHistory(Empty {}),
        Named::Request => Reason::InvalidRequest(Default::default()),
    }
}

fn window_side(side: tx::WindowSide) -> refusal::outside_window::Side {
    match side {
        tx::WindowSide::Early => refusal::outside_window::Side::Early,
        tx::WindowSide::Late => refusal::outside_window::Side::Late,
    }
}

/// The least generation that a protection still takes, if it takes one.
fn minimum_generation(floor: GenerationFloor) -> Option<u64> {
    match floor {
        GenerationFloor::AtLeast(minimum) => Some(minimum),
        GenerationFloor::Exhausted => None,
    }
}

fn submit_refusal(database: DatabaseId, refusal: &tx::Refusal) -> proto::refusal::Reason {
    let index = submit_refusal_step::ordinal;
    let unresolved = |gap| match submit_refusal_step::report(gap) {
        Report::Unavailable => Reason::Unavailable(Empty {}),
        Report::EraseRetired => Reason::EraseRetired(Empty {}),
        Report::Busy => Reason::Busy(refusal::Busy::default()),
        Report::IncompleteHistory => Reason::IncompleteHistory(Empty {}),
    };
    match *refusal {
        tx::Refusal::OutsideWindow(side) => Reason::OutsideWindow(refusal::OutsideWindow {
            side: window_side(side).into(),
        }),
        tx::Refusal::NotAfterPredecessor { predecessor } => {
            Reason::NotAfterPredecessor(refusal::NotAfterPredecessor {
                predecessor_micros: Some(predecessor.0),
            })
        }
        tx::Refusal::LeadsTooFar => Reason::LeadsTooFar(Empty {}),
        tx::Refusal::ClockExhausted => Reason::ClockExhausted(Empty {}),
        tx::Refusal::BasisRetired { guard, floor } => Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(floor.0),
            guard_index: index(guard),
        }),
        tx::Refusal::BasisAfterPredecessor { guard, predecessor } => Reason::BasisAfterPredecessor(refusal::BasisAfterPredecessor {
            guard_index: index(guard), predecessor: predecessor.0,
        }),
        tx::Refusal::AssertFailed { guard, competitor } => Reason::AssertFailed(refusal::AssertFailed {
            guard_index: index(guard),
            competitor_version: competitor,
            ..Default::default()
        }),
        tx::Refusal::CounterBound { mutation } => naming(mutation, Unnamed::History, |mutation_index| {
            Reason::CounterBound(refusal::CounterBound { mutation_index })
        }),
        tx::Refusal::CounterType { mutation } => naming(mutation, Unnamed::History, |mutation_index| {
            Reason::CounterType(refusal::CounterType { mutation_index })
        }),
        tx::Refusal::ZeroVector { mutation } => naming(mutation, Unnamed::History, |mutation_index| {
            Reason::ZeroVector(refusal::ZeroVector {
                mutation_index, code: rtdb_value::errors::VECTOR_ZERO_NORM.name.into(),
            })
        }),
        tx::Refusal::Expired { mutation } => Reason::Expired(refusal::Expired { mutation_index: index(mutation) }),
        tx::Refusal::RowDeadline { .. } => Reason::InvalidRequest(Default::default()),
        tx::Refusal::RowAbsent { mutation } => Reason::RowAbsent(refusal::RowAbsent { mutation_index: index(mutation) }),
        tx::Refusal::ProtectedRowUnreadable => Reason::ProtectedRowUnreadable(proto::Empty {}),
        tx::Refusal::StoredContradiction { .. } => Reason::UnrecordableDecision(Empty {}),
        tx::Refusal::InvalidReadWitness { guard, answer_floor } => Reason::InvalidReadWitness(refusal::InvalidReadWitness {
            guard_index: index(guard), answer_floor: answer_floor.map(|floor| floor.0),
        }),
        tx::Refusal::ErasedAggregateField => Reason::ErasedAggregateField(proto::Empty {}),
        tx::Refusal::InvalidPredicate { ref detail } => Reason::InvalidPredicate(refusal::InvalidPredicateDetail {
            code: rtdb_typed::errors::INVALID_PREDICATE.name.into(), detail: detail.clone(),
        }),
        tx::Refusal::ConstraintAboveWriter => Reason::ConstraintAboveWriter(proto::Empty {}),
        tx::Refusal::UnknownTable { ref table } => Reason::UnknownTable(refusal::UnknownTable { table: Some(typed_wire::table_to_wire(table)) }),
        tx::Refusal::InvalidMutation { mutation } => naming(mutation, Unnamed::Request, |mutation_index| {
            Reason::InvalidMutation(refusal::InvalidMutation { mutation_index })
        }),
        tx::Refusal::IncompatibleDefinition { mutation, ref table } => naming(mutation, Unnamed::Request, |mutation_index| {
            Reason::IncompatibleDefinition(refusal::IncompatibleDefinition { mutation_index, table: Some(typed_wire::table_to_wire(table)) })
        }),
        tx::Refusal::IndexBuilding { mutation, coverage } => naming(mutation, Unnamed::Request, |mutation_index| {
            Reason::IndexBuilding(refusal::IndexBuilding { mutation_index, coverage: Some(typed_wire::coverage_to_wire(coverage)) })
        }),
        tx::Refusal::StageHeld { mutation, ref owner } => naming(mutation, Unnamed::Request, |mutation_index| {
            Reason::StageHeld(refusal::StageHeld { mutation_index, owner: Bytes::copy_from_slice(owner) })
        }),
        tx::Refusal::RetryUnverifiable { position } => {
            Reason::RetryUnverifiable(refusal::RetryUnverifiable {
                position: position.0,
            })
        }
        tx::Refusal::KeyConflict => Reason::KeyConflict(Empty {}),
        tx::Refusal::KeyExpired => Reason::KeyExpired(Empty {}),
        tx::Refusal::Erased { mutation, ref unit } => Reason::Erased(refusal::Erased { mutation_index: index(mutation), unit: Bytes::copy_from_slice(unit) }),
        tx::Refusal::GenerationBelowFloor { mutation, protection, generation, floor } => {
            Reason::GenerationBelowFloor(refusal::GenerationBelowFloor {
                mutation_index: index(mutation), protection: Bytes::copy_from_slice(&protection), generation: Some(generation),
                minimum_generation: minimum_generation(floor),
            })
        }
        tx::Refusal::Duplicate { ref table, index: ref name, mutation } => Reason::Duplicate(refusal::Duplicate {
            table: Some(typed_wire::table_to_wire(table)), index: name.clone(), mutation_index: mutation.and_then(index),
        }),
        // The bound the refused write named, and the fit/full bit only where the judge gave it: to a writer cleared for the bound.
        tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(
            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {
                table: Some(typed_wire::table_to_wire(&disclosure.table)),
                index: disclosure.index.clone(),
                scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),
                full: Some(disclosure.full),
                contributing_mutation_indices: disclosure.contributors.mutations.iter().copied().collect(),
                contributing_condition_add_indices: disclosure.contributors.condition_adds.iter().copied().collect(),
                first_crossing: disclosure.first_crossing.map(|crossing| refusal::capacity_exceeded::Crossing {
                    mutation_index: Some(crossing.mutation_index),
                    headroom: Some(crossing.headroom),
                    site: wire_site(crossing.site) as i32,
                }),
                exact_bound: Some(disclosure.exact_bound),
                ordered_attempt: None,
                pin_class: 0,
                pin_account: Default::default(),
            }),
        ),
        tx::Refusal::ReservationDeferred { .. } => unresolved(Gap::DeferredReservation),
        tx::Refusal::Unauthorized => Reason::Forbidden(Empty {}),
        tx::Refusal::Unsupported { ref feature } => Reason::Unsupported(refusal::Unsupported { feature: feature.to_string() }),
        tx::Refusal::Reaction(ref error) => crate::status::reason_for_anomaly(error),
        tx::Refusal::Fence(cause) => fence_refusal(cause),
        tx::Refusal::GlobalChanged => Reason::GlobalChanged(refusal::GlobalChanged { guard_ordinal: None }),
        tx::Refusal::GlobalChangedAt { guard } => Reason::GlobalChanged(refusal::GlobalChanged { guard_ordinal: index(guard) }),
        tx::Refusal::BindingClosed { mutation, binding_ref_index, ref binding_ref } => {
            let (mutation_ordinal, binding_ref_index) = binding_coordinates(mutation, binding_ref_index);
            Reason::BindingClosed(proto::refusal::BindingClosed {
                mutation_ordinal, binding_ref_index,
                binding_ref: Some(append::binding_ref_to_wire(binding_ref)),
            })
        }
        tx::Refusal::BindingProposalExpired { mutation, binding_ref_index } => {
            let (mutation_ordinal, binding_ref_index) = binding_coordinates(mutation, binding_ref_index);
            Reason::BindingProposalExpired(proto::refusal::BindingProposalExpired { mutation_ordinal, binding_ref_index })
        }
        tx::Refusal::BindingProbeRetired => unresolved(Gap::RetiredProbe),
        tx::Refusal::DescendantBindingUnread { .. } => unresolved(Gap::UnreadDescendant),
        tx::Refusal::BindingConflict { mutation, current, binding_ref_index, ref binding_ref } => {
            let (mutation_ordinal, binding_ref_index) = binding_coordinates(mutation, binding_ref_index);
            Reason::BindingConflict(proto::refusal::BindingConflict {
                mutation_ordinal, binding_ref_index,
                current_unit: current.bytes().into(),
                binding_ref: Some(append::binding_ref_to_wire(binding_ref)),
            })
        }
        tx::Refusal::ScopedEvidenceMoved => Reason::ScopedEvidenceMoved(Empty {}),
        tx::Refusal::IncarnationChanged => Reason::IncarnationChanged(Empty {}),
        tx::Refusal::UnitIdTooShort => Reason::UnitIdTooShort(proto::Empty {}),
        tx::Refusal::HoldUnfound { mutation, ref places } => Reason::HoldUnfound(refusal::HoldUnfound { mutation_index: index(mutation), places: places.clone() }),
        tx::Refusal::InvalidKey => unresolved(Gap::InvalidKey),
        tx::Refusal::EvidenceUnavailable => unresolved(Gap::MissingEvidence),
        tx::Refusal::BoundUnread { .. } => unresolved(Gap::Bound),
        tx::Refusal::UniqueUnread(_) => unresolved(Gap::Unique),
        tx::Refusal::ScopedHoldersUnread(_) => unresolved(Gap::ScopedHolders),
        tx::Refusal::ArmObservationsUnread(_) => unresolved(Gap::ArmObservations),
        tx::Refusal::HoldDestinationsUnread(_) => unresolved(Gap::HoldDestinations),
        tx::Refusal::BindingUnread { .. } => unresolved(Gap::Binding),
        tx::Refusal::BindingParked => unresolved(Gap::ParkedBinding),
        tx::Refusal::HistoryRegressed { head } => {
            Reason::LogRegressed(refusal::LogRegressed {
                head: Some(submit_cut_to_wire(database, head)),
            })
        }
        tx::Refusal::At { ref cause, .. } => submit_refusal(database, cause),
    }
}

/// The class that the signed commitment of a recorded refusal binds, from the reason on the wire. `None` for a reason the
/// writer never records.
pub fn recorded_refusal_class(reason: &proto::refusal::Reason) -> Option<tx::decision::RefusalClass> {
    use tx::decision::RefusalClass;

    match reason {
        Reason::OutsideWindow(window) => window_class(window.side()),
        Reason::ClockExhausted(_) => Some(RefusalClass::ClockExhausted),
        Reason::CapacityExceeded(_) => Some(RefusalClass::Capacity),
        Reason::Fenced(proto::refusal::Fenced { fence: Some(_), .. }) | Reason::FencesUnconfirmed(_) | Reason::FencesUnenrolled(_) =>
            Some(RefusalClass::Fence),
        Reason::ReactionSourcesRetired(_) => Some(RefusalClass::SourcesRetired),
        _ => None,
    }
}

fn window_class(side: refusal::outside_window::Side) -> Option<tx::decision::RefusalClass> {
    use refusal::outside_window::Side;
    use tx::decision::RefusalClass;

    match side {
        Side::Early => Some(RefusalClass::OutsideEarly),
        Side::Late => Some(RefusalClass::OutsideLate),
        Side::Unspecified => None,
    }
}

/// Encode the typed submit refusal and its optional batch site.
pub fn submit_refusal_to_wire(
    database: DatabaseId,
    refusal: &tx::Refusal,
) -> (proto::refusal::Reason, Option<proto::SubmitSite>) {
    let (site, cause) = refusal.site_and_cause();
    (submit_refusal(database, cause), site.map(wire_site))
}

#[cfg(test)]
mod tests {
    use super::*;
    use append::binding_refs;

    #[test]
    fn a_recorded_refusal_keeps_its_signed_class_on_the_wire() {
        use rtdb_typed::fence::FenceRefusal;
        use rtdb_value::error::{Anomaly, ConflictKind, Kind};
        use tx::{Refusal, SubmitSite, WindowSide, decision::RefusalClass};

        let fence = rtdb_typed::fence::FenceId {
            namespace: rtdb_typed::fence::FenceNamespace([1; 32]), key: rtdb_typed::fence::FenceKey::from_bytes([2; 32]),
        };
        let retired = Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionSourcesRetired).code(), "retired");
        for refusal in [
            Refusal::OutsideWindow(WindowSide::Early), Refusal::OutsideWindow(WindowSide::Late), Refusal::ClockExhausted,
            Refusal::Fence(FenceRefusal::Fenced { fence, current: None }), Refusal::Fence(FenceRefusal::FencesUnconfirmed { fence }),
            Refusal::Fence(FenceRefusal::FencesUnenrolled { fence }), Refusal::Reaction(retired.into()),
        ] {
            let (reason, _) = submit_refusal_to_wire(DatabaseId([1; 16]), &refusal);
            assert_eq!(recorded_refusal_class(&reason), RefusalClass::of(&refusal));
            assert!(recorded_refusal_class(&reason).is_some());
        }
        let (reason, _) = submit_refusal_to_wire(DatabaseId([1; 16]), &Refusal::KeyConflict.at(SubmitSite::Primary));
        assert_eq!(recorded_refusal_class(&reason), None);
    }

    #[test]
    fn ordered_binding_wire_requires_exact_proposals_and_echoes_the_refused_reference() {
        use rtdb_typed::erase::binding::{BindingIntent, BoundUnit};

        let unit = BoundUnit::new_dated(54, 100, [3; 10]).unwrap();
        let binding = proto::UnitBindingRef {
            place: b"singleton".as_slice().into(),
            subject: vec![4; 32].into(),
            proposed_unit: unit.bytes().into(),
            must_exist: Some(true),
            attach_only: Some(false),
            descendant: None,
        };
        let decoded = binding_refs(std::slice::from_ref(&binding)).unwrap();
        assert_eq!(decoded[0].subject, [4; 32]);
        assert_eq!(decoded[0].intent, BindingIntent::Existing(unit));
        assert!(binding_refs(&[proto::UnitBindingRef { proposed_unit: Default::default(), ..binding.clone() }]).is_err());
        assert!(binding_refs(&[proto::UnitBindingRef { subject: vec![4; 31].into(), ..binding.clone() }]).is_err());
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::BindingClosed {
                mutation: 2, binding_ref_index: 1, binding_ref: decoded[0].clone(),
            }),
            proto::refusal::Reason::BindingClosed(proto::refusal::BindingClosed {
                mutation_ordinal: Some(2), binding_ref_index: Some(1), binding_ref: Some(binding.clone()),
            }),
        );
        let current = BoundUnit::new_dated(54, 100, [6; 10]).unwrap();
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::BindingConflict {
                mutation: 2, current, binding_ref_index: 1, binding_ref: decoded[0].clone(),
            }),
            proto::refusal::Reason::BindingConflict(proto::refusal::BindingConflict {
                mutation_ordinal: Some(2),
                current_unit: current.bytes().into(),
                binding_ref_index: Some(1),
                binding_ref: Some(binding),
            }),
        );
    }

    #[test]
    fn expired_proposal_omits_only_the_coordinate_that_does_not_fit() {
        let max = u32::MAX as usize;
        let Some(too_large) = max.checked_add(1) else { return };
        for (mutation, reference, mutation_ordinal, binding_ref_index) in [
            (max, too_large, Some(u32::MAX), None), (too_large, 0, None, Some(0)),
        ] {
            let refusal = tx::Refusal::BindingProposalExpired { mutation, binding_ref_index: reference };
            let (reason, site) = submit_refusal_to_wire(DatabaseId([1; 16]), &refusal.at(tx::SubmitSite::Alternative));
            assert_eq!(site, Some(proto::SubmitSite::Alternative));
            assert_eq!(reason, Reason::BindingProposalExpired(refusal::BindingProposalExpired { mutation_ordinal, binding_ref_index }));
        }
    }

    #[test]
    fn a_retired_probe_is_distinct_from_unavailable_evidence_and_a_parked_binding() {
        let database = DatabaseId([1; 16]);
        assert_eq!(submit_refusal(database, &tx::Refusal::BindingProbeRetired), Reason::EraseRetired(Empty {}));
        for cause in [tx::Refusal::BindingParked, tx::Refusal::EvidenceUnavailable] {
            assert_eq!(submit_refusal(database, &cause), Reason::IncompleteHistory(Empty {}));
        }
    }

    #[test]
    fn global_refusal_reports_the_guard_ordinal() {
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::GlobalChangedAt { guard: 1 }),
            proto::refusal::Reason::GlobalChanged(proto::refusal::GlobalChanged { guard_ordinal: Some(1) }),
        );
    }

    #[test]
    fn an_ended_answer_names_its_guard_and_the_position_from_which_answers_are_held() {
        for answer_floor in [None, Some(rtdb_value::coord::Version(40))] {
            assert_eq!(
                submit_refusal(DatabaseId([1; 16]), &tx::Refusal::InvalidReadWitness { guard: 2, answer_floor }),
                proto::refusal::Reason::InvalidReadWitness(proto::refusal::InvalidReadWitness {
                    guard_index: Some(2), answer_floor: answer_floor.map(|floor| floor.0),
                }),
            );
        }
        let old = rtdb_value::error::Anomaly::from_code(
            rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness).code(), "old",
        );
        for (error, answer_floor) in [(old.clone(), None), (old.with_answer_floor(40), Some(40))] {
            assert_eq!(crate::status::reason_for_anomaly(&error), proto::refusal::Reason::InvalidReadWitness(
                proto::refusal::InvalidReadWitness { guard_index: None, answer_floor },
            ));
        }
    }

    #[test]
    fn assert_failed_refusal_encodes_competitor_version() {
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::AssertFailed { guard: 2, competitor: Some(42) }),
            proto::refusal::Reason::AssertFailed(proto::refusal::AssertFailed {
                guard_index: Some(2),
                dedicated_turn: None,
                competitor_version: Some(42),
            }),
        );
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::AssertFailed { guard: 0, competitor: None }),
            proto::refusal::Reason::AssertFailed(proto::refusal::AssertFailed {
                guard_index: Some(0),
                dedicated_turn: None,
                competitor_version: None,
            }),
        );
    }
}
