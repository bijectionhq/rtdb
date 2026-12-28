use bytes::Bytes;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed_model::{model::TableName, submit as tx};
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::timestamp::Timestamp;
use rtdb_wire::status::Status;

use crate::v1::tables::{self as proto, Empty, Reason, refusal};
use crate::status::invalid_request_status;
use crate::typed as typed_wire;

#[path = "submit_refusal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_refusal_step;
use submit_refusal_step::{Gap, Named, Report, Unnamed};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_refusal_w37_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_refusal_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_refusal_w50_step;
use submit_refusal_w50_step::Fault;

pub fn submit_cut_to_wire(database: DatabaseId, head: tx::Head) -> proto::Cut {
    proto::Cut {
        database_id: Bytes::copy_from_slice(&database.0),
        position: Some(head.cut.through.0),
        time_micros: head.time.map(|time| time.0),
    }
}

/// The refusal of the operation `mutation`, or the report for its fault if the ordinal does not fit.
fn naming(mutation: usize, fault: Fault, reason: impl FnOnce(u32) -> Reason) -> Reason {
    let unnamed = submit_refusal_w50_step::unnamed(fault, Unnamed::History, Unnamed::Request);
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

// Project disjoint families from the closed model enum. The compiler checks that every refusal
// has a writer and that each writer receives exactly the fields of the variant it encodes.
macro_rules! refusal_writers {
    ($($family:ident => $write:ident { $($variant:ident $({ $($field:ident: $ty:ty),+ })?),+ $(,)? })+
     ; gaps: { $($gap:ident => $report:ident),+ $(,)? }) => {
        $(
            enum $family<'a> {
                $($variant $({ $($field: &'a $ty),+ })?,)+
            }
        )+

        fn submit_refusal(database: DatabaseId, refusal: &tx::Refusal) -> Reason {
            let unresolved = |gap| match submit_refusal_step::report(gap) {
                Report::Unavailable => Reason::Unavailable(Empty {}),
                Report::IncompleteHistory => Reason::IncompleteHistory(Empty {}),
            };
            match *refusal {
                $($(
                    tx::Refusal::$variant $({ $(ref $field),+ })? => $write($family::$variant $({ $($field),+ })?),
                )+)+
                tx::Refusal::StoredContradiction { .. } => Reason::UnrecordableDecision(Empty {}),
                tx::Refusal::ReservationDeferred { .. } => unresolved(Gap::DeferredReservation),
                $(tx::Refusal::$gap { .. } => unresolved(Gap::$report),)+
                tx::Refusal::OutsideWindow(side) => Reason::OutsideWindow(refusal::OutsideWindow {
                    side: window_side(side).into(),
                }),
                tx::Refusal::HistoryRegressed { head } => Reason::LogRegressed(proto::LogRegressed {
                    head: Some(submit_cut_to_wire(database, head)),
                }),
                tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(capacity_sent(capacity)),
            }
        }
    };
}

refusal_writers! {
    Timing => time_sent {
        NotAfterPredecessor { predecessor: Timestamp }, LeadsTooFar, ClockExhausted,
        RetryUnverifiable { position: Version }, KeyConflict, KeyExpired,
    }
    Guard => guard_sent {
        BasisRetired { guard: usize, floor: Version }, BasisAfterPredecessor { guard: usize, predecessor: Version },
        AssertFailed { guard: usize, competitor: Option<u64> }, InvalidReadWitness { guard: usize, answer_floor: Option<Version> },
        GlobalChanged, GlobalChangedAt { guard: usize },
    }
    Mutation => mutation_sent {
        CounterBound { mutation: usize }, CounterType { mutation: usize }, ZeroVector { mutation: usize },
        InvalidMutation { mutation: usize }, Expired { mutation: usize }, Erased { mutation: usize, unit: Vec<u8> },
    }
    Definition => definition_sent {
        UnknownTable { table: TableName }, IncompatibleDefinition { mutation: usize, table: TableName },
        IndexBuilding { mutation: usize, coverage: SectionCoverage }, Duplicate { table: TableName, index: String, mutation: Option<usize> },
        InvalidPredicate { detail: String },
    }
    Access => access_sent {
        Unauthorized, Unsupported { feature: std::borrow::Cow<'static, str> }, IncarnationChanged,
        ProtectedRowUnreadable, ErasedAggregateField, ConstraintAboveWriter,
    }
    ; gaps: {
        InvalidKey => InvalidKey,
        Fence => MissingEvidence, EvidenceUnavailable => MissingEvidence, BoundUnread => Bound, UniqueUnread => Unique,
    }
}

fn time_sent(cause: Timing<'_>) -> Reason {
    match cause {
        Timing::NotAfterPredecessor { predecessor } => Reason::NotAfterPredecessor(refusal::NotAfterPredecessor {
            predecessor_micros: Some(predecessor.0),
        }),
        Timing::LeadsTooFar => Reason::LeadsTooFar(Empty {}),
        Timing::ClockExhausted => Reason::ClockExhausted(Empty {}),
        Timing::RetryUnverifiable { position } => Reason::RetryUnverifiable(proto::RetryUnverifiable { position: position.0 }),
        Timing::KeyConflict => Reason::KeyConflict(Empty {}),
        Timing::KeyExpired => Reason::KeyExpired(Empty {}),
    }
}

fn guard_sent(cause: Guard<'_>) -> Reason {
    let index = submit_refusal_step::ordinal;
    match cause {
        Guard::BasisRetired { guard, floor } => Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(), floor: Some(floor.0), guard_index: index(*guard),
        }),
        Guard::BasisAfterPredecessor { guard, predecessor } => Reason::BasisAfterPredecessor(refusal::BasisAfterPredecessor {
            guard_index: index(*guard), predecessor: predecessor.0,
        }),
        Guard::AssertFailed { guard, competitor } => Reason::AssertFailed(refusal::AssertFailed {
            guard_index: index(*guard), competitor_version: *competitor, ..Default::default()
        }),
        Guard::InvalidReadWitness { guard, answer_floor } => Reason::InvalidReadWitness(refusal::InvalidReadWitness {
            guard_index: index(*guard), answer_floor: answer_floor.map(|floor| floor.0),
        }),
        Guard::GlobalChanged => Reason::AssertFailed(Default::default()),
        Guard::GlobalChangedAt { guard } => Reason::AssertFailed(refusal::AssertFailed {
            guard_index: index(*guard), ..Default::default()
        }),
    }
}

fn mutation_sent(cause: Mutation<'_>) -> Reason {
    let index = submit_refusal_step::ordinal;
    match cause {
        Mutation::CounterBound { mutation } => naming(*mutation, Fault::CounterBound, |mutation_index| {
            Reason::CounterBound(refusal::CounterBound { mutation_index })
        }),
        Mutation::CounterType { mutation } => naming(*mutation, Fault::CounterType, |mutation_index| {
            Reason::CounterType(refusal::CounterType { mutation_index })
        }),
        Mutation::ZeroVector { mutation } => naming(*mutation, Fault::ZeroVector, |mutation_index| {
            Reason::ZeroVector(refusal::ZeroVector {
                mutation_index, code: rtdb_value::errors::VECTOR_ZERO_NORM.name.into(),
            })
        }),
        Mutation::InvalidMutation { mutation } => naming(*mutation, Fault::InvalidMutation, |mutation_index| {
            Reason::InvalidMutation(refusal::InvalidMutation { mutation_index })
        }),
        Mutation::Expired { mutation } => Reason::Expired(refusal::Expired { mutation_index: index(*mutation) }),
        Mutation::Erased { mutation, unit } => Reason::Erased(refusal::Erased {
            mutation_index: index(*mutation), unit: Bytes::copy_from_slice(unit),
        }),
    }
}

fn definition_sent(cause: Definition<'_>) -> Reason {
    match cause {
        Definition::UnknownTable { table } => Reason::UnknownTable(refusal::UnknownTable {
            table: Some(typed_wire::table_to_wire(table)),
        }),
        Definition::IncompatibleDefinition { mutation, table } => naming(*mutation, Fault::IncompatibleDefinition, |mutation_index| {
            Reason::IncompatibleDefinition(refusal::IncompatibleDefinition { mutation_index, table: Some(typed_wire::table_to_wire(table)) })
        }),
        Definition::IndexBuilding { mutation, coverage } => naming(*mutation, Fault::IndexBuilding, |mutation_index| {
            Reason::IndexBuilding(refusal::IndexBuilding { mutation_index, coverage: Some(typed_wire::coverage_to_wire(*coverage)) })
        }),
        Definition::Duplicate { table, index, mutation } => Reason::Duplicate(refusal::Duplicate {
            table: Some(typed_wire::table_to_wire(table)), index: index.clone(), mutation_index: mutation.and_then(submit_refusal_step::ordinal),
        }),
        Definition::InvalidPredicate { detail } => Reason::InvalidPredicate(refusal::InvalidPredicateDetail {
            code: rtdb_typed_model::errors::INVALID_PREDICATE.name.into(), detail: detail.clone(),
        }),
    }
}

fn access_sent(cause: Access<'_>) -> Reason {
    match cause {
        Access::Unauthorized => Reason::Forbidden(Empty {}),
        Access::Unsupported { feature } => Reason::Unsupported(proto::Unsupported { feature: feature.to_string() }),
        Access::IncarnationChanged => Reason::IncarnationChanged(Empty {}),
        Access::ProtectedRowUnreadable => Reason::ProtectedRowUnreadable(Empty {}),
        Access::ErasedAggregateField => Reason::ErasedAggregateField(Empty {}),
        Access::ConstraintAboveWriter => Reason::ConstraintAboveWriter(Empty {}),
    }
}

/// Disclose the bound and its fit/full bit only where the judge supplied them.
fn capacity_sent(capacity: &tx::Capacity) -> refusal::CapacityExceeded {
    capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {
        table: Some(typed_wire::table_to_wire(&disclosure.table)),
        index: disclosure.index.clone(),
        scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),
        full: Some(disclosure.full),
        contributing_mutation_indices: disclosure.contributors.mutations.iter().copied().collect(),
        first_crossing: disclosure.first_crossing.map(|crossing| refusal::capacity_exceeded::Crossing {
            mutation_index: Some(crossing.mutation_index),
            headroom: Some(crossing.headroom),
        }),
        exact_bound: Some(disclosure.exact_bound),
        ordered_attempt: None,
        pin_class: 0,
        pin_account: Default::default(),
    })
}

/// The class that the signed commitment of a recorded refusal binds, from the reason on the wire. `None` for a reason the
/// writer never records.
pub fn recorded_refusal_class(reason: &proto::Reason) -> Option<tx::decision::RefusalClass> {
    use tx::decision::RefusalClass;

    match reason {
        Reason::OutsideWindow(window) => window_class(window.side()),
        Reason::ClockExhausted(_) => Some(RefusalClass::ClockExhausted),
        Reason::CapacityExceeded(_) => Some(RefusalClass::Capacity),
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

/// Encode a typed refusal with its original mutation or guard index.
pub fn submit_refusal_to_wire(database: DatabaseId, refusal: &tx::Refusal) -> Reason {
    submit_refusal(database, refusal)
}

/// Reads what [`submit_refusal_to_wire`] says of a request. `None` for a reason that judges no request, such as missing evidence,
/// for one that leaves out the operation it is about, and for a conflict that does not name its judgement. [`crate::status::refused`]
/// reads those. A moved generation comes back as the failed guard that it is.
pub fn submit_refusal_from_wire(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    submit_refusal_received(reason)
}

fn malformed() -> Status { invalid_request_status("invalid typed submission refusal") }

fn capacity_received(cause: &refusal::CapacityExceeded) -> Result<Option<tx::Refusal>, Status> {
    if submit_refusal_w37_step::is_pin_register(cause.pin_class, cause.pin_account.is_empty()) { return Ok(None); }
    let Some(full) = cause.full else {
        return Ok(Some(tx::Refusal::CapacityExceeded(Box::new(tx::Capacity { disclosure: None }))));
    };
    let first_crossing = cause.first_crossing.as_ref().map(|crossing| Ok::<_, Status>(tx::BoundCrossing {
        mutation_index: crossing.mutation_index.ok_or_else(malformed)?,
        headroom: crossing.headroom.ok_or_else(malformed)?,
    })).transpose()?;
    Ok(Some(tx::Refusal::CapacityExceeded(Box::new(tx::Capacity { disclosure: Some(tx::CapacityDisclosure {
        table: typed_wire::table(cause.table.as_ref())?,
        index: cause.index.clone(),
        scope: cause.scope.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?,
        full,
        contributors: tx::BoundContributors {
            mutations: cause.contributing_mutation_indices.iter().copied().collect(),
        },
        first_crossing,
        exact_bound: cause.exact_bound.ok_or_else(malformed)?,
    }) }))))
}

/// Reads the reasons of one group. `None` for a reason of another group, or one that judges no request.
type Reader = fn(&Reason) -> Result<Option<tx::Refusal>, Status>;

/// The groups. No reason stands in two of them, so their order decides nothing.
const READERS: [Reader; 7] = [
    window_received, guard_received, mutation_received, definition_received, hold_received, whole_received, caller_received,
];

fn submit_refusal_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    for read in READERS {
        if let Some(refusal) = read(reason)? { return Ok(Some(refusal)); }
    }
    Ok(None)
}

fn window_side_received(side: refusal::outside_window::Side) -> Result<tx::WindowSide, Status> {
    use refusal::outside_window::Side;

    match side {
        Side::Early => Ok(tx::WindowSide::Early),
        Side::Late => Ok(tx::WindowSide::Late),
        Side::Unspecified => Err(malformed()),
    }
}

/// The refusals of the time that a submission asks for.
fn window_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    Ok(Some(match reason {
        Reason::OutsideWindow(window) => tx::Refusal::OutsideWindow(window_side_received(window.side())?),
        Reason::NotAfterPredecessor(cause) => tx::Refusal::NotAfterPredecessor {
            predecessor: Timestamp(cause.predecessor_micros.ok_or_else(malformed)?),
        },
        Reason::LeadsTooFar(_) => tx::Refusal::LeadsTooFar,
        Reason::ClockExhausted(_) => tx::Refusal::ClockExhausted,
        _ => return Ok(None),
    }))
}

/// The refusals that name a guard.
fn guard_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    let index = submit_refusal_w37_step::index;
    Ok(match reason {
        Reason::BasisRetired(cause) => submit_refusal_w41_step::retired_basis(cause.guard_index, cause.floor)
            .map(|(guard, floor)| tx::Refusal::BasisRetired { guard, floor: Version(floor) }),
        Reason::BasisAfterPredecessor(cause) => cause.guard_index
            .map(|guard| tx::Refusal::BasisAfterPredecessor { guard: index(guard), predecessor: Version(cause.predecessor) }),
        Reason::AssertFailed(cause) => cause.guard_index
            .map(|guard| tx::Refusal::AssertFailed { guard: index(guard), competitor: cause.competitor_version }),
        Reason::InvalidReadWitness(cause) => cause.guard_index
            .map(|guard| tx::Refusal::InvalidReadWitness { guard: index(guard), answer_floor: cause.answer_floor.map(Version) }),
        _ => None,
    })
}

/// The refusals that name an operation and little else.
fn mutation_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    let index = submit_refusal_w37_step::index;
    Ok(match reason {
        Reason::CounterBound(cause) => Some(tx::Refusal::CounterBound { mutation: index(cause.mutation_index) }),
        Reason::CounterType(cause) => Some(tx::Refusal::CounterType { mutation: index(cause.mutation_index) }),
        Reason::ZeroVector(cause) => Some(tx::Refusal::ZeroVector { mutation: index(cause.mutation_index) }),
        Reason::InvalidMutation(cause) => Some(tx::Refusal::InvalidMutation { mutation: index(cause.mutation_index) }),
        Reason::Expired(cause) => cause.mutation_index.map(|mutation| tx::Refusal::Expired { mutation: index(mutation) }),
        _ => None,
    })
}

/// The refusals of a table or an index.
fn definition_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    let index = submit_refusal_w37_step::index;
    Ok(Some(match reason {
        Reason::UnknownTable(cause) => {
            let Some(table) = &cause.table else { return Ok(None) };
            tx::Refusal::UnknownTable { table: typed_wire::table(Some(table))? }
        }
        Reason::IncompatibleDefinition(cause) => tx::Refusal::IncompatibleDefinition {
            mutation: index(cause.mutation_index), table: typed_wire::table(cause.table.as_ref())?,
        },
        Reason::IndexBuilding(cause) => tx::Refusal::IndexBuilding {
            mutation: index(cause.mutation_index),
            coverage: typed_wire::coverage(cause.coverage.as_ref().ok_or_else(malformed)?)?,
        },
        Reason::Duplicate(cause) => {
            let Some(table) = &cause.table else { return Ok(None) };
            tx::Refusal::Duplicate {
                table: typed_wire::table(Some(table))?, index: cause.index.clone(), mutation: cause.mutation_index.map(index),
            }
        }
        _ => return Ok(None),
    }))
}

/// The refusals of what stands at the place of an operation.
fn hold_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    let index = submit_refusal_w37_step::index;
    Ok(Some(match reason {
        Reason::Erased(cause) => {
            let Some(mutation) = cause.mutation_index else { return Ok(None) };
            tx::Refusal::Erased { mutation: index(mutation), unit: cause.unit.to_vec() }
        }
        _ => return Ok(None),
    }))
}

/// The refusals of a submission as a whole.
fn whole_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    Ok(Some(match reason {
        Reason::ProtectedRowUnreadable(_) => tx::Refusal::ProtectedRowUnreadable,
        Reason::ErasedAggregateField(_) => tx::Refusal::ErasedAggregateField,
        Reason::InvalidPredicate(cause) => tx::Refusal::InvalidPredicate { detail: cause.detail.clone() },
        Reason::ConstraintAboveWriter(_) => tx::Refusal::ConstraintAboveWriter,
        Reason::RetryUnverifiable(cause) => tx::Refusal::RetryUnverifiable { position: Version(cause.position) },
        Reason::KeyConflict(_) => tx::Refusal::KeyConflict,
        Reason::KeyExpired(_) => tx::Refusal::KeyExpired,
        _ => return Ok(None),
    }))
}

/// The refusals of the caller, of what it may use and of what it asks to keep.
fn caller_received(reason: &Reason) -> Result<Option<tx::Refusal>, Status> {
    Ok(Some(match reason {
        Reason::CapacityExceeded(cause) => return capacity_received(cause),
        Reason::Forbidden(_) => tx::Refusal::Unauthorized,
        Reason::Unsupported(cause) => tx::Refusal::Unsupported { feature: cause.feature.clone().into() },
        Reason::IncarnationChanged(_) => tx::Refusal::IncarnationChanged,
        _ => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;

    #[test]
    fn a_recorded_refusal_keeps_its_signed_class_on_the_wire() {
        use tx::{Refusal, WindowSide, decision::RefusalClass};

        for refusal in [
            Refusal::OutsideWindow(WindowSide::Early), Refusal::OutsideWindow(WindowSide::Late), Refusal::ClockExhausted,
        ] {
            let reason = submit_refusal_to_wire(DatabaseId([1; 16]), &refusal);
            assert_eq!(recorded_refusal_class(&reason), RefusalClass::of(&refusal));
            assert!(recorded_refusal_class(&reason).is_some());
        }
        let reason = submit_refusal_to_wire(DatabaseId([1; 16]), &Refusal::KeyConflict);
        assert_eq!(recorded_refusal_class(&reason), None);
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn an_unrepresentable_mutation_preserves_the_failure_class() {
        let mutation = u32::MAX as usize + 1;
        let encode = |refusal| submit_refusal_to_wire(DatabaseId([1; 16]), &refusal);
        assert!(matches!(encode(tx::Refusal::CounterBound { mutation }), Reason::IncompleteHistory(_)));
        assert!(matches!(encode(tx::Refusal::ZeroVector { mutation }), Reason::IncompleteHistory(_)));
        assert!(matches!(encode(tx::Refusal::InvalidMutation { mutation }), Reason::InvalidRequest(_)));
        assert!(matches!(encode(tx::Refusal::CounterType { mutation: mutation - 1 }),
            Reason::CounterType(cause) if cause.mutation_index == u32::MAX));
    }

    #[test]
    fn a_moved_generation_is_the_failed_guard_that_names_it() {
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::GlobalChangedAt { guard: 1 }),
            Reason::AssertFailed(refusal::AssertFailed { guard_index: Some(1), ..Default::default() }),
        );
    }

    #[test]
    fn an_ended_answer_names_its_guard_and_the_position_from_which_answers_are_held() {
        for answer_floor in [None, Some(rtdb_storage_encoding::coord::Version(40))] {
            assert_eq!(
                submit_refusal(DatabaseId([1; 16]), &tx::Refusal::InvalidReadWitness { guard: 2, answer_floor }),
                proto::Reason::InvalidReadWitness(proto::refusal::InvalidReadWitness {
                    guard_index: Some(2), answer_floor: answer_floor.map(|floor| floor.0),
                }),
            );
        }
        let old = rtdb_value::error::Anomaly::from_code(
            public::INVALID_READ_WITNESS.code(), "old",
        );
        for (error, answer_floor) in [(old.clone(), None), (old.with_answer_floor(40), Some(40))] {
            assert_eq!(crate::status::reason_for_anomaly(&error), proto::Reason::InvalidReadWitness(
                proto::refusal::InvalidReadWitness { guard_index: None, answer_floor },
            ));
        }
    }

    #[test]
    fn assert_failed_refusal_encodes_competitor_version() {
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::AssertFailed { guard: 2, competitor: Some(42) }),
            proto::Reason::AssertFailed(proto::refusal::AssertFailed {
                guard_index: Some(2),
                competitor_version: Some(42),
            }),
        );
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::AssertFailed { guard: 0, competitor: None }),
            proto::Reason::AssertFailed(proto::refusal::AssertFailed {
                guard_index: Some(0),
                competitor_version: None,
            }),
        );
    }

    #[test]
    fn a_refusal_that_judges_a_request_comes_back_from_the_wire() {
        use tx::{Refusal, WindowSide};

        let table = rtdb_typed_model::model::TableName::new("app", "docs").unwrap();
        let disclosure = tx::CapacityDisclosure {
            table: table.clone(), index: "spend".into(), scope: vec![rtdb_typed_model::model::Value::Bool(true)], full: true,
            contributors: tx::BoundContributors { mutations: [1].into() },
            first_crossing: Some(tx::BoundCrossing { mutation_index: 1, headroom: 4 }), exact_bound: false,
        };
        for refusal in [
            Refusal::OutsideWindow(WindowSide::Late), Refusal::NotAfterPredecessor { predecessor: Timestamp(-3) }, Refusal::LeadsTooFar,
            Refusal::BasisRetired { guard: 1, floor: Version(9) }, Refusal::BasisAfterPredecessor { guard: 0, predecessor: Version(2) },
            Refusal::AssertFailed { guard: 2, competitor: Some(8) }, Refusal::CounterBound { mutation: 3 }, Refusal::Expired { mutation: 0 },
            Refusal::InvalidReadWitness { guard: 1, answer_floor: Some(Version(6)) }, Refusal::UnknownTable { table: table.clone() },
            Refusal::IncompatibleDefinition { mutation: 1, table: table.clone() },
            Refusal::RetryUnverifiable { position: Version(4) }, Refusal::KeyConflict, Refusal::KeyExpired, Refusal::Unauthorized,
            Refusal::Erased { mutation: 0, unit: vec![7; 16] }, Refusal::Duplicate { table, index: "by_name".into(), mutation: Some(1) },
            Refusal::CapacityExceeded(Box::new(tx::Capacity { disclosure: None })),
            Refusal::CapacityExceeded(Box::new(tx::Capacity { disclosure: Some(disclosure) })),
        ] {
            for refusal in [refusal.clone(), refusal] {
                let reason = submit_refusal_to_wire(DatabaseId([1; 16]), &refusal);
                assert_eq!(submit_refusal_from_wire(&reason).unwrap(), Some(refusal));
            }
        }
    }

    #[test]
    fn a_reason_that_judges_no_request_is_no_submit_refusal() {
        for refusal in [tx::Refusal::EvidenceUnavailable] {
            let reason = submit_refusal_to_wire(DatabaseId([1; 16]), &refusal);
            assert_eq!(submit_refusal_from_wire(&reason).unwrap(), None);
        }
        assert_eq!(submit_refusal_from_wire(&Reason::AssertFailed(Default::default())).unwrap(), None);
        assert_eq!(submit_refusal_from_wire(&Reason::Fenced(crate::v1::tables::Fenced { epoch: Some(3) })).unwrap(), None);
        assert_eq!(submit_refusal_from_wire(&Reason::Conflict(Default::default())).unwrap(), None);
        assert!(submit_refusal_from_wire(&Reason::OutsideWindow(Default::default())).is_err());
    }
}
