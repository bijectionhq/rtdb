//! Protobuf codec for adapter refusals carried by submit frames and stored receipts.

use rtdb_index::lifecycle::{SectionCoverage, StageLease};
use rtdb_typed::generation_floor::GenerationFloor;
use rtdb_typed::submit::{
    BoundContributors, BoundCrossing, Capacity, CapacityDisclosure, Refusal, SubmitSite, WindowSide,
};
use rtdb_value::{
    coord::Version as LogVersion,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use proto::adapter_refusal::{CapacityExceeded, GuardVersion, IncompatibleDefinition, IndexBuilding, Kind, StageHeld};
use super::{array, fences, index, invalid, proto, required, typed};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod refusal_step;

use refusal_step::{Disclosure, disclosure, indices_rise, optional_ordinal, ordinal, owner_fits};

fn submit_site(site: SubmitSite) -> i32 {
    (match site {
        SubmitSite::Condition => proto::SubmitSite::Condition,
        SubmitSite::Primary => proto::SubmitSite::Primary,
        SubmitSite::Alternative => proto::SubmitSite::Alternative,
    }) as i32
}

fn submit_site_of(site: i32) -> Result<SubmitSite> {
    match proto::SubmitSite::try_from(site) {
        Ok(proto::SubmitSite::Condition) => Ok(SubmitSite::Condition),
        Ok(proto::SubmitSite::Primary) => Ok(SubmitSite::Primary),
        Ok(proto::SubmitSite::Alternative) => Ok(SubmitSite::Alternative),
        _ => Err(invalid("A refusal names an invalid submission site")),
    }
}

pub(crate) fn adapter_refusal(refusal: &Refusal) -> Result<proto::AdapterRefusal> {
    let (site, cause) = refusal.site_and_cause();
    let kind = cause_kind(cause)?;
    let site = site.map(submit_site);
    Ok(proto::AdapterRefusal { kind: Some(kind), site })
}

/// The stored form of a cause. This match names every cause, so a new one has to say which of them records it, or that none does.
fn cause_kind(cause: &Refusal) -> Result<Kind> {
    match *cause {
        Refusal::OutsideWindow(_) | Refusal::NotAfterPredecessor { .. } | Refusal::LeadsTooFar | Refusal::ClockExhausted
        | Refusal::RetryUnverifiable { .. } => clock_kind(cause),
        Refusal::BasisRetired { .. } | Refusal::BasisAfterPredecessor { .. } | Refusal::AssertFailed { .. }
        | Refusal::GenerationBelowFloor { .. } | Refusal::Erased { .. } | Refusal::Fence(_) => barrier_kind(cause),
        Refusal::CounterBound { .. } | Refusal::CounterType { .. } | Refusal::ZeroVector { .. } | Refusal::Expired { .. }
        | Refusal::RowDeadline { .. } | Refusal::RowAbsent { .. } | Refusal::InvalidMutation { .. } => mutation_kind(cause),
        Refusal::KeyConflict | Refusal::KeyExpired | Refusal::InvalidKey | Refusal::EvidenceUnavailable | Refusal::ReservationDeferred { .. } => key_kind(cause),
        Refusal::IndexBuilding { .. } | Refusal::StageHeld { .. } | Refusal::UnknownTable { .. }
        | Refusal::IncompatibleDefinition { .. } => table_kind(cause),
        Refusal::Duplicate { .. } | Refusal::CapacityExceeded(_) => index_kind(cause),
        Refusal::HistoryRegressed { .. } | Refusal::StoredContradiction { .. } | Refusal::ProtectedRowUnreadable | Refusal::InvalidReadWitness { .. } | Refusal::ErasedAggregateField
        | Refusal::BoundUnread { .. } | Refusal::UniqueUnread(_) | Refusal::ScopedHoldersUnread(_) | Refusal::ScopedEvidenceMoved | Refusal::ArmObservationsUnread(_) | Refusal::HoldDestinationsUnread(_)
        | Refusal::ConstraintAboveWriter | Refusal::Reaction(_) | Refusal::IncarnationChanged | Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. }
        | Refusal::Unauthorized | Refusal::Unsupported { .. } | Refusal::BindingClosed { .. } | Refusal::BindingConflict { .. } | Refusal::BindingProposalExpired { .. }
        | Refusal::BindingUnread { .. } | Refusal::BindingParked | Refusal::DescendantBindingUnread { .. } | Refusal::BindingProbeRetired
        | Refusal::InvalidPredicate { .. } | Refusal::UnitIdTooShort | Refusal::HoldUnfound { .. } => Err(unrecorded()),
        Refusal::At { .. } => Err(invalid("A refusal has more than one submission site")),
    }
}

/// The answer to a refusal that no stored receipt can hold.
fn unrecorded() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admission refusal is answered without a record")
}

fn clock_kind(cause: &Refusal) -> Result<Kind> {
    Ok(match *cause {
        Refusal::OutsideWindow(side) => Kind::OutsideWindow(window_side(side)),
        Refusal::NotAfterPredecessor { predecessor } => Kind::NotAfterPredecessor(predecessor.0),
        Refusal::LeadsTooFar => Kind::LeadsTooFar(proto::Empty {}),
        Refusal::ClockExhausted => Kind::ClockExhausted(proto::Empty {}),
        Refusal::RetryUnverifiable { position } => Kind::RetryUnverifiable(position.0),
        _ => return Err(unrecorded()),
    })
}

fn window_side(side: WindowSide) -> i32 {
    (match side {
        WindowSide::Early => proto::WindowSide::Early,
        WindowSide::Late => proto::WindowSide::Late,
    }) as i32
}

fn barrier_kind(cause: &Refusal) -> Result<Kind> {
    let guard_version = |guard: usize, version: LogVersion| GuardVersion { guard: Some(ordinal(guard)), version: Some(version.0) };
    Ok(match *cause {
        Refusal::BasisRetired { guard, floor } => Kind::BasisRetired(guard_version(guard, floor)),
        Refusal::BasisAfterPredecessor { guard, predecessor } => Kind::BasisAfterPredecessor(guard_version(guard, predecessor)),
        Refusal::AssertFailed { guard, .. } => Kind::AssertFailed(ordinal(guard)),
        Refusal::GenerationBelowFloor { mutation, protection, generation, floor } => {
            Kind::GenerationBelowFloor(proto::adapter_refusal::GenerationBelowFloor {
                mutation: Some(ordinal(mutation)), protection: Some(protection.to_vec()), generation: Some(generation), minimum: minimum(floor),
            })
        }
        Refusal::Erased { mutation, ref unit } => Kind::Erased(proto::adapter_refusal::Erased { mutation: Some(ordinal(mutation)), unit: Some(unit.clone()) }),
        Refusal::Fence(cause) => Kind::Fence(fences::refusal(cause)),
        _ => return Err(unrecorded()),
    })
}

fn mutation_kind(cause: &Refusal) -> Result<Kind> {
    Ok(match *cause {
        Refusal::CounterBound { mutation } => Kind::CounterBound(ordinal(mutation)),
        Refusal::CounterType { mutation } => Kind::CounterType(ordinal(mutation)),
        Refusal::ZeroVector { mutation } => Kind::ZeroVector(ordinal(mutation)),
        Refusal::Expired { mutation } => Kind::Expired(ordinal(mutation)),
        Refusal::RowDeadline { mutation } => Kind::RowDeadline(ordinal(mutation)),
        Refusal::RowAbsent { mutation } => Kind::RowAbsent(ordinal(mutation)),
        Refusal::InvalidMutation { mutation } => Kind::InvalidMutation(ordinal(mutation)),
        _ => return Err(unrecorded()),
    })
}

fn key_kind(cause: &Refusal) -> Result<Kind> {
    Ok(match *cause {
        Refusal::KeyConflict => Kind::KeyConflict(proto::Empty {}),
        Refusal::KeyExpired => Kind::KeyExpired(proto::Empty {}),
        Refusal::InvalidKey => Kind::InvalidKey(proto::Empty {}),
        Refusal::EvidenceUnavailable => Kind::EvidenceUnavailable(proto::Empty {}),
        Refusal::ReservationDeferred { until } => return Err(crate::model::reservation_deferred(until)),
        _ => return Err(unrecorded()),
    })
}

fn table_kind(cause: &Refusal) -> Result<Kind> {
    use crate::family::words::table;
    Ok(match *cause {
        Refusal::IndexBuilding { mutation, coverage } => Kind::IndexBuilding(IndexBuilding {
            mutation: Some(ordinal(mutation)), held: Some(coverage.held), missing: Some(coverage.missing), owners: Some(coverage.owners),
        }),
        Refusal::StageHeld { mutation, ref owner } => Kind::StageHeld(StageHeld {
            mutation: Some(ordinal(mutation)), owner: Some(owner.clone()),
        }),
        Refusal::UnknownTable { table: ref name } => Kind::UnknownTable(table(name)),
        Refusal::IncompatibleDefinition { mutation, table: ref name } => Kind::IncompatibleDefinition(IncompatibleDefinition {
            mutation: Some(ordinal(mutation)), table: Some(table(name)),
        }),
        _ => return Err(unrecorded()),
    })
}

/// A floor past the last generation is stored as none.
fn minimum(floor: GenerationFloor) -> Option<u64> {
    match floor {
        GenerationFloor::AtLeast(minimum) => Some(minimum),
        GenerationFloor::Exhausted => None,
    }
}

fn index_kind(cause: &Refusal) -> Result<Kind> {
    use crate::family::words::table;
    Ok(match *cause {
        Refusal::Duplicate { table: ref name, ref index, mutation } => Kind::Duplicate(proto::adapter_refusal::Duplicate {
            table: Some(table(name)), index: Some(index.clone()), mutation: optional_ordinal(mutation),
        }),
        Refusal::CapacityExceeded(ref capacity) => Kind::CapacityExceeded(
            capacity.disclosure.as_ref().map_or_else(CapacityExceeded::default, |disclosure| CapacityExceeded {
                table: Some(table(&disclosure.table)),
                index: Some(disclosure.index.clone()),
                scope: disclosure.scope.iter().map(typed::value).collect(),
                full: Some(disclosure.full),
                contributing_mutation_indices: disclosure.contributors.mutations.iter().copied().collect(),
                contributing_condition_add_indices: disclosure.contributors.condition_adds.iter().copied().collect(),
                first_crossing: disclosure.first_crossing.map(|crossing| proto::adapter_refusal::capacity_exceeded::Crossing {
                    mutation_index: Some(crossing.mutation_index),
                    headroom: Some(crossing.headroom),
                    site: submit_site(crossing.site),
                }),
                exact_bound: Some(disclosure.exact_bound),
            }),
        ),
        _ => return Err(unrecorded()),
    })
}

pub(crate) fn adapter_refusal_of(refusal: proto::AdapterRefusal) -> Result<Refusal> {
    let cause = cause_of(required(refusal.kind, "a refusal's kind")?)?;
    let site = refusal.site.map(submit_site_of).transpose()?;
    Ok(if let Some(site) = site { cause.at(site) } else { cause })
}

/// The cause that a stored refusal names. This match names every stored kind, so a new one has to say which of them reads it.
fn cause_of(kind: Kind) -> Result<Refusal> {
    match kind {
        Kind::OutsideWindow(_) | Kind::NotAfterPredecessor(_) | Kind::LeadsTooFar(_) | Kind::ClockExhausted(_) | Kind::RetryUnverifiable(_) => clock_cause(kind),
        Kind::BasisRetired(_) | Kind::BasisAfterPredecessor(_) | Kind::AssertFailed(_) | Kind::GenerationBelowFloor(_)
        | Kind::Erased(_) | Kind::Fence(_) => barrier_cause(kind),
        Kind::CounterBound(_) | Kind::CounterType(_) | Kind::ZeroVector(_) | Kind::Expired(_) | Kind::RowDeadline(_)
        | Kind::RowAbsent(_) | Kind::InvalidMutation(_) => mutation_cause(kind),
        Kind::KeyConflict(_) | Kind::KeyExpired(_) | Kind::InvalidKey(_) | Kind::EvidenceUnavailable(_) => key_cause(kind),
        Kind::IndexBuilding(_) | Kind::StageHeld(_) | Kind::UnknownTable(_) | Kind::IncompatibleDefinition(_) => table_cause(kind),
        Kind::Duplicate(_) | Kind::CapacityExceeded(_) => index_cause(kind),
    }
}

fn misread() -> Anomaly { invalid("A stored refusal was read as one of another kind") }

fn clock_cause(kind: Kind) -> Result<Refusal> {
    Ok(match kind {
        Kind::OutsideWindow(side) => Refusal::OutsideWindow(window_side_of(side)?),
        Kind::NotAfterPredecessor(predecessor) => Refusal::NotAfterPredecessor { predecessor: Timestamp(predecessor) },
        Kind::LeadsTooFar(_) => Refusal::LeadsTooFar,
        Kind::ClockExhausted(_) => Refusal::ClockExhausted,
        Kind::RetryUnverifiable(position) => Refusal::RetryUnverifiable { position: LogVersion(position) },
        _ => return Err(misread()),
    })
}

fn window_side_of(side: i32) -> Result<WindowSide> {
    match proto::WindowSide::try_from(side) {
        Ok(proto::WindowSide::Early) => Ok(WindowSide::Early),
        Ok(proto::WindowSide::Late) => Ok(WindowSide::Late),
        Ok(proto::WindowSide::Unspecified) | Err(_) => Err(invalid("A tx outcome record names no window side")),
    }
}

fn barrier_cause(kind: Kind) -> Result<Refusal> {
    let guard = |version: GuardVersion| -> Result<(usize, LogVersion)> {
        Ok((index(required(version.guard, "a refused guard")?, "refused guard")?, LogVersion(required(version.version, "a refused guard's version")?)))
    };
    Ok(match kind {
        Kind::BasisRetired(version) => { let (guard, floor) = guard(version)?; Refusal::BasisRetired { guard, floor } }
        Kind::BasisAfterPredecessor(version) => {
            let (guard, predecessor) = guard(version)?;
            Refusal::BasisAfterPredecessor { guard, predecessor }
        }
        Kind::AssertFailed(guard) => Refusal::AssertFailed { guard: index(guard, "failed assertion")?, competitor: None },
        Kind::GenerationBelowFloor(denied) => generation_below_floor_of(denied)?,
        Kind::Erased(erased) => Refusal::Erased {
            mutation: index(required(erased.mutation, "an erased unit's mutation")?, "refused mutation")?,
            unit: required(erased.unit, "an erased unit")?,
        },
        Kind::Fence(cause) => Refusal::Fence(fences::refusal_of(cause)?),
        _ => return Err(misread()),
    })
}

fn generation_below_floor_of(denied: proto::adapter_refusal::GenerationBelowFloor) -> Result<Refusal> {
    Ok(Refusal::GenerationBelowFloor {
        mutation: index(required(denied.mutation, "a generation refusal's mutation index")?, "refused mutation")?,
        protection: array(required(denied.protection, "a generation refusal's protection")?, "wrapping protection")?,
        generation: required(denied.generation, "the refused generation")?,
        floor: denied.minimum.map_or(GenerationFloor::Exhausted, GenerationFloor::AtLeast),
    })
}

fn mutation_cause(kind: Kind) -> Result<Refusal> {
    Ok(match kind {
        Kind::CounterBound(mutation) => Refusal::CounterBound { mutation: index(mutation, "refused mutation")? },
        Kind::CounterType(mutation) => Refusal::CounterType { mutation: index(mutation, "refused mutation")? },
        Kind::ZeroVector(mutation) => Refusal::ZeroVector { mutation: index(mutation, "refused mutation")? },
        Kind::Expired(mutation) => Refusal::Expired { mutation: index(mutation, "refused mutation")? },
        Kind::RowDeadline(mutation) => Refusal::RowDeadline { mutation: index(mutation, "refused mutation")? },
        Kind::RowAbsent(mutation) => Refusal::RowAbsent { mutation: index(mutation, "refused mutation")? },
        Kind::InvalidMutation(mutation) => Refusal::InvalidMutation { mutation: index(mutation, "refused mutation")? },
        _ => return Err(misread()),
    })
}

fn key_cause(kind: Kind) -> Result<Refusal> {
    Ok(match kind {
        Kind::KeyConflict(_) => Refusal::KeyConflict,
        Kind::KeyExpired(_) => Refusal::KeyExpired,
        Kind::InvalidKey(_) => Refusal::InvalidKey,
        Kind::EvidenceUnavailable(_) => Refusal::EvidenceUnavailable,
        _ => return Err(misread()),
    })
}

fn table_cause(kind: Kind) -> Result<Refusal> {
    Ok(match kind {
        Kind::IndexBuilding(building) => Refusal::IndexBuilding {
            mutation: index(required(building.mutation, "a building index's mutation")?, "refused mutation")?,
            coverage: SectionCoverage {
                held: required(building.held, "held sections")?,
                missing: required(building.missing, "missing sections")?,
                owners: required(building.owners, "section owners")?,
            },
        },
        Kind::StageHeld(held) => stage_held_of(held)?,
        Kind::UnknownTable(table) => Refusal::UnknownTable { table: typed::table_name_of(Some(table))? },
        Kind::IncompatibleDefinition(incompatible) => Refusal::IncompatibleDefinition {
            mutation: index(required(incompatible.mutation, "an incompatible definition's mutation")?, "refused mutation")?,
            table: typed::table_name_of(incompatible.table)?,
        },
        _ => return Err(misread()),
    })
}

fn index_cause(kind: Kind) -> Result<Refusal> {
    Ok(match kind {
        Kind::Duplicate(duplicate) => Refusal::Duplicate {
            table: typed::table_name_of(duplicate.table)?,
            index: required(duplicate.index, "a duplicate index's name")?,
            mutation: duplicate.mutation.map(|ordinal| index(ordinal, "refused mutation")).transpose()?,
        },
        Kind::CapacityExceeded(capacity) => Refusal::CapacityExceeded(Box::new(Capacity { disclosure: capacity_disclosure_of(capacity)? })),
        _ => return Err(misread()),
    })
}

fn stage_held_of(held: proto::adapter_refusal::StageHeld) -> Result<Refusal> {
    let owner = required(held.owner, "a held stage's owner")?;
    if !owner_fits(owner.len(), StageLease::MAX_OWNER_BYTES) {
        return Err(invalid("A held stage's owner exceeds the lease owner limit"));
    }
    Ok(Refusal::StageHeld { mutation: index(required(held.mutation, "a held stage's mutation")?, "refused mutation")?, owner })
}

fn capacity_disclosure_of(capacity: proto::adapter_refusal::CapacityExceeded) -> Result<Option<CapacityDisclosure>> {
    let ordered = indices_rise(&capacity.contributing_mutation_indices) && indices_rise(&capacity.contributing_condition_add_indices);
    match disclosure(capacity.full, ordered, capacity == proto::adapter_refusal::CapacityExceeded::default()) {
        Disclosure::Stated { full } => stated_bound_of(capacity, full).map(Some),
        Disclosure::Withheld => Ok(None),
        Disclosure::Malformed => Err(invalid("Invalid capacity disclosure")),
    }
}

fn stated_bound_of(capacity: proto::adapter_refusal::CapacityExceeded, full: bool) -> Result<CapacityDisclosure> {
    Ok(CapacityDisclosure {
        table: typed::table_name_of(capacity.table)?,
        index: required(capacity.index, "a refused bound's index")?,
        scope: capacity.scope.into_iter().map(|value| typed::value_of(Some(value))).collect::<Result<_>>()?,
        full,
        exact_bound: required(capacity.exact_bound, "whether a refused bound is exact")?,
        contributors: BoundContributors {
            mutations: capacity.contributing_mutation_indices.into_iter().collect(),
            condition_adds: capacity.contributing_condition_add_indices.into_iter().collect(),
        },
        first_crossing: capacity.first_crossing.map(bound_crossing_of).transpose()?,
    })
}

fn bound_crossing_of(crossing: proto::adapter_refusal::capacity_exceeded::Crossing) -> Result<BoundCrossing> {
    Ok(BoundCrossing {
        site: submit_site_of(crossing.site)?,
        mutation_index: required(crossing.mutation_index, "the crossing mutation of a bound")?,
        headroom: required(crossing.headroom, "the headroom of a bound")?,
    })
}
