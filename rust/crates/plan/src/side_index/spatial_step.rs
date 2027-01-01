//! Admission and orientation of dependent spatial lookups.

use crate::{BinaryOp, ScalarId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DistanceSide { Left, Right }

/// The opposite operand must be a fixed upper bound on the distance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (op is Lt || op is LtEq) && fixed_right { Some(DistanceSide::Left) }
        else if (op is Gt || op is GtEq) && fixed_left { Some(DistanceSide::Right) }
        else { None },
))]
pub(super) fn distance_step(op: BinaryOp, fixed_left: bool, fixed_right: bool) -> Option<DistanceSide> {
    match op {
        BinaryOp::Lt | BinaryOp::LtEq => if fixed_right { Some(DistanceSide::Left) } else { None },
        BinaryOp::Gt | BinaryOp::GtEq => if fixed_left { Some(DistanceSide::Right) } else { None },
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Probe { Direct, Named }

/// A comparison admits only ST_Distance or two-argument SPATIAL_DISTANCE. Standalone predicates must themselves bound a region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(Probe::Named) <==> (!comparison && scalar is SpatialMatch && extra > 0),
    out == Some(Probe::Direct) <==> (
        (comparison && (scalar is StDistance || scalar is SpatialDistance) && extra == 0)
        || (!comparison && scalar is StDWithin && extra == 1 && fixed_radius)
        || (!comparison && extra == 0 && (scalar is StIntersects || scalar is StContains
            || scalar is StWithin || scalar is StCovers || scalar is StCoveredBy || scalar is StTouches
            || scalar is StCrosses || scalar is StOverlaps || scalar is StEquals))),
))]
pub(super) fn probe_step(scalar: ScalarId, comparison: bool, extra: usize, fixed_radius: bool) -> Option<Probe> {
    match (comparison, scalar, extra) {
        (true, ScalarId::StDistance | ScalarId::SpatialDistance, 0)
        | (false, ScalarId::StIntersects | ScalarId::StContains | ScalarId::StWithin
            | ScalarId::StCovers | ScalarId::StCoveredBy | ScalarId::StTouches | ScalarId::StCrosses
            | ScalarId::StOverlaps | ScalarId::StEquals, 0) => Some(Probe::Direct),
        (false, ScalarId::StDWithin, 1) if fixed_radius => Some(Probe::Direct),
        (false, ScalarId::SpatialMatch, n) if n > 0 => Some(Probe::Named),
        _ => None,
    }
}

/// A constructor must be fixed for one invocation and depend on at least one outer slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (fixed && captured && (
        (arity == 1 && (scalar is StGeomFromWkb || scalar is StGeomFromText || scalar is StGeomFromGeoJson))
        || (arity == 2 && scalar is StMakePoint) || (arity == 4 && scalar is StMakeEnvelope))),
))]
pub(super) fn region_step(scalar: ScalarId, arity: usize, fixed: bool, captured: bool) -> bool {
    fixed && captured && matches!((scalar, arity),
        (ScalarId::StGeomFromWkb | ScalarId::StGeomFromText | ScalarId::StGeomFromGeoJson, 1)
        | (ScalarId::StMakePoint, 2) | (ScalarId::StMakeEnvelope, 4))
}

/// Reversing the candidate test leaves the exact join predicate untouched.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (
        (extra == 1 && fixed_radius && name@ == "within_distance"@)
        || (extra == 0 && (name@ == "contains"@ || name@ == "within"@ || name@ == "covers"@
            || name@ == "covered_by"@ || name@ == "intersects"@ || name@ == "equals"@
            || name@ == "touches"@ || name@ == "crosses"@ || name@ == "overlaps"@))),
    out matches Some(inverse) ==> inverse@ == (
        if name@ == "contains"@ { "within"@ }
        else if name@ == "within"@ { "contains"@ }
        else if name@ == "covers"@ { "covered_by"@ }
        else if name@ == "covered_by"@ { "covers"@ }
        else { name@ }),
))]
pub(super) fn inverse_step(name: &str, extra: usize, fixed_radius: bool) -> Option<&str> {
    if extra == 1 && fixed_radius && name == "within_distance" { return Some(name); }
    if extra != 0 { return None; }
    if name == "contains" { return Some("within"); }
    if name == "within" { return Some("contains"); }
    if name == "covers" { return Some("covered_by"); }
    if name == "covered_by" { return Some("covers"); }
    if name == "intersects" || name == "equals" || name == "touches" || name == "crosses" || name == "overlaps" {
        return Some(name);
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn distance_requires_a_fixed_radius_and_the_correct_comparison_direction() {
    assert!(matches!(distance_step(BinaryOp::GtEq, true, false), Some(DistanceSide::Right)));
    assert!(distance_step(BinaryOp::Lt, true, false).is_none());
    assert!(probe_step(ScalarId::StDistance, false, 0, false).is_none());
    assert!(matches!(probe_step(ScalarId::StDistance, true, 0, false), Some(Probe::Direct)));
    assert!(matches!(probe_step(ScalarId::SpatialDistance, true, 0, false), Some(Probe::Direct)));
    assert!(probe_step(ScalarId::SpatialDistance, true, 1, true).is_none());
    assert!(probe_step(ScalarId::SpatialDistance, false, 0, false).is_none());
    assert!(probe_step(ScalarId::StDWithin, false, 1, false).is_none());
    assert!(matches!(probe_step(ScalarId::StDWithin, false, 1, true), Some(Probe::Direct)));
    assert!(!region_step(ScalarId::StMakePoint, 2, true, false));
    assert!(!region_step(ScalarId::StMakePoint, 1, true, true));
    assert!(region_step(ScalarId::StMakePoint, 2, true, true));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn spatial_match_inversion_is_involutive_and_checks_the_tail() {
    for name in ["contains", "within", "covers", "covered_by", "intersects", "equals", "touches", "crosses", "overlaps"] {
        let inverse = inverse_step(name, 0, false).unwrap();
        assert_eq!(inverse_step(inverse, 0, false), Some(name));
        assert_eq!(inverse_step(name, 1, true), None);
    }
    assert_eq!(inverse_step("covers", 0, false), Some("covered_by"));
    assert_eq!(inverse_step("within_distance", 1, true), Some("within_distance"));
    assert_eq!(inverse_step("within_distance", 1, false), None);
    assert_eq!(inverse_step("disjoint", 0, true), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind {
        crate::JoinKind::Inner => Some(crate::ApplyKind::Inner),
        crate::JoinKind::Left => Some(crate::ApplyKind::Left),
        _ => None,
    },
))]
pub(super) fn join_step(kind: crate::JoinKind) -> Option<crate::ApplyKind> {
    match kind {
        crate::JoinKind::Inner => Some(crate::ApplyKind::Inner),
        crate::JoinKind::Left => Some(crate::ApplyKind::Left),
        _ => None,
    }
}

/// A dependent lookup cannot replace an existing point or nullness restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (stored && !points && !nullness),
))]
pub(super) fn scan_step(stored: bool, points: bool, nullness: bool) -> bool {
    stored && !points && !nullness
}

/// Both the scan and the join predicate can already refer to SQL parameters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= predicate && out >= source && (out == predicate || out == source),
))]
pub(super) fn first_slot_step(predicate: usize, source: usize) -> usize {
    if predicate >= source { predicate } else { source }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (first + used <= usize::MAX),
    out matches Some(index) ==> index == first + used,
))]
pub(super) fn slot_step(first: usize, used: usize) -> Option<usize> {
    first.checked_add(used)
}

/// A hash equality must turn into a stored key compared to a slot of this Apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if index >= first { Some(column) } else { None },
))]
pub(super) fn key_step<T>(column: T, index: usize, first: usize) -> Option<T> {
    if index < first { None } else { Some(column) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_name && generation == proposed ==> call_requires(covers_keys, ()),
    ensures
        !same_name || generation != proposed ==> !out,
        same_name && generation == proposed ==> call_ensures(covers_keys, (), out),
))]
pub(super) fn partition_step<F: FnOnce() -> bool>(same_name: bool, generation: u64, proposed: u64, covers_keys: F) -> bool {
    same_name && generation == proposed && covers_keys()
}

/// At equal cost the probe is admitted. A cheaper independent claim stays in place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match existing { Some(cost) => candidate <= cost, None => true },
))]
pub(super) fn cost_step(existing: Option<u64>, candidate: u64) -> bool {
    match existing {
        Some(cost) => candidate <= cost,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn dependent_slots_follow_both_parameter_spaces_without_wrapping() {
    assert_eq!(first_slot_step(3, 5), 5);
    assert_eq!(first_slot_step(7, 5), 7);
    assert_eq!(slot_step(7, 2), Some(9));
    assert_eq!(slot_step(usize::MAX, 1), None);
    assert_eq!(key_step(42, 6, 7), None);
    assert_eq!(key_step(42, 7, 7), Some(42));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn dependent_claims_preserve_join_kind_restrictions_and_cost_ties() {
    assert_eq!(join_step(crate::JoinKind::Left), Some(crate::ApplyKind::Left));
    assert_eq!(join_step(crate::JoinKind::Right), None);
    assert!(scan_step(true, false, false));
    assert!(!scan_step(true, false, true));
    assert!(!scan_step(true, true, false));
    assert!(!scan_step(false, false, false));
    assert!(partition_step(true, 3, 3, || true));
    assert!(!partition_step(true, 3, 4, || panic!()));
    assert!(!partition_step(true, 3, 3, || false));
    assert!(cost_step(None, u64::MAX));
    assert!(cost_step(Some(5), 5));
    assert!(!cost_step(Some(4), 5));
}

/// An inner or right join may reverse so the preserved side drives the dependent lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (kind is Inner || kind is Right) ==> call_requires(probe, ()),
    ensures
        (kind is Inner || kind is Right) ==> call_ensures(probe, (), out),
        !(kind is Inner || kind is Right) ==> out == Ok::<Option<T>, E>(None),
))]
pub(super) fn reverse_step<T, E, F: FnOnce() -> Result<Option<T>, E>>(
    kind: crate::JoinKind, probe: F,
) -> Result<Option<T>, E> {
    match kind {
        crate::JoinKind::Inner => probe(),
        crate::JoinKind::Right => probe(),
        _ => Ok(None),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn reversal_preserves_refusals_and_never_probes_the_preserved_side() {
    assert_eq!(reverse_step(crate::JoinKind::Left, || -> Result<Option<u8>, u8> { panic!() }), Ok(None));
    assert_eq!(reverse_step(crate::JoinKind::Full, || -> Result<Option<u8>, u8> { panic!() }), Ok(None));
    assert_eq!(reverse_step(crate::JoinKind::Inner, || Err::<Option<u8>, _>(7)), Err(7));
    assert_eq!(reverse_step(crate::JoinKind::Inner, || Ok::<_, u8>(Some(8))), Ok(Some(8)));
    assert_eq!(reverse_step(crate::JoinKind::Right, || Err::<Option<u8>, _>(9)), Err(9));
    assert_eq!(reverse_step(crate::JoinKind::Right, || Ok::<_, u8>(Some(10))), Ok(Some(10)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if kind is Right { crate::JoinKind::Left } else { kind },
))]
pub(super) fn reverse_kind(kind: crate::JoinKind) -> crate::JoinKind {
    match kind {
        crate::JoinKind::Right => crate::JoinKind::Left,
        other => other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (index >= first),
))]
pub(super) fn captured_slot(index: usize, first: usize) -> bool {
    index >= first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if empty { filter } else { predicates },
))]
pub(super) fn claim_predicates<T>(empty: bool, predicates: T, filter: T) -> T {
    if empty { filter } else { predicates }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bounded && !points),
))]
pub(super) fn scan_bound(bounded: bool, points: bool) -> bool {
    bounded && !points
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if positional { filter } else { None },
))]
pub(super) fn through_projection<T>(positional: bool, filter: Option<T>) -> Option<T> {
    if positional { filter } else { None }
}
