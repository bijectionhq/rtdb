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
        BinaryOp::Lt | BinaryOp::LtEq if fixed_right => Some(DistanceSide::Left),
        BinaryOp::Gt | BinaryOp::GtEq if fixed_left => Some(DistanceSide::Right),
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Probe { Direct, Named }

/// A comparison admits only ST_Distance. Standalone predicates must themselves bound a region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(Probe::Named) <==> (!comparison && scalar is SpatialMatch && extra > 0),
    out == Some(Probe::Direct) <==> (
        (comparison && scalar is StDistance && extra == 0)
        || (!comparison && scalar is StDWithin && extra == 1 && fixed_radius)
        || (!comparison && extra == 0 && (scalar is StIntersects || scalar is StContains
            || scalar is StWithin || scalar is StCovers || scalar is StCoveredBy || scalar is StTouches
            || scalar is StCrosses || scalar is StOverlaps || scalar is StEquals))),
))]
pub(super) fn probe_step(scalar: ScalarId, comparison: bool, extra: usize, fixed_radius: bool) -> Option<Probe> {
    match (comparison, scalar, extra) {
        (true, ScalarId::StDistance, 0)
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
