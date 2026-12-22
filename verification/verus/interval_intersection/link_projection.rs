use crate::production::{admit_fragment, intersect};
use vstd::prelude::*;

verus! {

// lean-link: interval_intersection = RTDB.Core.Span.inter
pub open spec fn intersects(left_lo: int, left_hi: int, right_lo: int, right_hi: int) -> bool {
    left_lo < left_hi && right_lo < right_hi && left_lo < right_hi && right_lo < left_hi
}

// lean-link: interval_intersection = RTDB.Core.Temporal.project
pub open spec fn project(
    valid_lo: int, valid_hi: int, system_lo: int, system_hi: int,
    query_vlo: int, query_vhi: int, query_slo: int, query_shi: int, clamp: bool,
) -> Option<(int, int)> {
    if intersects(valid_lo, valid_hi, query_vlo, query_vhi)
        && intersects(system_lo, system_hi, query_slo, query_shi) {
        let lo = if clamp && valid_lo < query_vlo { query_vlo } else { valid_lo };
        let hi = if clamp && query_vhi < valid_hi { query_vhi } else { valid_hi };
        Some((lo, hi))
    } else { None }
}

pub fn intersection_projects_to_the_link(left: (i64, i64), right: (i64, i64)) {
    let overlap = intersect(left, right);
    assert(overlap.is_some() == intersects(left.0 as int, left.1 as int, right.0 as int, right.1 as int));
}

pub fn projection_projects_to_the_link(
    valid: (i64, i64), system: (i64, i64), requested_valid: (i64, i64), requested_system: (i64, i64),
    clamp: bool,
) {
    let fragment = admit_fragment(valid, system, requested_valid, requested_system, clamp);
    let ghost span = match fragment { Some(x) => Some((x.0 as int, x.1 as int)), None => None };
    assert(span == project(valid.0 as int, valid.1 as int, system.0 as int, system.1 as int,
        requested_valid.0 as int, requested_valid.1 as int, requested_system.0 as int,
        requested_system.1 as int, clamp));
}

}
