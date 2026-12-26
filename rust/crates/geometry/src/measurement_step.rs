//! Decisions on the measured comparisons and the work of the generator.
//! The numerical accuracy of the comparisons remains a separate obligation.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum ReadPlan { Exact, Collapsed, CheckClearance }
pub(crate) enum PieceEnd { Start, Finish, Interior }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.canonicalFinite
pub open spec fn canonical_finite_spec(bits: u64) -> Option<u64> {
    if bits < 9218868437227405312 || (bits >= 9223372036854775808 && bits < 18442240474082181120) {
        Some(if bits == 9223372036854775808 { 0 } else { bits })
    } else {
        None
    }
}
}

/// Measurements and signed operation constants preserve every finite word except negative zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == canonical_finite_spec(bits)))]
pub(crate) fn canonical_finite(bits: u64) -> Option<u64> {
    if bits == 0x8000_0000_0000_0000 {
        Some(0)
    } else if bits < 0x7ff0_0000_0000_0000
        || (bits > 0x8000_0000_0000_0000 && bits < 0xfff0_0000_0000_0000)
    {
        Some(bits)
    } else {
        None
    }
}

/// An exact realization needs no clearance test.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Exact) == exact,
    (out is Collapsed) == (!exact && collapsed),
    (out is CheckClearance) == (!exact && !collapsed),
))]
pub(crate) fn read_plan(exact: bool, collapsed: bool) -> ReadPlan {
    if exact { ReadPlan::Exact }
    else if collapsed { ReadPlan::Collapsed }
    else { ReadPlan::CheckClearance }
}

/// A point piece always returns its first position, even at the upper endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Start) == (at_start || point),
    (out is Finish) == (!at_start && !point && at_end),
    (out is Interior) == (!at_start && !point && !at_end),
))]
pub(crate) fn piece_end(at_start: bool, point: bool, at_end: bool) -> PieceEnd {
    if at_start || point { PieceEnd::Start }
    else if at_end { PieceEnd::Finish }
    else { PieceEnd::Interior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if panels * nodes > usize::MAX { usize::MAX as int } else { panels * nodes },
))]
pub(crate) fn quadrature(panels: usize, nodes: usize) -> usize {
    panels.saturating_mul(nodes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 48))]
pub(crate) fn rounds() -> usize { 48 }

/// Each golden search evaluates two initial samples, one per round and both endpoints.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 52 * 52))]
pub(crate) fn witness_work() -> usize {
    let samples = rounds() + 4;
    samples * samples
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (geographic && ground)))]
pub(crate) fn geodesic(geographic: bool, ground: bool) -> bool {
    geographic && ground
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (finite && nonnegative)))]
pub(crate) fn deviation(finite: bool, nonnegative: bool) -> bool {
    finite && nonnegative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (finite && !zero)))]
pub(crate) fn invertible(zero: bool, finite: bool) -> bool {
    !zero && finite
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (source && target)))]
pub(crate) fn geographic_pair(source: bool, target: bool) -> bool {
    source && target
}

/// UTM and UPS use the fixed error even on a Cartesian target.
/// Otherwise a Cartesian unit scales the rounding error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    projected ==> out is None,
    !projected ==> out == unit,
))]
pub(crate) fn metric_error<T>(unit: Option<T>, projected: bool) -> Option<T> {
    if projected { None } else { unit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (first && second)))]
pub(crate) fn finite_pair(first: bool, second: bool) -> bool {
    first && second
}
