//! Flight SQL cut binding, slice routing and ticket admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a client reads for a gRPC status with which a step ended after its statement's time had run out.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Retelling<T> {
    /// The typed error that the status carries, which may leave a write unsettled.
    Typed(T),
    /// A cancellation without a typed error.
    Cancelled,
    /// The status as it is.
    Kept,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn told_late<T>(typed: Option<T>, cancelled: bool) -> Retelling<T> {
    if typed is Some {
        Retelling::Typed(typed->0)
    } else if cancelled {
        Retelling::Cancelled
    } else {
        Retelling::Kept
    }
}

pub open spec fn slices(confined: bool, parallelism: u32) -> u32 {
    if confined { parallelism } else { 1 }
}

pub open spec fn partitioned(requested: bool, count: u32, resume: bool) -> bool {
    !resume && (requested || count > 1)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slices(confinable, parallelism),
))]
pub(crate) fn slice_count(confinable: bool, parallelism: u32) -> u32 {
    if confinable { parallelism } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if confined && has_range { Some(true) }
        else if count == 1 { Some(false) } else { None },
))]
pub(crate) fn slice_scan(confined: bool, has_range: bool, count: u32) -> Option<bool> {
    if confined && has_range {
        Some(true)
    } else if count == 1 {
        Some(false)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (framed <= limit),
))]
pub(crate) fn ticket_fits(framed: usize, limit: usize) -> bool {
    framed <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches_cut is None || (matches_cut == Some(true) && !resume)),
))]
pub(crate) fn cut_compatible(matches_cut: Option<bool>, resume: bool) -> bool {
    match matches_cut {
        None => true,
        Some(same) => same && !resume,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partitioned(requested, count, resume)),
))]
pub(crate) fn partition_answer(requested: bool, count: u32, resume: bool) -> bool {
    (requested || count > 1) && !resume
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (locations == 0 ==> out == 0),
        (locations > 0 ==> out < locations && out == index % locations),
))]
pub(crate) fn location_slot(index: usize, locations: usize) -> usize {
    if locations == 0 { 0 } else { index % locations }
}

/// Keep the URI only if another slice will visit this slot after one full rotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (locations > 0 && index + locations < count),
))]
pub(crate) fn location_reused(index: usize, count: usize, locations: usize) -> bool {
    locations > 0 && index < count && count - index > locations
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!partition || exact),
))]
pub(crate) fn stateless_cut(partition: bool, exact: bool) -> bool {
    !partition || exact
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!params && show && !reads && !reserved),
))]
pub(crate) fn inline_inspection(params: bool, show: bool, reads: bool, reserved: bool) -> bool {
    !params && show && !reads && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (analytical && absent && available),
))]
pub(crate) fn stateless_fallback(analytical: bool, absent: bool, available: bool) -> bool {
    analytical && absent && available
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns > 0),
))]
pub(crate) fn has_arguments(columns: usize) -> bool {
    columns > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected is None || expected == Some(actual)),
))]
pub(crate) fn database_matches(expected: Option<u128>, actual: u128) -> bool {
    match expected {
        None => true,
        Some(id) => id == actual,
    }
}

/// A read cut constrains the session database only when both identities are known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cut is None || expected is None || cut == expected),
))]
pub(crate) fn read_cut_matches(cut: Option<u128>, expected: Option<u128>) -> bool {
    match cut {
        None => true,
        Some(database) => database_matches(expected, database),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_known_database_mismatch_refuses_a_read_cut() {
    assert!(read_cut_matches(None, None));
    assert!(read_cut_matches(None, Some(1)));
    assert!(read_cut_matches(Some(1), None));
    assert!(read_cut_matches(Some(1), Some(1)));
    assert!(!read_cut_matches(Some(1), Some(2)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches_scope != Some(false)),
))]
pub(crate) fn scope_allowed(matches_scope: Option<bool>) -> bool {
    match matches_scope {
        None => true,
        Some(equal) => equal,
    }
}

/// A typed error decides before the code of its status does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told_late(typed, cancelled),
))]
pub(crate) fn retelling<T>(typed: Option<T>, cancelled: bool) -> Retelling<T> {
    match typed {
        Some(error) => Retelling::Typed(error),
        None if cancelled => Retelling::Cancelled,
        None => Retelling::Kept,
    }
}

/// Whether a stateless reader takes the cut of a ticket. It holds no snapshot to resume, and a slice needs an exact cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!snapshot && (!partition || exact)),
))]
pub(crate) fn stateless_basis(snapshot: bool, partition: bool, exact: bool) -> bool {
    !snapshot && stateless_cut(partition, exact)
}

/// The budget that an answer is charged to. An isolated read never takes from the shared one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        isolated matches Some(own) ==> out == own,
        isolated is None ==> out == shared,
))]
pub(crate) fn answer_memory<T>(isolated: Option<T>, shared: T) -> T {
    match isolated {
        Some(own) => own,
        None => shared,
    }
}
