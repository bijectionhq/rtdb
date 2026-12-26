//! Evidence allowed on a completed or refused read.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (spatial && typed && left + right == total && (right > 0 ==> probes > 0)),
))]
pub(super) fn joined(spatial: bool, typed: bool, left: u64, right: u64, total: u64, probes: u64) -> bool {
    spatial && typed && left.checked_add(right) == Some(total) && (probes != 0 || right == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        !submit && !plan && !join && rows == 0 && fallback == 0 && !primary && !secondary
    ),
))]
pub(super) fn refused(
    submit: bool, plan: bool, join: bool, rows: u64, fallback: i32, primary: bool, secondary: bool,
) -> bool {
    !(submit || plan || join || rows != 0 || fallback != 0 || primary || secondary)
}

/// Only a fused or joined distance plan can use both kinds of vector evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        (exact || (!fallback && (approximate || fused || (distance && join))))
        && (!fallback || (exact && (vector_exact || fused || (distance && join))))
    ),
))]
pub(super) fn precision(
    exact: bool, fallback: bool, join: bool, distance: bool, fused: bool, approximate: bool, vector_exact: bool,
) -> bool {
    let both = fused || (distance && join);
    if exact {
        !fallback || vector_exact || both
    } else {
        !fallback && (approximate || both)
    }
}
