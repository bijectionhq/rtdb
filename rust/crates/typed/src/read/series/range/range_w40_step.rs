//! Which instants a window and a run of samples share, and when the end of that share is the last visible one.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn holds(range: (i64, i64), at: int) -> bool { range.0 <= at <= range.1 }

}

/// The instants of both ranges. `None` where they share none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(both) ==> both.0 <= both.1
            && (forall|at: int| #[trigger] holds(both, at) <==> holds(one, at) && holds(other, at)),
        out is None ==> (forall|at: int| #[trigger] holds(one, at) ==> !holds(other, at)),
))]
pub(super) fn shared_range(one: (i64, i64), other: (i64, i64)) -> Option<(i64, i64)> {
    let lo = if one.0 < other.0 { other.0 } else { one.0 };
    let hi = if one.1 < other.1 { one.1 } else { other.1 };
    if lo <= hi { Some((lo, hi)) } else { None }
}

/// Whether the instant `hi` is the last visible one of a run that is seen as a whole and ends at `end`. The run holds its end,
/// and an edit that masks it hides it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (hi == end && !masked)))]
pub(super) fn is_last(hi: i64, end: i64, masked: bool) -> bool {
    hi == end && !masked
}
