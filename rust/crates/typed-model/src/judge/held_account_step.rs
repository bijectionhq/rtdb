//! Which closed versions need a copy and which missing units must be reported.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fresh(taken: bool, repeated: bool) -> bool {
    !(taken || repeated)
}

pub open spec fn ahead_copy(fresh_copy: bool, ahead: bool) -> bool {
    ahead && fresh_copy
}

pub open spec fn new_put(fresh_copy: bool, ahead: bool) -> bool {
    !ahead && fresh_copy
}

pub open spec fn owed(carried: bool, stands: bool) -> bool {
    !carried && stands
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(taken, repeated),
))]
pub(crate) fn needs_copy(taken: bool, repeated: bool) -> bool {
    !taken && !repeated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ahead_copy(fresh_copy, ahead),
))]
pub(crate) fn counts_ahead(fresh_copy: bool, ahead: bool) -> bool {
    fresh_copy && ahead
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == new_put(fresh_copy, ahead),
))]
pub(crate) fn needs_put(fresh_copy: bool, ahead: bool) -> bool {
    fresh_copy && !ahead
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < u64::MAX,
    ensures out == if include { count + 1 } else { count as int },
))]
pub(crate) fn counted(count: u64, include: bool) -> u64 {
    if include { count + 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !carried,
))]
pub(crate) fn missing(carried: bool) -> bool {
    !carried
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owed(carried, stands),
))]
pub(crate) fn must_report(carried: bool, stands: bool) -> bool {
    missing(carried) && stands
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reported < most),
))]
pub(crate) fn has_room(reported: usize, most: usize) -> bool {
    reported < most
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owed(carried, stands) && reported < most),
))]
pub(crate) fn report_unit(carried: bool, stands: bool, reported: usize, most: usize) -> bool {
    must_report(carried, stands) && has_room(reported, most)
}
