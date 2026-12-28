//! Bounded table admission, range validation and footprint coarsening.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn admitted<T>(candidate: Option<(T, bool)>, count: usize) -> Option<T> {
    match candidate {
        None => None,
        Some((entry, known)) => if count < 32 || known { Some(entry) } else { None },
    }
}

pub open spec fn broad(whole: bool, invalid: bool) -> bool { whole || invalid }

pub open spec fn selected<T>(regions: T, fits: bool) -> Option<T> {
    if !fits { None } else { Some(regions) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count >= 32,
))]
pub(crate) fn at_capacity(count: usize) -> bool {
    !super::limits::may_open_table(count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(candidate, count),
))]
pub(crate) fn table_allowed<T>(candidate: Option<(T, bool)>, count: usize) -> Option<T> {
    let (entry, known) = match candidate { Some(pair) => pair, None => return None };
    if known || !at_capacity(count) { Some(entry) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> broad(whole, invalid),
))]
pub(crate) fn whole_table(whole: bool, invalid: bool) -> bool {
    whole || invalid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match length { Some(n) => n, None => 0 },
))]
pub(crate) fn bound_size(length: Option<usize>) -> usize {
    match length { Some(n) => n, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!fits || reversed == Some(true)),
))]
pub(crate) fn bad_range(fits: bool, reversed: Option<bool>) -> bool {
    !fits || match reversed { Some(backwards) => backwards, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (measurement == Some(false)),
))]
pub(crate) fn oversized(measurement: Option<bool>) -> bool {
    match measurement { Some(fits) => !fits, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(parts, !coarsen),
))]
pub(crate) fn keep_parts<T>(parts: T, coarsen: bool) -> Option<T> {
    if coarsen { None } else { Some(parts) }
}

/// Prefer the exact regions, then all their tables, then the whole database.
/// The coarse measurement is immaterial when the precise encoding fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    precise_fits ==> out == Some(precise),
    !precise_fits && coarse_fits ==> out == Some(coarse),
    out is None <==> !precise_fits && !coarse_fits,
))]
pub(crate) fn bounded<T>(precise: T, precise_fits: bool, coarse: T, coarse_fits: bool) -> Option<T> {
    if precise_fits { Some(precise) } else if coarse_fits { Some(coarse) } else { None }
}
