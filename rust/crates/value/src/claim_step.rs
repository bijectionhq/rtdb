//! Bounded table admission, range validation and footprint coarsening.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn room(count: usize, known: bool) -> bool { count != 32 || known }

pub open spec fn admitted(fits: bool, count: usize, known: bool) -> bool { fits && room(count, known) }

pub open spec fn broad(whole: bool, invalid: bool) -> bool { whole || invalid }

pub open spec fn selected<T>(regions: T, fits: bool) -> Option<T> {
    if !fits { None } else { Some(regions) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 32,
))]
pub(crate) fn at_capacity(count: usize) -> bool {
    count == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admitted(fits, count, known),
))]
pub(crate) fn table_allowed(fits: bool, count: usize, known: bool) -> bool {
    fits && (!at_capacity(count) || known)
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(regions, fits),
))]
pub(crate) fn bounded<T>(regions: T, fits: bool) -> Option<T> {
    if fits { Some(regions) } else { None }
}
