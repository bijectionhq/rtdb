//! Exact vector seed, prior image and publication decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn inside(same: bool, examined: u64, beyond: u64) -> Option<u64> {
    if !same || beyond > examined { None } else { Some((examined - beyond) as u64) }
}

pub open spec fn fits(count: u64, buffered: u64, complete: bool) -> bool {
    if complete { buffered == count } else { buffered <= count }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (generation is None),
))]
pub(crate) fn router_free(generation: Option<u64>) -> bool {
    match generation { None => true, Some(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (finite && !negative && !above_two),
))]
pub(crate) fn valid_score(finite: bool, negative: bool, above_two: bool) -> bool {
    finite && !negative && !above_two
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == inside(same_ceiling, examined, beyond),
))]
pub(crate) fn within_count(same_ceiling: bool, examined: u64, beyond: u64) -> Option<u64> {
    if same_ceiling && examined >= beyond {
        Some(examined - beyond)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(count, buffered, complete)),
))]
pub(crate) fn buffer_fits(count: u64, buffered: u64, complete: bool) -> bool {
    buffered <= count && (!complete || buffered == count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table == baseline && same_projection),
))]
pub(crate) fn same_index(table: u64, baseline: u64, same_projection: bool) -> bool {
    table == baseline && same_projection
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (known_match != Some(false)),
))]
pub(crate) fn resident_prior(known_match: Option<bool>) -> bool {
    match known_match { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tracks && !resident),
))]
pub(crate) fn needs_image(tracks: bool, resident: bool) -> bool {
    tracks && !resident
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tracks && !equal),
))]
pub(crate) fn counter_change(tracks: bool, equal: bool) -> bool {
    tracks && !equal
}
