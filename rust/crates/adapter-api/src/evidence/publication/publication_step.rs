//! Publication address normalization and seal framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Select the digest from the statement only at the activation this slot serves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if signed == selected { Some(digest) } else { None },
))]
pub(super) fn at_activation(signed: u64, selected: u64, digest: [u8; 32]) -> Option<[u8; 32]> {
    if signed == selected { Some(digest) } else { None }
}

/// All bytes of the request, reply or commitment digest must match, including its width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> carried@ == computed@))]
pub(super) fn binds_digest(carried: &[u8], computed: &[u8; 32]) -> bool {
    let same = carried == computed.as_slice();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(carried@ =~= computed@); } }
    same
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn limit(end: Option<u64>) -> int {
    match end { Some(n) => n as int, None => u64::MAX + 1 }
}

pub open spec fn seal_width() -> u64 { 4 }

pub open spec fn seal_shape(items: u64) -> bool { items == 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if name_bytes > 0 { location } else { None },
))]
pub(crate) fn part_location<T>(name_bytes: usize, location: Option<T>) -> Option<T> {
    if name_bytes == 0 { None } else { location }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match start { None => None, Some(lo) => Some((lo, end)) },
))]
pub(crate) fn span_bounds(start: Option<u64>, end: Option<u64>) -> Option<(u64, Option<u64>)> {
    match start {
        Some(first) => Some((first, end)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end > 0,
    ensures out + 1 == end,
))]
pub(crate) fn last_finite(end: u64) -> u64 {
    end - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit(end) > 0,
    ensures out + 1 == limit(end),
))]
pub(crate) fn last_cell(end: Option<u64>) -> u64 {
    match end {
        Some(n) => last_finite(n),
        None => u64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < limit(end),
    ensures out matches Some(pair) && pair.0 == start && pair.1 + 1 == limit(end) && pair.0 <= pair.1,
))]
pub(crate) fn manifest_span(start: u64, end: Option<u64>) -> Option<(u64, u64)> {
    Some((start, last_cell(end)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seal_width(),
))]
pub(crate) fn seal_items() -> u64 {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seal_shape(items),
))]
pub(crate) fn is_seal(items: u64) -> bool {
    items == 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if finished { Some(seal) } else { None },
))]
pub(crate) fn finish_seal<T>(finished: bool, seal: T) -> Option<T> {
    if finished { Some(seal) } else { None }
}
