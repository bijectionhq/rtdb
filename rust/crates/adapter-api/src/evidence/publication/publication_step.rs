//! Publication address normalization, activation and digest binding.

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


/// Every stage and renewal must echo the requested lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sent is Some && sent == echoed),
))]
pub(super) fn lease_echoed(sent: Option<i64>, echoed: Option<i64>) -> bool {
    match (sent, echoed) {
        (Some(sent), Some(echoed)) => sent == echoed,
        _ => false,
    }
}

/// A renewal cannot confirm a longer, previously unacknowledged prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_part && (!confirmed || same_manifest)),
))]
pub(super) fn renewal_matches(same_part: bool, confirmed: bool, same_manifest: bool) -> bool {
    same_part && (!confirmed || same_manifest)
}

/// Only the exact acknowledged prefix can authorize publication or discard.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { Some(reported) } else { None },
))]
pub(super) fn confirmed_manifest(same: bool, reported: [u8; 32]) -> Option<[u8; 32]> {
    if same { Some(reported) } else { None }
}
