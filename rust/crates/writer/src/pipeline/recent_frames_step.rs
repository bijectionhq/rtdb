//! Inclusive frame ranges, cache admission and proof reuse.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covers(base: u64, len: usize, at: u64) -> bool {
    base <= at && at - base < len
}

pub open spec fn room(limit: usize, incoming: usize) -> Option<usize> {
    if incoming <= limit { Some((limit - incoming) as usize) } else { None }
}

pub open spec fn over(held: usize, available: usize) -> bool {
    available < held
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (base <= at && at - base <= usize::MAX),
        out is Some ==> base + out->0 == at,
))]
pub(crate) fn offset(base: u64, at: u64) -> Option<usize> {
    if at < base || at - base > usize::MAX as u64 { None } else { Some((at - base) as usize) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (first <= last && last - first < usize::MAX),
        out is Some ==> first + out->0 == last + 1,
))]
pub(crate) fn inclusive_count(first: u64, last: u64) -> Option<usize> {
    if last < first || last - first >= usize::MAX as u64 {
        None
    } else {
        Some((last - first) as usize + 1)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (start + count <= len),
        out is Some ==> out->0 == start + count,
))]
pub(crate) fn slice_end(start: usize, count: usize, len: usize) -> Option<usize> {
    if start > len || count > len - start { None } else { Some(start + count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(base, len, at),
))]
pub(crate) fn contains(base: u64, len: usize, at: u64) -> bool {
    at >= base && at - base < len as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == room(limit, incoming),
))]
pub(crate) fn remaining(limit: usize, incoming: usize) -> Option<usize> {
    if incoming > limit { None } else { Some(limit - incoming) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == over(held, available),
))]
pub(crate) fn evict(held: usize, available: usize) -> bool {
    held > available
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires oldest <= held,
    ensures out + oldest == held,
))]
pub(crate) fn released(held: usize, oldest: usize) -> usize {
    held - oldest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matches_seal != Some(true)),
))]
pub(crate) fn rebuild(matches_seal: Option<bool>) -> bool {
    match matches_seal {
        Some(same) => !same,
        None => true,
    }
}
