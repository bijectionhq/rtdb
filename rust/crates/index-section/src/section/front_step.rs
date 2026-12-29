//! Range-front row transitions, cancellation and continuation keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn changes(same: Option<bool>) -> bool {
    same != Some(true)
}

pub open spec fn page<T>(current: T, changed: bool, left: Option<T>) -> Option<T> {
    if !changed { Some(current) } else { left }
}

pub open spec fn stop<T>(at: Option<T>, more: bool) -> Option<T> {
    if more { at } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == (match sliced { Some(key) => key@, None => full@ }),
))]
pub(crate) fn row_key<'a>(full: &'a [u8], sliced: Option<&'a [u8]>) -> &'a [u8] {
    match sliced { Some(prefix) => prefix, None => full }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (weight == 0),
))]
pub(crate) fn skip_entry(weight: i128) -> bool {
    weight == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == changes(same),
))]
pub(crate) fn starts_row(same: Option<bool>) -> bool {
    match same { Some(equal) => !equal, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page(current, changed, left),
))]
pub(crate) fn advance<T>(current: T, changed: bool, left: Option<T>) -> Option<T> {
    if changed { left } else { Some(current) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == key@,
))]
pub(crate) fn remember(previous: Option<Vec<u8>>, key: &[u8]) -> Vec<u8> {
    let mut at = match previous { Some(buffer) => buffer, None => Vec::new() };
    at.clear();
    at.extend_from_slice(key);
    at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version && key),
))]
pub(crate) fn same_edit(version: bool, key: bool) -> bool {
    version && key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pair_cancels == Some(true)),
))]
pub(crate) fn remove_last(pair_cancels: Option<bool>) -> bool {
    match pair_cancels { None => false, Some(cancel) => cancel }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stop(at, goes_on),
))]
pub(crate) fn stop_key<T>(at: Option<T>, goes_on: bool) -> Option<T> {
    if goes_on { at } else { None }
}
