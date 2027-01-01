//! When a patched page may take the place of its original, and what the rebuilt statistics of its file are charged.
//!
//! `verification/verus/w18_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a patched page is to its original.
#[derive(Clone, Copy)]
pub(super) enum Patched {
    /// It holds as many rows under the same ids.
    Fits,
    OtherCount,
    OtherIds,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A number of bytes, which stops at the most that an address reaches.
pub(super) open spec fn capped(bytes: int) -> int { if bytes <= usize::MAX { bytes } else { usize::MAX as int } }

}

/// Whether `bytes` were read for all of the block from `start` to `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> start + bytes == end))]
pub(super) fn is_whole_block(bytes: usize, start: u64, end: u64) -> bool {
    start <= end && bytes as u64 == end - start
}

/// What a page of `patched` rows is to its original of `rows`. `same_ids` says whether both have one list of row ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OtherCount <==> rows != patched,
        out is Fits <==> rows == patched && same_ids,
))]
pub(super) fn patched_as(rows: usize, patched: usize, same_ids: bool) -> Patched {
    if rows != patched {
        Patched::OtherCount
    } else if same_ids {
        Patched::Fits
    } else {
        Patched::OtherIds
    }
}

/// What a row keeps of its evidence. A slot has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        slotted ==> out is None,
        !slotted ==> out == held,
))]
pub(super) fn kept_evidence<T>(slotted: bool, held: Option<T>) -> Option<T> {
    if slotted { None } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures slotted ==> out@.len() == 0, !slotted ==> out@ == own@,
))]
pub(super) fn entity_key(slotted: bool, own: &[u8]) -> &[u8] {
    if slotted { &[] } else { own }
}

/// The valid time of a row: that of its slot, or its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        slotted ==> out == slot,
        !slotted ==> out == own,
))]
pub(super) fn valid_time(slotted: bool, slot: i64, own: i64) -> i64 {
    if slotted { slot } else { own }
}

/// How many rows lie outside the bounds of their page, after one more that is `within` them or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires outside < usize::MAX,
    ensures
        within ==> out == outside,
        !within ==> out == outside + 1,
))]
pub(super) fn outside_after(outside: usize, within: bool) -> usize {
    if within { outside } else { outside + 1 }
}

/// Whether a file is as long as its directory records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recorded == length))]
pub(super) fn is_recorded_length(recorded: u64, length: u64) -> bool { recorded == length }

/// Whether some of what was rebuilt found no leaf. Each leaf takes one, so more than `rebuilt` cannot be told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> placed == rebuilt))]
pub(super) fn lacks_leaf(placed: usize, rebuilt: usize) -> bool { placed != rebuilt }

/// The places of a list that hold nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        length <= capacity ==> length + out == capacity,
        length > capacity ==> out == 0,
))]
pub(super) fn spare_places(capacity: usize, length: usize) -> usize {
    if length <= capacity { capacity - length } else { 0 }
}

/// Two charges together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(charged + more)))]
pub(super) fn charge_with(charged: usize, more: usize) -> usize {
    if more <= usize::MAX - charged { charged + more } else { usize::MAX }
}

/// What the columns of a rewritten file take: what its leaves held and what was rebuilt, and as much again while one grows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(2 * (stored + rebuilt))))]
pub(super) fn columns_charge(stored: usize, rebuilt: usize) -> usize {
    let once = charge_with(stored, rebuilt);
    charge_with(once, once)
}

/// Resolve the embedded directory only when no point index supplies one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires indexed is None ==> call_requires(embedded, ()),
    ensures
        indexed matches Some(directory) ==> out == Ok(Some(directory)),
        indexed is None ==> call_ensures(embedded, (), out),
))]
pub(super) fn directory<T, E, F: FnOnce() -> Result<Option<T>, E>>(indexed: Option<T>, embedded: F) -> Result<Option<T>, E> {
    match indexed {
        Some(directory) => Ok(Some(directory)),
        None => embedded(),
    }
}

/// Only a leaf has a page whose replacement can be requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page matches Some(index) ==> call_requires(lookup, (index,)),
    ensures
        page is None ==> out is None,
        page matches Some(index) ==> call_ensures(lookup, (index,), out),
))]
pub(super) fn leaf_patch<T, F: FnOnce(usize) -> Option<T>>(page: Option<usize>, lookup: F) -> Option<T> {
    match page {
        Some(index) => lookup(index),
        None => None,
    }
}
