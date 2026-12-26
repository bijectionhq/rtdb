//! What a read of the carriers of a unit holds, what it still owes for that, and which ends it tells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes held after `more` came. A count that no `usize` holds stays at the largest one.
pub open spec fn capped(held: int, more: int) -> int {
    if held + more <= usize::MAX { held + more } else { usize::MAX as int }
}

/// The bytes held after `less` went.
pub open spec fn floored(held: int, less: int) -> int {
    if less <= held { held - less } else { 0 }
}

/// What a budget that was charged `charged` bytes still has to be charged for `held`.
pub open spec fn due(held: int, charged: int) -> int { floored(held, charged) }

}

/// The bytes that a read went through.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if visited + more <= u64::MAX { visited + more } else { u64::MAX as int },
))]
pub(super) fn visited_bytes(visited: u64, more: u64) -> u64 {
    if more <= u64::MAX - visited { visited + more } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(held as int, more as int),
))]
pub(super) fn grown(held: usize, more: usize) -> usize {
    if more <= usize::MAX - held { held + more } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floored(held as int, less as int),
))]
pub(super) fn shrunk(held: usize, less: usize) -> usize {
    if less <= held { held - less } else { 0 }
}

/// The bytes that a held unit takes: its own and twice those of its entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(len as int, 2 * entry),
))]
pub(super) fn entry_bytes(len: usize, entry: usize) -> usize {
    grown(grown(len, entry), entry)
}

/// The bytes that the budget was not charged yet. Bytes that a read let go stay charged, so it is charged for the most it held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == due(held as int, charged as int),
        out > 0 <==> held > charged,
))]
pub(super) fn owed(held: usize, charged: usize) -> usize {
    shrunk(held, charged)
}

/// Whether a version says nothing of its units any more. A put without a unit says that it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> units == 0 && !put,
))]
pub(super) fn lists_nothing(units: usize, put: bool) -> bool {
    units == 0 && !put
}

/// Whether an end of the versions that the read holds is also that of a version it does not hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sought && !held,
))]
pub(super) fn shares_end(sought: bool, held: bool) -> bool {
    sought && !held
}

/// Whether the row takes a second visit for the ends that its versions share. Without an end there is nothing to look for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ends > 0,
))]
pub(super) fn seeks_ends(ends: usize) -> bool {
    ends != 0
}
