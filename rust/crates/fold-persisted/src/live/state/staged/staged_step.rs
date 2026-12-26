//! Which staged batches move to a later position in place, and how many bytes the moved columns take.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an event does, as far as a move tells events apart.
#[derive(Clone, Copy)]
pub(super) enum Act {
    Put,
    Delete,
    /// An erase or a redacted image, which no move takes along.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A move takes puts along, and deletes where the table may have them.
pub(super) open spec fn moves(act: Act, deletes: bool) -> bool {
    act is Put || (deletes && act is Delete)
}

pub(super) open spec fn plain(home: bool, declares: bool, origins: bool) -> bool {
    home && !declares && !origins
}

pub(super) open spec fn held_ordinal(own: bool, ordinal: u64) -> Option<u64> {
    if own { Some(ordinal) } else { None }
}

pub(super) open spec fn capped(bytes: int, most: int) -> int {
    if bytes <= most { bytes } else { most }
}
}

/// Whether the events of a staged batch have the present layout. A retired one held entity keys or commit positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!entity_keys && !commit_positions)))]
pub(super) fn present_layout(entity_keys: bool, commit_positions: bool) -> bool {
    !entity_keys && !commit_positions
}

/// Whether a write holds the tables that the caller names, the receipts beside them and nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (receipts && tables == named + 1)))]
pub(super) fn holds_named(tables: usize, named: usize, receipts: bool) -> bool {
    receipts && tables > 0 && tables - 1 == named
}

/// Whether a move can keep all that a table says beside its rows: it has no placement class, declares no column and has no
/// column of origins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plain(home, declares, origins)))]
pub(super) fn plain_table(home: bool, declares: bool, origins: bool) -> bool {
    home && !declares && !origins
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> moves(act, deletes)))]
pub(super) fn admits_act(act: Act, deletes: bool) -> bool {
    match act {
        Act::Put => true,
        Act::Delete => deletes,
        Act::Other => false,
    }
}

/// Whether an event goes on with the batch that `first` began: all are puts, or all are deletes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (moves(first, true) && act == first)))]
pub(super) fn goes_on(first: Act, act: Act) -> bool {
    match (first, act) {
        (Act::Put, Act::Put) => true,
        (Act::Delete, Act::Delete) => true,
        (Act::Put, _) => false,
        (Act::Delete, _) => false,
        (Act::Other, _) => false,
    }
}

/// The ordinal that an event keeps: only one that states a position in the write's `own` transaction has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_ordinal(own, ordinal)))]
pub(super) fn kept_ordinal(own: bool, ordinal: u64) -> Option<u64> {
    if own { Some(ordinal) } else { None }
}

/// Whether what was given for each row was given for all of them. Nothing given leaves the rows as they are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (given is None || given == Some(rows))))]
pub(super) fn covers_rows(given: Option<usize>, rows: usize) -> bool {
    match given {
        Some(given) => given == rows,
        None => true,
    }
}

/// Whether a basis was given exactly where rows take one: a put has it, a delete has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (puts <==> given)))]
pub(super) fn basis_agrees(puts: bool, given: bool) -> bool {
    puts == given
}

/// The bytes to set aside for the moved columns of `rows` rows, with room to align them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(rows * width + 64, usize::MAX as int)))]
pub(super) fn slab_capacity(rows: usize, width: usize) -> usize {
    let cells = match rows.checked_mul(width) {
        Some(cells) => cells,
        None => return usize::MAX,
    };
    match cells.checked_add(64) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// The blocks of 64 bytes that hold `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures bytes <= out * 64, out * 64 < bytes + 64))]
pub(super) fn blocks_of(bytes: usize) -> usize {
    let whole = bytes / 64;
    if bytes % 64 == 0 { whole } else { whole + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sum) ==> sum == total + rows,
    out is None <==> total + rows > u64::MAX,
))]
pub(super) fn add_rows(total: u64, rows: u64) -> Option<u64> {
    total.checked_add(rows)
}

/// The bytes that a write keeps with one batch more, at most what the count can say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(total + bytes, u64::MAX as int)))]
pub(super) fn keep_bytes(total: u64, bytes: u64) -> u64 {
    if bytes <= u64::MAX - total { total + bytes } else { u64::MAX }
}
