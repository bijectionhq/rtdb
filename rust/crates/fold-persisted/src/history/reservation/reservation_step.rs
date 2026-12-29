//! How large the snapshot of a reservation book gets, and which turn a newer receipt ends.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> predecessor < closed,
))]
pub(super) fn retain_receipt(predecessor: u64, closed: u64) -> bool {
    predecessor >= closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> through > 0 || fenced,
))]
pub(super) fn empty_book(through: u64, fenced: bool) -> bool {
    through == 0 && !fenced
}

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stops at its greatest value.
pub(crate) open spec fn capped(count: int) -> u64 {
    if count <= u64::MAX { count as u64 } else { u64::MAX }
}

/// No less than the bytes of a snapshot with `receipts` receipts beside `turns` bytes of turns.
pub(crate) open spec fn snapshot_size(turns: u64, receipts: u64) -> u64 {
    capped(96 + turns + 128 * receipts)
}
}

/// Whether a footprint of `length` bytes is within the budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= most),
))]
pub(crate) fn within_budget(length: u64, most: u64) -> bool {
    length <= most
}

/// The bytes of the turns after one more, whose footprint has `footprint` bytes. No less than a live turn takes in a snapshot
/// next to its footprint is 96 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(turns + 96 + footprint), out >= turns,
))]
pub(crate) fn with_turn(turns: u64, footprint: u64) -> u64 {
    if footprint > u64::MAX - 96 {
        u64::MAX
    } else if turns > u64::MAX - (footprint + 96) {
        u64::MAX
    } else {
        turns + (footprint + 96)
    }
}

/// The bytes of `receipts` receipts. No less than one takes in a snapshot is 128: four integers of up to eleven bytes, two
/// digests of 34 and the entry's own tag and length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(128 * receipts),
))]
pub(crate) fn receipts_size(receipts: u64) -> u64 {
    if receipts <= u64::MAX / 128 { receipts * 128 } else { u64::MAX }
}

/// The bytes of a whole book. No less than the sequence floor and the restore fence take in a snapshot is 96.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == snapshot_size(turns, receipts), out >= turns, out >= 96,
))]
pub(crate) fn book_size(turns: u64, receipts: u64) -> u64 {
    let listed = receipts_size(receipts);
    if turns > u64::MAX - 96 {
        u64::MAX
    } else if listed > u64::MAX - (turns + 96) {
        u64::MAX
    } else {
        listed + (turns + 96)
    }
}

/// The turn that is redeemed no more once a receipt of the turn `sequence` took the place of the one of `replaced`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(ended) ==> replaced == Some(ended) && ended != sequence,
        out is None <==> (replaced is None || replaced == Some(sequence)),
))]
pub(crate) fn superseded(replaced: Option<u64>, sequence: u64) -> Option<u64> {
    match replaced {
        Some(other) => if other != sequence { Some(other) } else { None },
        None => None,
    }
}
