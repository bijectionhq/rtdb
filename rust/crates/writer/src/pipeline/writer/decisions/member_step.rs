//! What one member of a decision group is decided on: its clock, its prepared reads, and how much of its work one record takes.
//!
//! `verification/verus/group_member` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether reads prepared at a snapshot can be brought forward to the head. `read_at` is their position, `mark` the
/// snapshot's, `same_cut` says that they were read at the head's cut, and `written` that a decision was staged since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read_at == mark && (written || same_cut))))]
pub(super) fn brings_forward(read_at: u64, mark: u64, same_cut: bool, written: bool) -> bool {
    read_at == mark && (written || same_cut)
}

/// What the prepared reads take from the member's budget. While they are used at the cut of their snapshot, that is all that
/// the snapshot was charged, which counts the reads themselves once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= bytes,
        !same_cut ==> out == bytes,
        same_cut ==> out >= reserved,
        out == bytes || out == reserved,
))]
pub(super) fn evidence_charge(bytes: u64, reserved: u64, same_cut: bool) -> u64 {
    if same_cut && reserved > bytes { reserved } else { bytes }
}

/// The budget of the next try after a record of `budget` was too large, or `None` once a smaller one cannot help.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(next) => next < budget && least / 2 <= next,
        None => budget <= least,
    },
))]
pub(super) fn smaller_part(budget: u64, least: u64) -> Option<u64> {
    if budget > least { Some(budget / 2) } else { None }
}

/// How many of `rows` the next try keeps after a record of all of them was too large. A single row cannot be split.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(kept) => 0 < kept < rows,
        None => rows <= 1,
    },
))]
pub(crate) fn fewer_rows(rows: usize) -> Option<usize> {
    if rows > 1 { Some(rows / 2) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cached is None || cached == Some(current),
))]
pub(super) fn reusable_epoch(cached: Option<u64>, current: u64) -> bool {
    match cached { None => true, Some(epoch) => epoch == current }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lapse is Some && at >= lapse->0,
))]
pub(super) fn reservation_expired(at: i64, lapse: Option<i64>) -> bool {
    match lapse { Some(end) => at >= end, None => false }
}
