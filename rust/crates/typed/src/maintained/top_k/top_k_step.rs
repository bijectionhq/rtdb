//! How a maintained top-k list is seeded, which changes of a commit it has to judge, and what its entries are charged.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the rows of a seed say of the rows that it leaves out.
#[derive(Clone, Copy)]
pub(super) enum Seeding {
    /// There are none.
    Whole,
    /// Each of them stands at the given cutoff or behind it.
    Bounded,
    /// Nothing, so the seed certifies no list.
    Unbounded,
}

/// What a new scoring function does to a window.
#[derive(Clone, Copy)]
pub(super) enum Rescoring {
    /// The window was given up before.
    Over,
    /// A row that the window never saw could now stand before one that it holds.
    Drifted,
    /// Every row is here, so each gets its new score.
    Rescore,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A number of bytes that is counted, or none past the end of the count.
pub(super) open spec fn held(total: int) -> Option<u64> {
    if 0 <= total <= u64::MAX { Some(total as u64) } else { None }
}

/// The count after one more row, where the row `counts`.
pub(super) open spec fn raised(count: u64, counts: bool) -> Option<u64> {
    if counts { held(count + 1) } else { Some(count) }
}

/// The count after one row less, where the row `counts`.
pub(super) open spec fn lowered(count: u64, counts: bool) -> Option<u64> {
    if counts { held(count - 1) } else { Some(count) }
}

}

/// Whether a list of `limit` rows can show any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> limit == 0))]
pub(super) fn has_places(limit: usize) -> bool { limit > 0 }

/// What a seed knows of the rows that it does not hold. One that read its source to the end needs no cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Whole <==> exhausted,
        out is Bounded <==> !exhausted && bounded,
))]
pub(super) fn seeding(exhausted: bool, bounded: bool) -> Seeding {
    if exhausted { Seeding::Whole } else if bounded { Seeding::Bounded } else { Seeding::Unbounded }
}

/// The count of examined rows after one more. `None` past its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raised(count, counts)))]
pub(super) fn one_more(count: u64, counts: bool) -> Option<u64> {
    if !counts { Some(count) } else if count < u64::MAX { Some(count + 1) } else { None }
}

/// The count of examined rows after one less. `None` where it held no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lowered(count, counts)))]
pub(super) fn one_less(count: u64, counts: bool) -> Option<u64> {
    if !counts { Some(count) } else if count > 0 { Some(count - 1) } else { None }
}

/// What a new scoring function does to a window that is `over`, or that holds the `whole` source.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Over <==> over,
        out is Rescore <==> !over && whole,
))]
pub(super) fn rescoring(over: bool, whole: bool) -> Rescoring {
    if over { Rescoring::Over } else if whole { Rescoring::Rescore } else { Rescoring::Drifted }
}

/// Whether a change stays behind the cutoff: the window holds no entry of its key, and the row that it leaves, if any,
/// stands at the cutoff or `behind` it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !resident && behind != Some(false)))]
pub(super) fn stays_unseen(resident: bool, behind: Option<bool>) -> bool {
    match behind {
        Some(behind) => !resident && behind,
        None => !resident,
    }
}

/// Whether a commit has moved a row of the window behind the cutoff, after one more change. `before` says that the row of
/// the change still stands before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        dropped ==> out,
        !dropped ==> (out <==> resident && !before),
))]
pub(super) fn dropped_behind(dropped: bool, resident: bool, before: bool) -> bool {
    dropped || (resident && !before)
}

/// Whether a commit changes nothing that a reader is shown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_rows && truncated == truncates))]
pub(super) fn same_answer(same_rows: bool, truncated: bool, truncates: bool) -> bool {
    same_rows && truncated == truncates
}

/// Whether the walk over the other list goes on to its next entry: there is one, and it still stands `ahead`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> ahead is None || ahead == Some(false)))]
pub(super) fn goes_on(ahead: Option<bool>) -> bool {
    match ahead { Some(ahead) => ahead, None => false }
}

/// Two numbers of bytes together. `None` past the end of the count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(total + more)))]
pub(super) fn total_bytes(total: u64, more: u64) -> Option<u64> {
    if more <= u64::MAX - total { Some(total + more) } else { None }
}

/// What one entry is charged: its three parts, what they own, and the 64 bytes of its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(key + score + row + owned + 64)))]
pub(super) fn entry_bytes(key: u64, score: u64, row: u64, owned: u64) -> Option<u64> {
    let total: u128 = key as u128 + score as u128 + row as u128 + owned as u128 + 64;
    if total <= u64::MAX as u128 { Some(total as u64) } else { None }
}

/// What the index holds after the key of one more entry: the entry, the two parts of its key, and the 64 bytes of its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(total + entry + id + place + 64)))]
pub(super) fn index_bytes(total: u64, entry: u64, id: u64, place: u64) -> Option<u64> {
    let total: u128 = total as u128 + entry as u128 + id as u128 + place as u128 + 64;
    if total <= u64::MAX as u128 { Some(total as u64) } else { None }
}

/// The bytes that are told of a list whose bytes could not be counted: the most there can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match total { Some(total) => total, None => u64::MAX })))]
pub(super) fn told_bytes(total: Option<u64>) -> u64 {
    match total { Some(total) => total, None => u64::MAX }
}
