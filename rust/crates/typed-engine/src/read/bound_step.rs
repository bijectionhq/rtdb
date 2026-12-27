//! The bounds of a typed read: what its ranges cost, when a page or a ranking ends, and what a join reports.
//!
//! `verification/verus/w19_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A counter that stays at the last number instead of wrapping.
pub(super) open spec fn at_most_all(total: int) -> int { if total <= u64::MAX { total } else { u64::MAX as int } }
}

/// Whether a page has all the rows that it may hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows != limit))]
pub(super) fn is_full(rows: usize, limit: usize) -> bool {
    rows == limit
}

/// A counter with `more` added.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most_all(total + more)))]
pub(super) fn raised_by(total: u64, more: u64) -> u64 {
    if more <= u64::MAX - total { total + more } else { u64::MAX }
}

/// What a held key range is charged: the bytes of its two ends, and of the `slot` that keeps them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most_all(lower + upper + slot)))]
pub(super) fn range_bytes(lower: usize, upper: usize, slot: usize) -> u64 {
    raised_by(raised_by(lower as u64, upper as u64), slot as u64)
}

/// Whether a ranking may end before its last cell: no cell that its recall needs is left, and it is past the bound of a small
/// population. The caller then asks whether the cells that are left hold a nearer row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (needed == 0 && past_small)))]
pub(super) fn may_end_ranking(needed: usize, past_small: bool) -> bool {
    needed == 0 && past_small
}

/// Whether a ranking waits for the first calibration of a router: it reads the cut that activated one, and no later one is applied.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!waits && !(activated && applied))))]
pub(super) fn awaits_calibration(waits: bool, activated: bool, applied: bool) -> bool {
    waits || (activated && applied)
}

/// Whether a vector page is ranked without a router: its source is exact, or its reader does not see every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!exact && unrestricted)))]
pub(super) fn ranks_without_router(exact: bool, unrestricted: bool) -> bool {
    exact || !unrestricted
}

/// Whether an aggregate is one part of an answer: a page came before it, or one comes after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!continued && !resumes)))]
pub(super) fn is_fragment(continued: bool, resumes: bool) -> bool {
    continued || resumes
}

/// Whether a count is that of whole ranges: it has no groups, and the ranges hold the rows of its filter and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!grouped && in_ranges)))]
pub(super) fn counts_whole_ranges(grouped: bool, in_ranges: bool) -> bool {
    !grouped && in_ranges
}

/// A signed section must contribute a nonnegative mass that fits alongside the previous ranges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (0 <= rows && total as int + rows as int <= u64::MAX as int),
    out matches Some(pair) ==> pair.1 as int == rows as int && pair.0 as int == total as int + rows as int,
))]
pub(super) fn add_mass(total: u64, rows: i128) -> Option<(u64, u64)> {
    if rows < 0 || rows > (u64::MAX - total) as i128 { return None; }
    let added = rows as u64;
    Some((total + added, added))
}

#[cfg(test)]
#[test]
fn signed_mass_fits_exactly_up_to_the_remaining_capacity() {
    assert_eq!(add_mass(1, -1), None);
    assert_eq!(add_mass(u64::MAX, 0), Some((u64::MAX, 0)));
    assert_eq!(add_mass(u64::MAX - 2, 2), Some((u64::MAX, 2)));
    assert_eq!(add_mass(u64::MAX - 2, 3), None);
    assert_eq!(add_mass(0, i128::MAX), None);
}

/// The counted rows that are left after a group of `rows`. None where the group has more than were counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rows <= left,
        out matches Some(rest) ==> rest + rows == left,
))]
pub(super) fn mass_left(left: u64, rows: u64) -> Option<u64> {
    if rows <= left { Some(left - rows) } else { None }
}

/// Whether a total has to look at each version: its reader sees some labels alone, and neither the group nor a fold of
/// expired rows tells the label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (labelled && !folds_expiry && !grouped)))]
pub(super) fn filters_versions(folds_expiry: bool, labelled: bool, grouped: bool) -> bool {
    !folds_expiry && labelled && !grouped
}

/// Whether a join reports work: its reader keeps time, and some part of it ran.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (clocked && parts > 0)))]
pub(super) fn reports_parts(clocked: bool, parts: usize) -> bool {
    clocked && parts > 0
}

/// Whether a ranking read index entries, by their number before and after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> after <= before))]
pub(super) fn read_entries(before: u64, after: u64) -> bool {
    after > before
}

/// A short batch of distinct row keys ends the current place, even if filtering hid every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (keys >= wanted)))]
pub(super) fn unit_exhausted(keys: usize, wanted: usize) -> bool {
    keys < wanted
}

/// Only a currently indexed slice in the requested valid interval contributes erasure evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !indexed || !valid))]
pub(super) fn current_slice(indexed: bool, valid: bool) -> bool {
    indexed && valid
}

#[cfg(test)]
#[test]
fn stale_and_out_of_window_slices_are_both_excluded() {
    assert!(!current_slice(false, true));
    assert!(!current_slice(true, false));
    assert!(current_slice(true, true));
}
