//! How much of a record the held copies of an erase take, what their removal adds to the ledger, and which are written.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A number of bytes, or the most that the count holds.
pub(super) open spec fn capped(bytes: int) -> int { if bytes <= u64::MAX { bytes } else { u64::MAX as int } }

/// A number of ledger subjects, or the most that the count holds.
pub(super) open spec fn bounded(subjects: int) -> int { if subjects <= usize::MAX { subjects } else { usize::MAX as int } }

}

/// About how many bytes one unit of a copy takes, with its index entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(2 * len + 128)))]
pub(super) fn unit_bytes(len: u64) -> u64 {
    if len <= (u64::MAX - 128) / 2 { 2 * len + 128 } else { u64::MAX }
}

/// Two counts of bytes together. A count never starts again, so a plan that is too large stays too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(one + other)))]
pub(super) fn sum_bytes(one: u64, other: u64) -> u64 {
    if one <= u64::MAX - other { one + other } else { u64::MAX }
}

/// About how many bytes one copy takes: its image, its units and its key's other entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(image + units + 1024)))]
pub(super) fn copy_bytes(image: u64, units: u64) -> u64 {
    sum_bytes(sum_bytes(image, units), 1024)
}

/// The most that the removal of a copy adds to the ledger: its row with its one version, and the posting of each unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bounded(3 + 2 * units)))]
pub(super) fn removal_subjects(units: usize) -> usize {
    if units <= (usize::MAX - 3) / 2 { 3 + 2 * units } else { usize::MAX }
}

/// The subjects counted so far with those of one more copy. A copy that several versions make is removed once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if first { bounded(held + more) } else { held as int }))]
pub(super) fn with_subjects(held: usize, first: bool, more: usize) -> usize {
    if !first {
        held
    } else if held <= usize::MAX - more {
        held + more
    } else {
        usize::MAX
    }
}

/// Whether a version is the last one captured, after which a short part is written too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> index + 1 == versions))]
pub(super) fn is_last(index: usize, versions: usize) -> bool {
    index < versions && versions - index == 1
}

/// Whether an erase takes a copy back from its hold: it closes a unit that marks a held copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held_unit && closing))]
pub(super) fn takes_back(held_unit: bool, closing: bool) -> bool {
    held_unit && closing
}

/// The part after `part`. The last number has none after it, and a record of it again is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(part + 1)))]
pub(super) fn next_part(part: u64) -> u64 {
    if part < u64::MAX { part + 1 } else { part }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_count_of_copies_never_starts_again() {
        assert_eq!((unit_bytes(3), unit_bytes(u64::MAX)), (134, u64::MAX));
        assert_eq!((copy_bytes(10, 134), copy_bytes(u64::MAX, 1)), (1168, u64::MAX));
        assert_eq!((removal_subjects(2), removal_subjects(usize::MAX)), (7, usize::MAX));
        assert_eq!((with_subjects(1, true, 7), with_subjects(8, false, 7)), (8, 8));
        assert!(is_last(1, 2) && !is_last(0, 2) && !is_last(0, 0));
    }
}
