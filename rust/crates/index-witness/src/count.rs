//! What one signed entry adds to a sum over the keys of a footprint.
//!
//! A sum decides whether the statistics of an answer still stand. An entry that is left out, or that counts with the wrong
//! sign, keeps an answer whose statistics have moved.

#![allow(unexpected_cfgs)]

use crate::cover::contains;
#[cfg(verus_keep_ghost)]
use crate::cover::{covers, separated};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

type Range = (Vec<u8>, Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {

/// What an entry at `key` means to the sum over `ranges`: `by` for a new row, its negation for a withdrawn one, and nothing
/// outside of them.
pub open spec fn counted(ranges: Seq<(Vec<u8>, Vec<u8>)>, key: Seq<u8>, new: bool, by: i64) -> int {
    if !covers(ranges, key) { 0 } else if new { by as int } else { -(by as int) }
}

}

/// `total` after an entry at `key`, or none where 128 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures separated(ranges@) ==> {
        let sum = total + counted(ranges@, key@, new, by);
        &&& (out matches Some(held) ==> held == sum)
        &&& (out is None ==> sum < i128::MIN || sum > i128::MAX)
    },
))]
pub(crate) fn count(total: i128, ranges: &[Range], key: &[u8], new: bool, by: i64) -> Option<i128> {
    if !contains(ranges, key) { return Some(total); }
    if new { total.checked_add(by as i128) } else { total.checked_sub(by as i128) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_entry_counts_with_its_sign_and_only_inside_the_ranges() {
        let ranges = [(b"b".to_vec(), b"c".to_vec())];
        assert_eq!(count(5, &ranges, b"b", true, 3), Some(8));
        assert_eq!(count(5, &ranges, b"b", false, 3), Some(2));
        assert_eq!(count(5, &ranges, b"c", true, 3), Some(5));
        assert_eq!(count(i128::MAX, &ranges, b"b", true, 1), None);
        assert_eq!(count(i128::MIN, &ranges, b"b", false, 1), None);
        assert_eq!(count(0, &ranges, b"b", false, i64::MIN), Some(1 << 63));
    }
}
