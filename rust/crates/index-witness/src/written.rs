//! The judge's walk over the entries of one commit.
//!
//! An answer is held, or shown live, for as long as no commit wrote what it was read from. The judge therefore asks each
//! written entry, and asks it once: an entry that is passed over keeps an answer that no longer holds, and one that counts
//! twice moves a sum of the corpus that did not move.

#![allow(unexpected_cfgs)]

use crate::{count::count, cover::contains};
#[cfg(verus_keep_ghost)]
use crate::{count::counted, cover::{covers, separated}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

type Range = (Vec<u8>, Vec<u8>);

/// What the judge reads of a written entry.
#[derive(Clone, Copy)]
pub(crate) struct Written<'a> {
    pub(crate) key: &'a [u8],
    /// The commit adds the entry. Otherwise it withdraws it.
    pub(crate) new: bool,
    pub(crate) rows: i64,
    pub(crate) length: i64,
}

/// What a sum over the entries adds up.
#[derive(Clone, Copy)]
pub(crate) enum Measure {
    Rows,
    Length,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn amount(entry: Written<'_>, by: Measure) -> i64 {
    match by { Measure::Rows => entry.rows, Measure::Length => entry.length }
}

/// A written entry lies in the ranges.
pub(crate) open spec fn met(ranges: Seq<(Vec<u8>, Vec<u8>)>, written: Seq<Written<'_>>) -> bool {
    exists|i: int| 0 <= i < written.len() && covers(ranges, (#[trigger] written[i]).key@)
}

/// What the first `len` entries add to the sum over `ranges`, each of them once.
#[verifier::opaque]
pub(crate) open spec fn moved(ranges: Seq<(Vec<u8>, Vec<u8>)>, written: Seq<Written<'_>>, by: Measure, len: int) -> int
    decreases len,
{
    if len <= 0 { 0 } else {
        moved(ranges, written, by, len - 1)
            + counted(ranges, written[len - 1].key@, written[len - 1].new, amount(written[len - 1], by))
    }
}

}

/// Whether the separated list `ranges` holds the key of a written entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures separated(ranges@) ==> out == met(ranges@, written@)))]
pub(crate) fn meets(ranges: &[Range], written: &[Written<'_>]) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= written@.len(),
            separated(ranges@) ==> forall|i: int| 0 <= i < next ==> !covers(ranges@, (#[trigger] written@[i]).key@),
        decreases written@.len() - next,
    ))]
    while next < written.len() {
        if contains(ranges, written[next].key) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(separated(ranges@) ==> covers(ranges@, written@[next as int].key@)); }
            return true;
        }
        next += 1;
    }
    false
}

/// `total` after each written entry, or none where 128 bits do not hold it on the way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures separated(ranges@) ==> {
        &&& (out matches Some(held) ==> held == total + moved(ranges@, written@, by, written@.len() as int))
        &&& (out is None ==> exists|len: int| 0 < len <= written@.len()
            && !(i128::MIN <= total + #[trigger] moved(ranges@, written@, by, len) <= i128::MAX))
    },
))]
pub(crate) fn totalled(total: i128, ranges: &[Range], written: &[Written<'_>], by: Measure) -> Option<i128> {
    let mut sum = total;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(moved(ranges@, written@, by, 0) == 0) by { reveal(moved); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= written@.len(),
            separated(ranges@) ==> sum == total + moved(ranges@, written@, by, next as int),
        decreases written@.len() - next,
    ))]
    while next < written.len() {
        let entry = written[next];
        let rows = match by { Measure::Rows => entry.rows, Measure::Length => entry.length };
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(moved);
            assert(rows == amount(entry, by));
            assert(moved(ranges@, written@, by, next + 1)
                == moved(ranges@, written@, by, next as int) + counted(ranges@, entry.key@, entry.new, rows));
        }
        sum = match count(sum, ranges, entry.key, entry.new, rows) {
            Some(sum) => sum,
            None => return None,
        };
        next += 1;
    }
    Some(sum)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(key: &[u8], new: bool, length: i64) -> Written<'_> { Written { key, new, rows: 1, length } }

    #[test]
    fn each_entry_is_asked_and_counts_once() {
        let ranges = [(b"b".to_vec(), b"d".to_vec())];
        let commit = [written(b"a", true, 7), written(b"b", true, 5), written(b"c", false, 2), written(b"d", true, 9)];
        assert!(meets(&ranges, &commit));
        assert!(meets(&ranges, &commit[2..]));
        assert!(!meets(&ranges, &[commit[0], commit[3]]));
        assert!(!meets(&ranges, &[]));
        assert_eq!(totalled(10, &ranges, &commit, Measure::Length), Some(13));
        assert_eq!(totalled(10, &ranges, &commit, Measure::Rows), Some(10));
        assert_eq!(totalled(i128::MAX, &ranges, &commit, Measure::Rows), None);
    }
}
