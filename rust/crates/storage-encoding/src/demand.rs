//! Which row of a page a decision was made for, where an expression was evaluated only for the rows that ask for it.
//!
//! The rows that ask are the set bits of packed words, lowest bit first. An operand is evaluated for them in order, so its
//! value number `k` is that of the row with `k` set bits below it ([`rank`]). Everything that carries a decision back to its
//! row counts so. Verus area `demand` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::{bit, marked, needed, no_bit_of_zero, one_form};

#[cfg(verus_keep_ghost)]
verus! {

/// How many of the rows below `row` ask.
#[verifier::opaque]
pub open spec fn rank(asking: Seq<u64>, row: int) -> int
    decreases row,
{
    if row <= 0 { 0 } else { rank(asking, row - 1) + if bit(asking, row - 1) { 1int } else { 0 } }
}

pub proof fn rank_grows(asking: Seq<u64>, row: int, later: int)
    requires row <= later,
    ensures rank(asking, row) <= rank(asking, later),
    decreases later - row,
{
    reveal(rank);
    if row < later { rank_grows(asking, row, later - 1); }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row < 64 * words@.len(),
    ensures out == bit(words@, row as int),
))]
#[allow(clippy::indexing_slicing, reason = "The caller holds a word for each row.")]
fn asks(words: &[u64], row: usize) -> bool { (words[row / 64] >> ((row % 64) as u64)) & 1 == 1 }

/// The rows below `len` that ask, in order. `count` is how many room is made for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len <= 64 * asking@.len(),
    ensures
        out@.len() == rank(asking@, len as int),
        forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < len && bit(asking@, out@[k] as int)
            && rank(asking@, out@[k] as int) == k,
        forall|row: int| 0 <= row < len && #[trigger] bit(asking@, row) ==> rank(asking@, row) < out@.len()
            && out@[rank(asking@, row)] == row,
))]
pub fn places(asking: &[u64], len: usize, count: usize) -> Vec<usize> {
    let mut out: Vec<usize> = Vec::with_capacity(count);
    let mut row = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rank(asking@, 0) == 0) by { reveal(rank); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= len <= 64 * asking@.len(),
            out@.len() == rank(asking@, row as int),
            forall|k: int| 0 <= k < out@.len() ==> (#[trigger] out@[k]) < row && bit(asking@, out@[k] as int)
                && rank(asking@, out@[k] as int) == k,
            forall|at: int| 0 <= at < row && #[trigger] bit(asking@, at) ==> rank(asking@, at) < out@.len()
                && out@[rank(asking@, at)] == at,
        decreases len - row,
    ))]
    while row < len {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rank(asking@, row + 1) == rank(asking@, row as int) + if bit(asking@, row as int) { 1int } else { 0 })
                by { reveal(rank); }
        }
        if asks(asking, row) { out.push(row); }
        row += 1;
    }
    out
}

/// The rows below `len` that ask and whose own decision is set. `decided` holds one decision for each row that asks, in
/// their order, and `count` of them. `None` where a row that asks has no decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        len <= 64 * asking@.len(),
        count <= 64 * decided@.len(),
    ensures
        out matches Some(rows) ==> one_form(rows@, len as int) && forall|row: int| 0 <= row < len ==>
            #[trigger] bit(rows@, row) == (bit(asking@, row) && bit(decided@, rank(asking@, row))),
        out is None ==> count < rank(asking@, len as int),
))]
#[allow(clippy::indexing_slicing, reason = "A word is pushed before the first row that it holds.")]
pub fn lift(asking: &[u64], len: usize, decided: &[u64], count: usize) -> Option<Vec<u64>> {
    let mut rows: Vec<u64> = Vec::with_capacity(len / 64 + 1);
    let mut row = 0;
    let mut next = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rank(asking@, 0) == 0) by { reveal(rank); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= len <= 64 * asking@.len(),
            count <= 64 * decided@.len(),
            next <= row,
            next == rank(asking@, row as int),
            next <= count,
            rows@.len() == needed(row as int),
            forall|at: int| 0 <= at < row ==>
                #[trigger] bit(rows@, at) == (bit(asking@, at) && bit(decided@, rank(asking@, at))),
            forall|at: int| row <= at < 64 * rows@.len() ==> !#[trigger] bit(rows@, at),
        decreases len - row,
    ))]
    while row < len {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(rank(asking@, row + 1) == rank(asking@, row as int) + if bit(asking@, row as int) { 1int } else { 0 })
                by { reveal(rank); }
        }
        if row % 64 == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: int| 0 <= at < 64 * (rows@.len() + 1) implies
                    #[trigger] bit(rows@.push(0u64), at) == (at < row && bit(rows@, at)) by {
                    if at >= row { no_bit_of_zero((at % 64) as u64); }
                }
            }
            rows.push(0);
        }
        if asks(asking, row) {
            if next >= count {
                #[cfg(verus_keep_ghost)]
                proof! { rank_grows(asking@, row + 1, len as int); }
                return None;
            }
            if asks(decided, next) {
                let last = row / 64;
                let place = (row % 64) as u64;
                let word = rows[last] | (1u64 << place);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|at: int| 0 <= at < 64 * rows@.len() implies
                        #[trigger] bit(rows@.update(last as int, word), at) == (at == row || bit(rows@, at)) by {
                        if at / 64 == last { marked(rows@[last as int], place, (at % 64) as u64); }
                    }
                }
                rows[last] = word;
            }
            next += 1;
        }
        row += 1;
    }
    Some(rows)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn packed(bits: &[bool]) -> Vec<u64> {
        bits.chunks(64).map(|chunk| chunk.iter().enumerate().fold(0, |word, (at, bit)| word | u64::from(*bit) << at)).collect()
    }

    /// (Unrun.)
    #[test]
    fn each_decision_reaches_the_row_that_asked_for_it() {
        for len in [0, 1, 63, 64, 65, 130, 200] {
            for (every, keep) in [(1, 1), (1, 3), (2, 2), (3, 1), (7, 2), (300, 1)] {
                let asking: Vec<bool> = (0..len).map(|row| row % every == every - 1).collect();
                let expected: Vec<usize> = (0..len).filter(|row| asking[*row]).collect();
                assert_eq!(places(&packed(&asking), len, 0), expected);
                let decided: Vec<bool> = (0..expected.len()).map(|k| k % keep == 0).collect();
                let kept: Vec<bool> = (0..len).map(|row| expected.iter().position(|at| *at == row).is_some_and(|k| decided[k])).collect();
                assert_eq!(lift(&packed(&asking), len, &packed(&decided), decided.len()), Some(packed(&kept)));
                if let Some(short) = decided.len().checked_sub(1) {
                    assert_eq!(lift(&packed(&asking), len, &packed(&decided), short), None);
                }
            }
        }
    }
}
