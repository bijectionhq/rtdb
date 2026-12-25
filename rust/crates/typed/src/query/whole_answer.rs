//! Which rows of a finished answer a page has, and which rows of a partition have a rank within its limit.
//!
//! `verification/verus/whole_answer` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The rows before the distinct row at `row`, each with its copies. Its competition rank is one more.
pub open spec fn ahead(copies: Seq<u64>, row: int) -> int
    decreases row,
{
    if row <= 0 { 0 } else { ahead(copies, row - 1) + copies[row - 1] }
}

pub open spec fn within(copies: Seq<u64>, row: int, limit: Option<u32>) -> bool {
    limit matches Some(limit) ==> ahead(copies, row) + 1 <= limit
}

}

/// The end of the page of `size` rows from `start` on, and whether rows are left behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= len, size > 0,
    ensures
        start <= out.0 <= len,
        out.0 - start <= size,
        out.1 == (out.0 < len),
        // Only a full page leaves rows, so each page before the last gets further.
        out.1 ==> out.0 - start == size,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(super) fn page(len: usize, start: usize, size: usize) -> (usize, bool) {
    if size < len - start { (start + size, true) } else { (len, false) }
}

/// Whether a row behind all of the `kept` rows has a rank above the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|copies: Seq<u64>| #[trigger] ahead(copies, copies.len() as int) == kept
        ==> out == !within(copies, copies.len() as int, limit),
))]
pub(super) fn full(kept: u64, limit: Option<u32>) -> bool {
    match limit { Some(limit) => kept >= limit as u64, None => false }
}

/// Whether the last of the `kept` rows, which has `last` copies, has a rank above the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|copies: Seq<u64>| copies.len() > 0 && #[trigger] ahead(copies, copies.len() as int) == kept && copies.last() == last
        ==> out == !within(copies, copies.len() - 1, limit),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(super) fn last_is_past(kept: u64, last: u64, limit: Option<u32>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|copies: Seq<u64>| copies.len() > 0 && #[trigger] ahead(copies, copies.len() as int) == kept && copies.last() == last
            implies kept >= last && ahead(copies, copies.len() - 1) == kept - last by { some_are_ahead(copies, copies.len() - 1); }
    }
    let out = full(if last < kept { kept - last } else { 0 }, limit);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|copies: Seq<u64>| copies.len() > 0 && #[trigger] ahead(copies, copies.len() as int) == kept && copies.last() == last
            implies ahead(copies.drop_last(), copies.drop_last().len() as int) == kept - last by {
            ahead_prefix(copies, copies.drop_last(), copies.drop_last().len() as int);
        }
    }
    out
}

/// The rank of a row behind `seen` others of its partition, and how many are seen with its own copies. None where one of
/// the two has no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((rank, next)) => rank == seen + 1 && next == seen + copies,
        None => seen >= i64::MAX || seen + copies > u64::MAX,
    },
))]
#[allow(clippy::arithmetic_side_effects, clippy::cast_possible_wrap, reason = "Verus proves the sums and the cast in range.")]
pub(super) fn ranked(seen: u64, copies: u64) -> Option<(i64, u64)> {
    if seen >= i64::MAX as u64 || copies > u64::MAX - seen { return None; }
    Some((seen as i64 + 1, seen + copies))
}

#[cfg(verus_keep_ghost)]
verus! {

pub proof fn some_are_ahead(copies: Seq<u64>, row: int)
    ensures ahead(copies, row) >= 0,
    decreases row,
{
    if row > 0 { some_are_ahead(copies, row - 1); }
}

proof fn ahead_prefix(copies: Seq<u64>, prefix: Seq<u64>, row: int)
    requires 0 <= row <= prefix.len(), prefix.len() <= copies.len(),
        forall|i: int| 0 <= i < row ==> #[trigger] prefix[i] == copies[i],
    ensures ahead(prefix, row) == ahead(copies, row),
    decreases row,
{
    if row > 0 { ahead_prefix(copies, prefix, row - 1); }
}

}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn pages_and_ranks_end_where_they_should() {
        assert_eq!([page(5, 0, 2), page(5, 2, 3), page(5, 5, 1), page(5, 1, usize::MAX)], [(2, true), (5, false), (5, false), (5, false)]);
        // Ranks 1, 2 and 2: the peers at the limit stay together.
        assert!(!last_is_past(3, 2, Some(2)) && last_is_past(3, 2, Some(1)) && !last_is_past(3, 2, None));
        assert!(full(3, Some(3)) && !full(2, Some(3)) && !full(u64::MAX, None));
        assert_eq!([ranked(0, 4), ranked(4, u64::MAX), ranked(i64::MAX as u64, 0)], [Some((1, 4)), None, None]);
    }
}
