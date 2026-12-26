//! Which rows of a finished answer a page has, and which rows of a partition have a rank within its limit.
//!
//! `verification/verus/whole_answer` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An absent cursor starts the order. A cursor whose key is absent is stale.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Position {
    First,
    After(Option<usize>),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: whole_answer = RTDB.Query.Semantics.sliceEnd
pub open spec fn page_end(start: nat, size: nat, len: nat) -> nat {
    if start + size < len { start + size } else { len }
}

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
        out.0 == page_end(start as nat, size as nat, len as nat),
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

/// The half-open range to deliver and the index whose key to seal as the next cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires size > 0,
    ensures match out {
        None => match from {
            Position::First => false,
            Position::After(None) => true,
            Position::After(Some(at)) => at >= len,
        },
        Some((start, end, resume)) => {
            &&& match from {
                Position::First => start == 0,
                Position::After(None) => false,
                Position::After(Some(at)) => start == at + 1,
            }
            &&& start <= end <= len
            &&& end == page_end(start as nat, size as nat, len as nat)
            &&& match resume {
                None => end == len,
                Some(at) => start <= at && at + 1 == end && end < len,
            }
        },
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "The key is in range and every nonterminal page is nonempty.")]
pub(super) fn positioned_page(len: usize, from: Position, size: usize) -> Option<(usize, usize, Option<usize>)> {
    let start = match from {
        Position::First => 0,
        Position::After(None) => return None,
        Position::After(Some(at)) => {
            if at >= len { return None; }
            at + 1
        }
    };
    let (end, more) = page(len, start, size);
    let resume = if more { Some(end - 1) } else { None };
    Some((start, end, resume))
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
    fn absent_cursor_and_missing_key_differ_even_for_empty_results() {
        use Position::{After, First};
        assert_eq!(positioned_page(0, First, 1), Some((0, 0, None)));
        assert_eq!(positioned_page(0, After(None), 1), None);
        assert_eq!(positioned_page(3, After(Some(0)), 1), Some((1, 2, Some(1))));
        assert_eq!(positioned_page(3, After(Some(1)), usize::MAX), Some((2, 3, None)));
        assert_eq!(positioned_page(3, After(Some(2)), 1), Some((3, 3, None)));
        assert_eq!(positioned_page(usize::MAX, After(Some(usize::MAX)), 1), None);
    }

    #[test]
    fn pages_and_ranks_end_where_they_should() {
        assert_eq!([page(5, 0, 2), page(5, 2, 3), page(5, 5, 1), page(5, 1, usize::MAX)], [(2, true), (5, false), (5, false), (5, false)]);
        // Ranks 1, 2 and 2: the peers at the limit stay together.
        assert!(!last_is_past(3, 2, Some(2)) && last_is_past(3, 2, Some(1)) && !last_is_past(3, 2, None));
        assert!(full(3, Some(3)) && !full(2, Some(3)) && !full(u64::MAX, None));
        assert_eq!([ranked(0, 4), ranked(4, u64::MAX), ranked(i64::MAX as u64, 0)], [Some((1, 4)), None, None]);
    }
}
