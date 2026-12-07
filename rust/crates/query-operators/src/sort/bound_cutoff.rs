//! The early-stop decision of a sorted run against the remaining input's order bound.
//!
//! A `SortLimit` block whose first `limit` ordered rows all strictly precede every row
//! the input can still produce is final: no unread row can enter the top `limit`.
//! The run tests only its `limit`-th ordered row, the cutoff row, against the bound.
//! This module holds that decision over plain values, so a Verus area can mount it;
//! `batches.rs` reads the cutoff row and compares its first key with the bound's.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cutoff row's first sort key against the bound's key, already in the bound's direction.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Comparison {
    Less,
    Equal,
    Greater,
}

#[cfg(not(verus_keep_ghost))]
impl From<std::cmp::Ordering> for Comparison {
    fn from(order: std::cmp::Ordering) -> Self {
        match order {
            std::cmp::Ordering::Less => Self::Less,
            std::cmp::Ordering::Equal => Self::Equal,
            std::cmp::Ordering::Greater => Self::Greater,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn may_consult(directions_agree: bool, comparable: bool, limit: nat, ordered: nat) -> bool {
        directions_agree && comparable && 1 <= limit && limit <= ordered
    }

    pub open spec fn breaks_ties_by_iid(key_descending: bool, tie_descending: bool, iid_column: bool) -> bool {
        key_descending == tie_descending && iid_column
    }

    pub open spec fn iid_before(descending: bool, row: u128, bound: u128) -> bool {
        if descending { bound < row } else { row < bound }
    }

    pub open spec fn row_before(descending: bool, key: Comparison, row_iid: Option<u128>, bound_iid: Option<u128>) -> bool {
        match key {
            Comparison::Less => true,
            Comparison::Equal => match row_iid {
                None => false,
                Some(row) => match bound_iid {
                    None => false,
                    Some(bound) => iid_before(descending, row, bound),
                },
            },
            Comparison::Greater => false,
        }
    }
}

/// Whether the run may test its cutoff row against the bound at all.
/// The first sort key must order in the bound's direction over a type the bound compares,
/// and the run must hold at least `limit >= 1` ordered rows; the cutoff row is then at `limit - 1`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == may_consult(directions_agree, comparable, limit as nat, ordered as nat),
))]
pub fn consults(directions_agree: bool, comparable: bool, limit: usize, ordered: usize) -> bool {
    directions_agree && comparable && limit >= 1 && limit <= ordered
}

/// Whether the sort's single tail column breaks first-key ties by `_iid` in the key's direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == breaks_ties_by_iid(key_descending, tie_descending, iid_column),
))]
pub fn iid_tie(key_descending: bool, tie_descending: bool, iid_column: bool) -> bool {
    iid_column && key_descending == tie_descending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == iid_before(descending, row, bound),
))]
fn iid_precedes(descending: bool, row: u128, bound: u128) -> bool {
    if descending { row > bound } else { bound > row }
}

/// Whether the cutoff row strictly precedes the bound, so the run may stop.
/// `key` is the row's first key against the bound's key in the bound's direction.
/// `row_iid` is the row's `_iid` when the sort breaks ties by it, else `None`;
/// `bound_iid` is the bound's `_iid`, `None` when the bound covers every row at its key.
/// An equal key stops only when both are known and the row's `_iid` strictly precedes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == row_before(descending, key, row_iid, bound_iid),
))]
pub fn precedes(descending: bool, key: Comparison, row_iid: Option<u128>, bound_iid: Option<u128>) -> bool {
    match key {
        Comparison::Less => true,
        Comparison::Equal => match row_iid {
            None => false,
            Some(row) => match bound_iid {
                None => false,
                Some(bound) => iid_precedes(descending, row, bound),
            },
        },
        Comparison::Greater => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{Comparison, consults, iid_tie, precedes};

    #[test]
    fn the_run_consults_only_a_full_prefix_in_the_bound_direction() {
        assert!(consults(true, true, 3, 3));
        assert!(consults(true, true, 1, 5));
        assert!(!consults(true, true, 0, 5));
        assert!(!consults(true, true, 4, 3));
        assert!(!consults(false, true, 3, 3));
        assert!(!consults(true, false, 3, 3));
    }

    #[test]
    fn only_an_iid_column_in_the_key_direction_breaks_ties() {
        assert!(iid_tie(false, false, true));
        assert!(iid_tie(true, true, true));
        assert!(!iid_tie(false, true, true));
        assert!(!iid_tie(true, false, true));
        assert!(!iid_tie(false, false, false));
    }

    #[test]
    fn an_earlier_key_stops_and_a_later_key_never_does() {
        for descending in [false, true] {
            for row in [None, Some(1)] {
                for bound in [None, Some(0), Some(2)] {
                    assert!(precedes(descending, Comparison::Less, row, bound));
                    assert!(!precedes(descending, Comparison::Greater, row, bound));
                }
            }
        }
    }

    #[test]
    fn an_equal_key_stops_only_on_a_strictly_earlier_known_iid() {
        assert!(!precedes(false, Comparison::Equal, None, None));
        assert!(!precedes(false, Comparison::Equal, None, Some(5)));
        assert!(!precedes(false, Comparison::Equal, Some(1), None));
        assert!(precedes(false, Comparison::Equal, Some(1), Some(5)));
        assert!(!precedes(false, Comparison::Equal, Some(5), Some(5)));
        assert!(!precedes(false, Comparison::Equal, Some(9), Some(5)));
        assert!(precedes(true, Comparison::Equal, Some(9), Some(5)));
        assert!(!precedes(true, Comparison::Equal, Some(5), Some(5)));
        assert!(!precedes(true, Comparison::Equal, Some(1), Some(5)));
    }

    #[test]
    fn iids_compare_as_unsigned_big_endian_integers() {
        let mut first = [0u8; 16];
        first[15] = 255;
        let mut next = [0u8; 16];
        next[14] = 1;
        let (first, next) = (u128::from_be_bytes(first), u128::from_be_bytes(next));
        assert!(precedes(false, Comparison::Equal, Some(first), Some(next)));
        assert!(!precedes(false, Comparison::Equal, Some(next), Some(first)));
    }

    #[test]
    fn comparisons_follow_std_ordering() {
        assert_eq!(Comparison::from(std::cmp::Ordering::Less), Comparison::Less);
        assert_eq!(Comparison::from(std::cmp::Ordering::Equal), Comparison::Equal);
        assert_eq!(Comparison::from(std::cmp::Ordering::Greater), Comparison::Greater);
    }
}
