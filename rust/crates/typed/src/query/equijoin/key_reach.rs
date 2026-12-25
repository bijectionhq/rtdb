//! How far a page of an index run belongs to the keys that were asked for. The rows from the bound on are of a later question.
//!
//! `verification/verus/key_reach` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first `end` rows lie before the bound, and all others behind it.
pub open spec fn parts(behind: Seq<bool>, end: int) -> bool {
    &&& 0 <= end <= behind.len()
    &&& forall|row: int| 0 <= row < behind.len() ==> #[trigger] behind[row] == (end <= row)
}

}

/// How many rows lie before the bound, where `behind` says of each whether it does not. None where a row before it follows
/// one behind it: that page is not in the order of its index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => parts(behind@, end as int),
        None => forall|end: int| !#[trigger] parts(behind@, end),
    },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(super) fn reach(behind: &[bool]) -> Option<usize> {
    let mut end: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant end <= behind@.len(), forall|row: int| 0 <= row < end ==> !#[trigger] behind@[row],
        decreases behind@.len() - end,
    ))]
    while end < behind.len() && !behind[end] { end += 1; }
    let mut row = end;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            end <= row <= behind@.len(),
            end < behind@.len() ==> behind@[end as int],
            forall|before: int| 0 <= before < end ==> !#[trigger] behind@[before],
            forall|after: int| end <= after < row ==> #[trigger] behind@[after],
        decreases behind@.len() - row,
    ))]
    while row < behind.len() {
        if !behind[row] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|cut: int| !#[trigger] parts(behind@, cut) by {
                    assert(behind@[end as int] && !behind@[row as int]);
                }
            }
            return None;
        }
        row += 1;
    }
    Some(end)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_ends_at_the_first_row_behind_its_bound() {
        assert_eq!([reach(&[]), reach(&[false, true, true]), reach(&[false]), reach(&[true, false])], [Some(0), Some(1), Some(1), None]);
    }
}
