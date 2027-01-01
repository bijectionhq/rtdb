//! The sums of a census: four numbers that change together, or not at all.
//!
//! A total that wrapped would admit a database past its limits, and one that went below zero would refuse it for good.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The four numbers of a total, in the order in which it stores them.
pub(super) type Four = (u64, u64, u64, u64);

#[cfg(verus_keep_ghost)]
verus! {

/// `whole` is what `part` and `rest` make together.
pub(super) closed spec fn made_of(whole: Four, part: Four, rest: Four) -> bool {
    &&& whole.0 == part.0 + rest.0
    &&& whole.1 == part.1 + rest.1
    &&& whole.2 == part.2 + rest.2
    &&& whole.3 == part.3 + rest.3
}

/// A row that is counted and then taken out again leaves the total as it was.
pub(super) proof fn a_row_comes_and_goes(before: Four, row: Four, held: Four, after: Four)
    requires made_of(held, before, row), made_of(held, row, after),
    ensures after == before,
{
}

}

/// Both totals together. None where one of the numbers has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> left.0 + right.0 <= u64::MAX && left.1 + right.1 <= u64::MAX
        && left.2 + right.2 <= u64::MAX && left.3 + right.3 <= u64::MAX,
    out matches Some(whole) ==> made_of(whole, left, right),
    out is None ==> forall|whole: Four| !#[trigger] made_of(whole, left, right),
))]
pub(super) fn plus(left: Four, right: Four) -> Option<Four> {
    if u64::MAX - left.0 < right.0 || u64::MAX - left.1 < right.1 || u64::MAX - left.2 < right.2 || u64::MAX - left.3 < right.3 {
        return None;
    }
    Some((left.0 + right.0, left.1 + right.1, left.2 + right.2, left.3 + right.3))
}

/// What is left of a total without `part`. None where the total never held it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> part.0 <= whole.0 && part.1 <= whole.1 && part.2 <= whole.2 && part.3 <= whole.3,
    out matches Some(rest) ==> made_of(whole, part, rest),
    out is None ==> forall|rest: Four| !#[trigger] made_of(whole, part, rest),
))]
pub(super) fn without(whole: Four, part: Four) -> Option<Four> {
    if whole.0 < part.0 || whole.1 < part.1 || whole.2 < part.2 || whole.3 < part.3 { return None; }
    Some((whole.0 - part.0, whole.1 - part.1, whole.2 - part.2, whole.3 - part.3))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_total_changes_whole_or_not_at_all() {
        assert_eq!(plus((1, 2, 3, 4), (10, 20, 30, 40)), Some((11, 22, 33, 44)));
        assert_eq!(without((11, 22, 33, 44), (10, 20, 30, 40)), Some((1, 2, 3, 4)));
        assert_eq!(plus((0, 0, 0, u64::MAX), (0, 0, 0, 1)), None);
        assert_eq!(without((9, 0, 9, 9), (1, 1, 1, 1)), None);
    }
}
