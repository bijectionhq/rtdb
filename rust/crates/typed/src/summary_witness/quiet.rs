//! Which changed values can move an extremum that an answer has. A witness that calls a change quiet leaves the answer as it
//! is, so a value may be passed over only where no change of its rows could matter.
//!
//! `verification/verus/quiet_values` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Extreme { Least, Greatest }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn compared(left: int, right: int) -> Ordering {
    if left < right { Ordering::Less } else if left == right { Ordering::Equal } else { Ordering::Greater }
}

/// `best` can be the extremum of values that have `value` among them.
pub(super) open spec fn reaches(extreme: Extreme, best: int, value: int) -> bool {
    match extreme { Extreme::Least => best <= value, Extreme::Greatest => best >= value }
}

/// Where `anchor` is among the values, `best` is their extremum with `value` and without it, and it is not `value` itself.
pub(super) open spec fn passes(extreme: Extreme, best: int, anchor: int, value: int) -> bool {
    reaches(extreme, best, anchor) ==> reaches(extreme, best, value) && best != value
}

/// A value of the order `at` to the least one can have `before` rows. None is below the least, and without a least one there
/// is no row.
pub open spec fn can_have(at: Option<Ordering>, before: int) -> bool {
    match at { Some(Ordering::Equal) => before > 0, Some(Ordering::Greater) => before >= 0, _ => before == 0 }
}

/// The least value and its rows are the same where a value has `after` rows for `before`.
pub open spec fn same_least(at: Option<Ordering>, before: int, after: int) -> bool {
    match at { Some(Ordering::Greater) => true, Some(Ordering::Equal) => after == before, _ => after == 0 }
}

}

/// Whether a value never decides the extremum while the anchor stays. `order` is that of the anchor to the value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|best: int, anchor: int, value: int| compared(anchor, value) == order
        ==> #[trigger] passes(extreme, best, anchor, value)),
))]
pub(super) fn outdone(extreme: Extreme, order: Ordering) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        // One case of each order that the anchor does not decide.
        let _ = (passes(extreme, 0, 0, 0), passes(extreme, 0, 0, 1), passes(extreme, 1, 1, 0));
        assert(compared(0, 0) == Ordering::Equal && compared(0, 1) == Ordering::Less && compared(1, 0) == Ordering::Greater);
        assert(!passes(extreme, 0, 0, 0));
        assert(extreme is Greatest ==> !passes(extreme, 0, 0, 1));
        assert(extreme is Least ==> !passes(extreme, 1, 1, 0));
    }
    match (extreme, order) {
        (Extreme::Least, Ordering::Less) | (Extreme::Greatest, Ordering::Greater) => true,
        _ => false,
    }
}

/// Whether a change of the rows of a value can move the least one. `at` is the order of the value to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exists|before: int, after: int| #[trigger] can_have(at, before) && after >= 0 && !#[trigger] same_least(at, before, after)),
))]
pub(super) fn watched(at: Option<Ordering>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        if at != Some(Ordering::Greater) {
            let before = if at == Some(Ordering::Equal) { 1int } else { 0int };
            assert(can_have(at, before) && !same_least(at, before, 2));
        }
    }
    match at { Some(Ordering::Greater) => false, _ => true }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_worse_value_is_passed_over() {
        use Ordering::{Equal, Greater, Less};
        assert_eq!([Less, Equal, Greater].map(|order| outdone(Extreme::Least, order)), [true, false, false]);
        assert_eq!([Less, Equal, Greater].map(|order| outdone(Extreme::Greatest, order)), [false, false, true]);
        assert_eq!([None, Some(Less), Some(Equal), Some(Greater)].map(watched), [true, true, true, false]);
    }
}
