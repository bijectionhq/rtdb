//! Which changed values can move an extremum that an answer has. A witness that calls a change quiet leaves the answer as it
//! is, so a value may be passed over only where no change of its rows could matter.
//!
//! `verification/verus/quiet_values` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_worse_value_is_passed_over() {
        use Ordering::{Equal, Greater, Less};
        let decisions = |extreme: &Extreme| [Less, Equal, Greater].map(|order| outdone(*extreme, order));
        assert_eq!(decisions(&Extreme::Least), [true, false, false]);
        assert_eq!(decisions(&Extreme::Greatest), [false, false, true]);
    }
}
