//! How many guards select an arm, and which put is live whatever is stored.
//!
//! `verification/verus/w41_c07_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The guards of a selection, or the greatest number where they do not fit.
pub(crate) open spec fn selecting(common: int, conditional: int) -> int {
    if common + conditional <= usize::MAX { common + conditional } else { usize::MAX as int }
}

/// A row is live at every instant where its valid time ends on neither side.
pub(crate) open spec fn unbounded(from: bool, to: bool) -> bool { !from && !to }

}

/// How many guards select the arm: those of the submission and those of its condition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selecting(common as int, conditional as int)))]
pub(crate) fn selection_guards(common: usize, conditional: usize) -> usize {
    if conditional > usize::MAX - common { usize::MAX } else { common + conditional }
}

/// Whether a put leaves its row live at the commit. One with a bound of its own can start later or be over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unbounded(from, to)))]
pub(crate) fn is_unbounded(from: bool, to: bool) -> bool {
    !from && !to
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_put_with_either_bound_is_not_live_for_certain() {
        assert!(is_unbounded(false, false));
        assert!(!is_unbounded(true, false) && !is_unbounded(false, true));
    }

    #[test]
    fn a_count_of_guards_stops_at_the_greatest_number() {
        assert_eq!((selection_guards(2, 3), selection_guards(usize::MAX, 1)), (5, usize::MAX));
    }
}
