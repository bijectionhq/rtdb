//! Which interests a page has to ask for a row, and which hear of an address alone.
//!
//! A page reads fewer rows of a place where the filters of its interests can rule a row out by its id. One interest that is
//! left out of that list would never hear of its rows. And a marker that names only a table is told to an interest that takes
//! every row of it: another would learn of a row that may be none of its own. Verus area `interest_postings`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "A vector shows its items to Verus without a conversion.")]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A selection takes a row that lies at one of its places and passes its filter.
pub(crate) open spec fn takes_row(every: bool, filtered: bool, listed: bool, passes: bool) -> bool {
    (every || listed) && (filtered ==> passes)
}

}

/// Whether the selection takes every row of its table, wherever it lies and whatever it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|listed: bool, passes: bool| #[trigger] takes_row(every, filtered, listed, passes)),
))]
pub(super) fn takes_every_row(every: bool, filtered: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { assert(takes_row(every, filtered, false, false) == (every && !filtered)); }
    every && !filtered
}

/// The filter of each interest, if every one of them has a filter that passes the test.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|filter: &F| #[trigger] tests.requires((filter,)),
    ensures out matches Some(held) ==> held@.len() == filters@.len() && forall|i: int| 0 <= i < held@.len() ==>
        filters@[i] == Some(#[trigger] held@[i]) && tests.ensures((held@[i],), true),
))]
pub(super) fn each_tested<'f, F, Tests: Fn(&F) -> bool>(filters: &Vec<Option<&'f F>>, tests: Tests) -> Option<Vec<&'f F>> {
    let mut held: Vec<&'f F> = Vec::new();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= filters@.len(), held@.len() == at,
            forall|filter: &F| #[trigger] tests.requires((filter,)),
            forall|i: int| 0 <= i < at ==> filters@[i] == Some(#[trigger] held@[i]) && tests.ensures((held@[i],), true),
        decreases filters@.len() - at,
    ))]
    while at < filters.len() {
        let Some(filter) = filters[at] else { return None };
        if !tests(filter) { return None; }
        held.push(filter);
        at += 1;
    }
    Some(held)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn one_interest_without_the_test_keeps_every_row() {
        let even = |filter: &i32| filter % 2 == 0;
        assert_eq!(each_tested(&vec![Some(&2), Some(&4)], even), Some(vec![&2, &4]));
        assert_eq!(each_tested(&vec![Some(&2), None], even), None);
        assert_eq!(each_tested(&vec![Some(&2), Some(&3)], even), None);
    }

    #[test]
    fn only_a_whole_table_without_a_filter_takes_every_row() {
        assert!(takes_every_row(true, false));
        assert!(!takes_every_row(true, true) && !takes_every_row(false, false));
    }
}
