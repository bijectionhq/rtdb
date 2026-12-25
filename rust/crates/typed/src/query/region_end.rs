//! Where a page of a spatial region ends, and up to which cell it depends on the entries.
//!
//! The Verus area is `region_end`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last cell that can change the page, or none where every cell can. `left` is the cell of the first entry that the page
/// had no work left for, and `lookahead` the cell of the first hit that it had no room for.
///
/// The continuation says that something is left. So a commit that takes away what is left changes the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> left is None && lookahead is None,
        left matches Some(cell) ==> cell <= out->0,
        lookahead matches Some(cell) ==> cell <= out->0,
        // It names a cell that the page met, so no commit behind it ends the page.
        out == left || out == lookahead,
))]
pub(super) fn depends_through(left: Option<u64>, lookahead: Option<u64>) -> Option<u64> {
    match (left, lookahead) {
        (Some(left), Some(lookahead)) => Some(if left < lookahead { lookahead } else { left }),
        (Some(left), None) => Some(left),
        (None, lookahead) => lookahead,
    }
}

/// The entry that a page met before this one.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Before {
    Nothing,
    /// Another version of the same one.
    Itself,
    Another,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Next {
    Take,
    /// The page is full, and nothing from here on joins it.
    End,
    /// The page goes on after the entry before this one.
    Leave,
}

/// What a region page does with an entry. `behind` tells that the page is full before it, and `spend` takes one unit of the
/// work of the read, or tells that none is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires spend.requires(()),
    ensures
        out is End == behind,
        // The page names the entry after which it goes on, so it takes at least one: a chain of pages comes to its end.
        out is Leave ==> before is Another,
        // The versions of one entry stay on one page, since the cursor stands after all of them.
        before is Itself && !behind ==> out is Take,
        before is Another && !behind ==> spend.ensures((), out is Take),
))]
pub(super) fn next_entry<F: FnOnce() -> bool>(behind: bool, before: Before, spend: F) -> Next {
    if behind { return Next::End; }
    match before {
        Before::Itself => Next::Take,
        Before::Nothing => {
            // The first entry is taken whatever the work.
            let _ = spend();
            Next::Take
        }
        Before::Another => if spend() { Next::Take } else { Next::Leave },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_without_work_leaves_the_next_entry_and_never_the_first() {
        assert_eq!(next_entry(false, Before::Another, || false), Next::Leave);
        assert_eq!(next_entry(false, Before::Another, || true), Next::Take);
        assert_eq!(next_entry(false, Before::Itself, || false), Next::Take);
        assert_eq!(next_entry(false, Before::Nothing, || false), Next::Take);
        assert_eq!(next_entry(true, Before::Another, || true), Next::End);
    }

    #[test]
    fn a_page_depends_on_the_cell_of_what_it_left() {
        assert_eq!(depends_through(Some(9), None), Some(9));
        assert_eq!(depends_through(None, Some(4)), Some(4));
        assert_eq!(depends_through(Some(9), Some(4)), Some(9));
        assert_eq!(depends_through(None, None), None);
    }
}
