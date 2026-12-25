//! Up to which cell a page of a spatial region depends on the entries.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_depends_on_the_cell_of_what_it_left() {
        assert_eq!(depends_through(Some(9), None), Some(9));
        assert_eq!(depends_through(None, Some(4)), Some(4));
        assert_eq!(depends_through(Some(9), Some(4)), Some(9));
        assert_eq!(depends_through(None, None), None);
    }
}
