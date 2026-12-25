//! Where the children of a new row end, as the offset that Arrow stores behind it.
//!
//! The children of a row follow those of the row before it, and an offset of the column's width must name their end. What a
//! builder writes so passes the door of [`crate::page`] again. `verification/verus/built_rows` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end of a row that has `more` children behind the end `before` of the last row. `None` where it lies past `most`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (before + more <= most),
        out matches Some(end) ==> end == before + more,
))]
pub fn grown(before: usize, more: usize, most: usize) -> Option<usize> {
    if before > most || more > most - before { return None; }
    Some(before + more)
}

/// The end of a row whose children are all up to the count `children`. `None` where it lies past `most` or before the end
/// `before` of the last row.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (before <= children <= most),
        out matches Some(end) ==> end == children,
))]
pub fn reached(before: usize, children: usize, most: usize) -> Option<usize> {
    if children < before { return None; }
    grown(before, children - before, most)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_ends_behind_the_last_one_and_within_its_offsets() {
        assert_eq!([grown(3, 0, 9), grown(3, 6, 9), grown(3, 7, 9), grown(usize::MAX, 1, usize::MAX)], [Some(3), Some(9), None, None]);
        assert_eq!([reached(3, 3, 9), reached(3, 9, 9), reached(3, 10, 9), reached(3, 2, 9)], [Some(3), Some(9), None, None]);
    }
}
