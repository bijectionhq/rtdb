//! What the cells of a column say about its type.
//!
//! A page of puts stores a column by its own cells: the null type where it holds only nulls, and nullable only where it holds
//! one. What the query declared for the column, the columns beside it and the way that the page takes have no part in it.
//! `documents::stored_page` asks this for each column, and for the items of its lists and the fields of its records.
//! An upload asks it for its columns.
//! `verification/verus/column_presence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Presence {
    /// There is no cell, as in lists that are all empty.
    Unseen,
    /// Every cell is null.
    Null,
    /// No cell is null.
    Filled,
    /// Some cells are null and some are not.
    Nullable,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What `cells` say. A cell that is null is `true`.
pub(crate) open spec fn told_by(cells: Seq<bool>) -> Presence {
    if cells.len() == 0 {
        Presence::Unseen
    } else if !cells.contains(false) {
        Presence::Null
    } else if !cells.contains(true) {
        Presence::Filled
    } else {
        Presence::Nullable
    }
}

#[verifier::opaque]
pub(crate) open spec fn nulls_in(cells: Seq<bool>) -> nat
    decreases cells.len(),
{
    if cells.len() == 0 { 0 } else { nulls_in(cells.drop_last()) + if cells.last() { 1nat } else { 0nat } }
}

/// `rows` and `nulls` count `cells`.
pub(crate) open spec fn counted(cells: Seq<bool>, rows: usize, nulls: usize) -> bool {
    cells.len() == rows && nulls_in(cells) == nulls
}

pub(crate) proof fn a_count_tells_the_cells(cells: Seq<bool>)
    ensures
        nulls_in(cells) <= cells.len(),
        nulls_in(cells) == 0 <==> !cells.contains(true),
        nulls_in(cells) == cells.len() <==> !cells.contains(false),
    decreases cells.len(),
{
    reveal(nulls_in);
    if cells.len() > 0 {
        let rest = cells.drop_last();
        a_count_tells_the_cells(rest);
        assert(cells =~= rest.push(cells.last()));
        assert(cells[cells.len() - 1] == cells.last());
        assert forall|mark: bool| #[trigger] cells.contains(mark) <==> rest.contains(mark) || cells.last() == mark by {
            if rest.contains(mark) {
                let at = choose|at: int| 0 <= at < rest.len() && rest[at] == mark;
                assert(cells[at] == mark);
            }
            if cells.contains(mark) && cells.last() != mark {
                let at = choose|at: int| 0 <= at < cells.len() && cells[at] == mark;
                assert(rest[at] == mark);
            }
        }
    }
}

}

/// What the cells of a column of `rows` rows say, of which `nulls` are null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unseen <==> rows == 0,
        out is Null <==> rows > 0 && nulls == rows,
        out is Filled <==> rows > 0 && nulls == 0,
        out is Nullable <==> rows > 0 && nulls > 0 && nulls != rows,
        forall|cells: Seq<bool>| #[trigger] counted(cells, rows, nulls) ==> out == told_by(cells),
))]
pub(crate) fn presence(rows: usize, nulls: usize) -> Presence {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|cells: Seq<bool>| #[trigger] counted(cells, rows, nulls) implies
            nulls <= rows && (nulls == 0 <==> !cells.contains(true)) && (nulls == rows <==> !cells.contains(false)) by {
            a_count_tells_the_cells(cells);
        }
    }
    if rows == 0 {
        Presence::Unseen
    } else if nulls == rows {
        Presence::Null
    } else if nulls == 0 {
        Presence::Filled
    } else {
        Presence::Nullable
    }
}

/// The combined null mask already contains every slot hidden by the parent.
/// Subtract those slots from both totals so only visible cells contribute to the child's type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unseen <==> rows <= hidden,
        out is Null <==> rows > hidden && combined == rows,
        out is Filled <==> rows > hidden && combined <= hidden,
        out is Nullable <==> rows > hidden && combined > hidden && combined != rows,
))]
pub(crate) fn visible_presence(rows: usize, combined: usize, hidden: usize) -> Presence {
    presence(rows.saturating_sub(hidden), combined.saturating_sub(hidden))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_visible_children_determine_the_stored_type() {
        assert_eq!(visible_presence(2, 2, 2), Presence::Unseen);
        assert_eq!(visible_presence(4, 4, 2), Presence::Null);
        assert_eq!(visible_presence(4, 2, 2), Presence::Filled);
        assert_eq!(visible_presence(4, 3, 2), Presence::Nullable);
        assert_eq!(visible_presence(usize::MAX, usize::MAX - 1, usize::MAX - 1), Presence::Filled);
    }
}
