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

/// Absent columns have no observations.
/// Union and run layouts encode presence in their children.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!absent && !encoded),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.retypeColumn
pub(crate) fn retype_column(absent: bool, encoded: bool) -> bool {
    !(absent || encoded)
}

/// A field with no metadata requires no conversion.
/// A failed conversion is a mismatch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (roundtrip is None || roundtrip == Some(true)),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.preservesMetadata
pub(crate) fn preserves_metadata(roundtrip: Option<bool>) -> bool {
    match roundtrip {
        None => true,
        Some(equal) => equal,
    }
}

/// A dense union can be retained as it stands only after checking each leg's execution type.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LegReview {
    Refuse,
    Normalize,
    CheckExecution,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> !compatible,
    out is Normalize <==> compatible && normalize,
    out is CheckExecution <==> compatible && !normalize,
))]
pub(crate) fn review_leg(compatible: bool, normalize: bool) -> LegReview {
    if !compatible { return LegReview::Refuse; }
    if normalize { LegReview::Normalize } else { LegReview::CheckExecution }
}

/// How to obtain nullability when a normalized array replaces a document child.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FieldAction {
    NewNull,
    Declared,
    Inspect,
}

/// A union target stores nulls in its legs. A previously nullable field remains nullable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (changed && !target_union && !declared),
))]
// lean-link: column_cell = RTDB.Read.ValueColumns.inspectNulls
pub(crate) fn inspect_nulls(changed: bool, target_union: bool, declared: bool) -> bool {
    if declared || target_union { return false; }
    changed
}

/// Replacing a different type by Null discards its metadata even if already nullable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NewNull <==> changed && target_null,
    out is Inspect <==> changed && !target_null && !target_union && !declared,
    out is Declared <==> !changed || (!target_null && (declared || target_union)),
))]
pub(crate) fn field_action(changed: bool, target_null: bool, target_union: bool, declared: bool) -> FieldAction {
    if changed && target_null { return FieldAction::NewNull; }
    if inspect_nulls(changed, target_union, declared) { FieldAction::Inspect } else { FieldAction::Declared }
}

/// Only an unmasked array from a union can need its source legs decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> masked,
    out == Some(false) <==> !masked && !source_union,
    out is None <==> !masked && source_union,
))]
pub(crate) fn mask_evidence(masked: bool, source_union: bool) -> Option<bool> {
    if !masked && source_union { None } else { Some(masked) }
}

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
    fn normalization_never_repairs_a_metadata_mismatch() {
        assert!(preserves_metadata(None));
        assert!(preserves_metadata(Some(true)));
        assert!(!preserves_metadata(Some(false)));
        assert_eq!(review_leg(false, true), LegReview::Refuse);
        assert_eq!(review_leg(false, false), LegReview::Refuse);
        assert_eq!(review_leg(true, true), LegReview::Normalize);
        assert_eq!(review_leg(true, false), LegReview::CheckExecution);
    }

    #[test]
    fn a_collapsed_union_can_supply_nulls_without_an_array_mask() {
        assert_eq!(field_action(true, true, false, true), FieldAction::NewNull);
        assert_eq!(field_action(false, true, false, false), FieldAction::Declared);
        assert_eq!(field_action(true, false, true, false), FieldAction::Declared);
        assert_eq!(field_action(true, false, false, true), FieldAction::Declared);
        assert_eq!(field_action(true, false, false, false), FieldAction::Inspect);
        assert_eq!(mask_evidence(false, true), None);
        assert_eq!(mask_evidence(false, false), Some(false));
        assert_eq!(mask_evidence(true, true), Some(true));
        assert_eq!(mask_evidence(true, false), Some(true));
    }

    #[test]
    fn only_visible_children_determine_the_stored_type() {
        assert!(retype_column(false, false));
        assert!(!retype_column(true, false));
        assert!(!retype_column(false, true));
        assert_eq!(visible_presence(2, 2, 2), Presence::Unseen);
        assert_eq!(visible_presence(4, 4, 2), Presence::Null);
        assert_eq!(visible_presence(4, 2, 2), Presence::Filled);
        assert_eq!(visible_presence(4, 3, 2), Presence::Nullable);
        assert_eq!(visible_presence(usize::MAX, usize::MAX - 1, usize::MAX - 1), Presence::Filled);
    }
}
