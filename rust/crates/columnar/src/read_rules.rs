//! What the check of a stored or sent cell asks before the cell is read. `verification/verus/read_rules` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the cells of a column are checked.
pub enum Reading {
    /// The Arrow layout alone says that every cell reads.
    Plain,
    /// Each cell is walked along its physical field.
    Physical,
    /// Each cell is walked along its logical type, because a leg's name gives its child another type than its field.
    Logical,
}

/// How a column is checked, where its legs may be `renamed`, its cells may be `unsure` or may hold `periods`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Plain <==> !renamed && !unsure && !periods,
    out is Logical <==> renamed,
))]
pub fn reading(renamed: bool, unsure: bool, periods: bool) -> Reading {
    if renamed { return Reading::Logical; }
    if unsure || periods { Reading::Physical } else { Reading::Plain }
}

/// Whether a cell is of the type that has no values. A column of nulls that may hold none is that type, except as the field of
/// a struct, where it stands for a field that no row has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (null && !nullable && !under_struct)))]
pub fn is_bottom(null: bool, nullable: bool, under_struct: bool) -> bool { null && !nullable && !under_struct }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (width == 16)))]
pub fn iid_width(width: i32) -> bool { width == 16 }

/// Every physical IID, including a run value, supplies sixteen bytes and is present.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (width == 16 && nulls == 0)))]
pub fn iid_values(width: i32, nulls: usize) -> bool {
    iid_width(width) && nulls == 0
}

/// What a sequence is read as.
pub enum Shape {
    Entries,
    Bounds,
}

/// Whether `count` items read as a sequence of this shape, where `stamps` says that each is a timestamp and `entries` that each
/// is an entry of a map.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match shape {
        Shape::Entries => entries,
        Shape::Bounds => count == 2 && stamps,
    },
))]
pub fn reads_as(shape: Shape, count: usize, stamps: bool, entries: bool) -> bool {
    match shape {
        Shape::Entries => entries,
        Shape::Bounds => count == 2 && stamps,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn iid_values_keep_their_full_width_and_reject_nulls() {
        assert!(iid_width(16));
        assert!(!iid_width(15));
        assert!(!iid_width(17));
        assert!(iid_values(16, 0));
        assert!(!iid_values(16, 1));
        assert!(!iid_values(15, 0));
        assert!(!iid_values(17, 0));
    }

    #[test]
    fn a_column_goes_unchecked_only_where_no_cell_can_fail() {
        assert!(matches!(reading(false, false, false), Reading::Plain));
        assert!(matches!(reading(false, false, true), Reading::Physical));
        assert!(matches!(reading(false, true, false), Reading::Physical));
        assert!(matches!(reading(true, true, true), Reading::Logical));
        assert!(is_bottom(true, false, false) && !is_bottom(true, false, true) && !is_bottom(true, true, false));
        assert!(reads_as(Shape::Bounds, 2, true, false) && !reads_as(Shape::Bounds, 0, true, false) && !reads_as(Shape::Bounds, 2, false, false));
        assert!(reads_as(Shape::Entries, 0, true, true) && !reads_as(Shape::Entries, 1, true, false));
    }
}
