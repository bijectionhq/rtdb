//! How many rows one frame may take, so that the ends of every run-end column in it can still count them.
//! `verification/verus/run_limit` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::column_type::{ColumnKind, ColumnTree, EndWidth};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The largest end that a run can state. No batch is longer than a `usize` counts.
pub open spec fn largest(width: EndWidth) -> usize {
    match width { EndWidth::Int16 => 0x7fff, EndWidth::Int32 => 0x7fff_ffff, EndWidth::Int64 => usize::MAX }
}

/// Whether a column of `rows` rows can state the end of each of its runs, and of the runs below it that go row for row with
/// it. The items of a list are counted by the list.
#[verifier::opaque]
pub open spec fn counts(column: ColumnTree<'_>, rows: usize) -> bool
    decreases column,
{
    match column.kind {
        ColumnKind::RunEnds(width) => rows <= largest(width) && (column.children.len() == 2 ==> counts(column.children[1], rows)),
        ColumnKind::Struct | ColumnKind::Union { .. } =>
            forall|at: int| 0 <= at < column.children.len() ==> counts(#[trigger] column.children[at], rows),
        _ => true,
    }
}

pub open spec fn front_counts(column: ColumnTree<'_>, count: int, rows: usize) -> bool {
    forall|at: int| 0 <= at < count ==> counts(#[trigger] column.children[at], rows)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == largest(width)))]
fn largest_end(width: EndWidth) -> usize {
    match width { EndWidth::Int16 => 0x7fff, EndWidth::Int32 => 0x7fff_ffff, EndWidth::Int64 => usize::MAX }
}

/// The most rows of the column that each run in it can count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|rows: usize| #[trigger] counts(*column, rows) <==> rows <= out,
    decreases *column,
))]
pub fn most_rows(column: &ColumnTree<'_>) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { reveal(counts); }
    match column.kind {
        ColumnKind::RunEnds(width) => {
            let own = largest_end(width);
            if column.children.len() != 2 { return own; }
            let below = most_rows(&column.children[1]);
            let out = if below < own { below } else { own };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|rows: usize| #[trigger] counts(*column, rows) <==> rows <= out by {
                    assert(counts(column.children[1], rows) <==> rows <= below);
                }
            }
            out
        }
        ColumnKind::Struct | ColumnKind::Union { .. } => {
            let mut most = usize::MAX;
            let mut at = 0usize;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= column.children.len(),
                    forall|rows: usize| #[trigger] front_counts(*column, at as int, rows) <==> rows <= most,
                decreases column.children.len() - at,
            ))]
            while at < column.children.len() {
                let below = most_rows(&column.children[at]);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|rows: usize| #[trigger] front_counts(*column, at + 1, rows) <==> rows <= most && rows <= below by {
                        assert(counts(column.children[at as int], rows) <==> rows <= below);
                        if front_counts(*column, at + 1, rows) { assert(front_counts(*column, at as int, rows)); }
                        if rows <= most { assert(front_counts(*column, at as int, rows)); }
                    }
                }
                if below < most { most = below; }
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|rows: usize| #[trigger] counts(*column, rows) <==> rows <= most by {
                    assert(front_counts(*column, column.children.len() as int, rows) <==> rows <= most);
                }
            }
            most
        }
        _ => usize::MAX,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field};

    use super::*;

    #[test]
    fn the_narrowest_ends_that_go_row_for_row_bound_the_frame() {
        let runs = |ends, values| Field::new("runs", DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", ends, false)), Arc::new(Field::new("values", values, true))), true);
        let short = || runs(DataType::Int16, DataType::Utf8);
        let record = |field: Field| Field::new("record", DataType::Struct(vec![field].into()), true);
        let most = |field: Field| most_rows(&ColumnTree::of(&field).unwrap());
        assert_eq!((most(short()), most(record(short())), most(runs(DataType::Int32, record(short()).data_type().clone()))), (32_767, 32_767, 32_767));
        assert_eq!(most(Field::new("list", DataType::List(Arc::new(short())), true)), usize::MAX);
    }
}
