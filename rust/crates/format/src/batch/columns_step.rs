//! Which stored columns a gathered column may take, how each is laid out, and where the values of its cells stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The places of the values of the list at `row`, where each list holds `size`: from the first one to before the last one.
pub open spec fn span(row: int, size: int) -> (int, int) {
    (row * size, row * size + size)
}

/// What the plan of a gathered column reserves: 256 bytes for each document, and its schema.
pub open spec fn planned(documents: int, schema: int) -> int {
    documents * 256 + schema
}

} // verus!

/// The bytes that the plan of a gathered column reserves. None where no address holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == planned(documents as int, schema as int),
        out is None <==> planned(documents as int, schema as int) > usize::MAX,
))]
pub(super) fn plan_bytes(documents: usize, schema: usize) -> Option<usize> {
    if documents > usize::MAX / 256 { return None; }
    let rows = documents * 256;
    if schema > usize::MAX - rows { return None; }
    Some(rows + schema)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (present && plain)))]
pub(super) fn can_gather(present: bool, plain: bool) -> bool {
    present && plain
}

/// Check the backing before Arrow is asked about the validity bit at this row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (row < rows)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.entryPresent
pub(super) fn source_row(row: usize, rows: usize) -> bool {
    row < rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (picks == cells)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.sameExtent
pub(super) fn covers_column(picks: usize, cells: usize) -> bool {
    picks == cells
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nulls == 0)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.noSelection
pub(super) fn complete_keys(nulls: usize) -> bool {
    nulls == 0
}

/// Whether the column can say that a document lacks the field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (nullable || nothing)))]
// lean-link: arrow_validity = RTDB.Read.ValueColumns.allowsAbsent
pub(super) fn takes_absent(nullable: bool, nothing: bool) -> bool {
    nullable || nothing
}

/// Whether the values of a stored column are of the type that is gathered. `alike`: its field states the type of its array.
/// `wants_nothing` and `holds_nothing`: the gathered and the stored type have no value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> alike,
        out && holds_nothing ==> wants_nothing,
        alike && (wants_nothing || !holds_nothing) ==> out,
))]
pub(super) fn source_fits(alike: bool, wants_nothing: bool, holds_nothing: bool) -> bool {
    alike && (wants_nothing || !holds_nothing)
}

/// Whether a stored column is laid out again, and whether the copy has its type in the same layout.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> !same_type || !same_metadata,
        out.1 <==> !out.0 && same_logical,
))]
pub(super) fn source_layout(same_type: bool, same_metadata: bool, same_logical: bool) -> (bool, bool) {
    let relayout = !same_type || !same_metadata;
    (relayout, !relayout && same_logical)
}

/// Where the values of the fixed-size list at `row` start and end. None for a negative size, and where no address holds the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(places) ==> size >= 0 && (places.0 as int, places.1 as int) == span(row as int, size as int),
        out is None ==> size < 0 || span(row as int, size as int).1 > usize::MAX,
))]
pub(super) fn fixed_span(row: usize, size: i32) -> Option<(usize, usize)> {
    if size < 0 { return None; }
    let width = size as usize;
    match row.checked_mul(width) {
        Some(start) => if width > usize::MAX - start { None } else { Some((start, start + width)) },
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn lending_requires_the_entire_selection_and_complete_map_keys() {
        assert!(covers_column(0, 0));
        assert!(!source_row(0, 0));
        assert!(source_row(usize::MAX - 1, usize::MAX));
        assert!(!source_row(usize::MAX, usize::MAX));
        assert!(!covers_column(2, 3));
        assert!(!covers_column(3, 2));
        assert!(complete_keys(0));
        assert!(!complete_keys(1));
        assert!(takes_absent(true, false));
        assert!(takes_absent(false, true));
        assert!(!takes_absent(false, false));
    }

    #[test]
    fn a_plan_and_a_span_past_every_address_are_refused() {
        assert_eq!(plan_bytes(2, 7), Some(519));
        assert_eq!(plan_bytes(usize::MAX / 256, 255), Some(usize::MAX));
        assert_eq!(plan_bytes(usize::MAX / 256, 256), None);
        assert_eq!(fixed_span(3, 2), Some((6, 8)));
        assert_eq!(fixed_span(0, -1), None);
        assert_eq!(fixed_span(usize::MAX, 1), None);
    }

    #[test]
    fn a_column_laid_out_again_never_keeps_its_own_type() {
        assert_eq!(source_layout(true, true, true), (false, true));
        assert_eq!(source_layout(true, false, true), (true, false));
        assert!(source_fits(true, true, true) && !source_fits(true, false, true));
    }
}
