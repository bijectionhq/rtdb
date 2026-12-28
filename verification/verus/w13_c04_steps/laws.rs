//! Composition laws for column bounds and nullable storage.

use crate::float_vector_step;
use crate::interleave_step;
use crate::kernel_step;
use crate::physical_step;
use crate::read_check_step;
use crate::shape_step;
use vstd::prelude::*;

verus! {

proof fn held_prefix(row: usize, short: usize, long: usize)
    requires short <= long, kernel_step::held(row as int, short),
    ensures kernel_step::held(row as int, long),
{}

proof fn absent_field_widens(present: usize, rows: usize, nullable: bool)
    requires present < rows,
    ensures shape_step::widen(nullable, shape_step::optional(present, rows)),
{}

proof fn gap_fits_source(start: usize, end: usize, length: usize)
    requires interleave_step::fits(end, length), start <= end,
    ensures start + interleave_step::gap(start, end) <= length,
{}

proof fn routed_null_is_writable(null_type: bool, nullable: bool)
    requires float_vector_step::null_target(null_type, nullable),
    ensures float_vector_step::allows_missing(false, true, nullable),
        float_vector_step::allows_missing(true, false, false),
{}

proof fn bottom_never_present(null_type: bool, nullable: bool, valid: bool)
    requires read_check_step::bottom(null_type, nullable),
    ensures !read_check_step::visible(null_type, valid),
{}

proof fn event_padding_excludes_empty_only(event: bool, bottom: bool, dense: bool, target_bottom: bool)
    requires physical_step::undefined(event, bottom, dense),
    ensures !physical_step::empty_only(bottom, target_bottom, event),
{}

proof fn held_in_slice(row: usize, end: usize, length: usize)
    requires kernel_step::held(row as int, end), interleave_step::fits(end, length),
    ensures kernel_step::held(row as int, length),
{}

proof fn missing_document_null_is_writable(present: usize, rows: usize, nullable: bool)
    requires shape_step::optional(present, rows),
    ensures float_vector_step::allows_missing(false, true,
        shape_step::widen(nullable, shape_step::optional(present, rows))),
{}

proof fn undefined_event_has_no_readable_cell(null_type: bool, nullable: bool, valid: bool, dense: bool)
    requires physical_step::undefined(true, read_check_step::bottom(null_type, nullable), dense),
    ensures !read_check_step::visible(null_type, valid),
        !float_vector_step::null_target(null_type, nullable),
{}

/// Strictly ordered positions name no row twice.
proof fn ordered_positions_are_distinct(rows: Seq<(usize, usize)>, i: int, j: int)
    requires
        0 <= i < j < rows.len(),
        forall|a: int, b: int| 0 <= a < b < rows.len() ==> kernel_step::before(#[trigger] rows[a], #[trigger] rows[b]),
    ensures rows[i] != rows[j],
{
    assert(kernel_step::before(rows[i], rows[j]));
}

/// Two sorted neighbours that are not strictly ordered are one position.
proof fn an_unordered_pair_repeats_a_position(left: (usize, usize), right: (usize, usize))
    requires !kernel_step::before(left, right), !kernel_step::before(right, left),
    ensures left == right,
{
    assert(left == (left.0, left.1) && right == (right.0, right.1));
}

}
