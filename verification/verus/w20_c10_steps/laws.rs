//! Composition properties of the production decisions.

use crate::{control_step, decimals_step, fuse_step, measure_step, passthrough_step, record_spans_step as spans};
use vstd::prelude::*;

verus! {

/// A clear bit rules out the all-valid exception when the borrowed tail differs.
fn a_missing_row_prevents_tail_reuse(nulls: usize, rows: usize, ones: usize)
    requires nulls > 0, ones < rows,
{
    let inspect = spans::inspect_tail(nulls, rows);
    let lent = spans::exact_tail(Some(ones), rows);
    assert(inspect && !lent);
}

/// The offset of the terminal word is the size of all earlier words.
fn offsets_leave_one_terminal_word(rows: usize, width: usize) {
    if let Some((count, bytes)) = spans::offset_storage(rows, width) {
        proof {
            assert(count * width == rows * width + width) by (nonlinear_arith)
                requires count == rows + 1;
            assert(rows * width <= bytes);
        }
        match spans::fixed_span(rows, 1, width) {
            Some((start, length)) => assert(start + length == bytes && length == width),
            None => assert(false),
        }
    }
}

/// A Boolean column needs room for two independent bitmaps, including both partial final bytes.
fn packed_column_keeps_both_bitmaps(sources: usize, rows: usize) {
    let bitmap = spans::bitmap_bytes(rows);
    match spans::column_allocation(sources, rows, true) {
        Some(total) => assert(total == 4096 + 512 * sources + 2 * bitmap),
        None => assert(4096 + 512 * sources + 2 * bitmap > usize::MAX),
    }
}

fn boolean_scratch_pays_for_every_row(rows: usize, alignment: spans::Alignment)
    -> (out: (usize, Option<usize>))
    ensures
        rows <= 8 * out.0 < rows + 8,
        out.1 is Some,
        out.1 matches Some(end) ==> out.0 <= end < out.0 + 64 && end % 8 == 0
            && end == spans::boundary(out.0, alignment),
{
    let bytes = spans::value_scratch(true, rows);
    assert(bytes + 63 <= usize::MAX);
    assert(spans::boundary(bytes, alignment) <= bytes + 63);
    (bytes, spans::padded(bytes, alignment))
}

proof fn a_retry_after_the_initial_attempt_waits(ms: u64)
    ensures
        passthrough_step::needs_delay_rule(passthrough_step::next_ceiling_rule(ms)),
        2 <= passthrough_step::next_ceiling_rule(ms) <= 64,
{
}

proof fn annotated_coefficients_always_keep_their_width(p: u8, scale: i8, least: u8, digits: u8, width: i32)
    ensures decimals_step::binary_width_rule(
        decimals_step::precision_fits_rule(p, least, digits),
        decimals_step::scale_fits_rule(p, scale), true, width,
    ) == Some(width),
{
}

proof fn sign_extension_does_not_change_the_value(last: Option<u8>)
    ensures !decimals_step::discards_value_rule(
        decimals_step::extension_rule(last), decimals_step::extension_rule(last),
    ),
{
}

proof fn zero_weight_cannot_enable_a_window(ranked: bool)
    ensures
        !fuse_step::contributes_rule(true, ranked),
        fuse_step::weight_state_rule(false, true, false, false) == Some(false),
{
}

proof fn adding_terms_preserves_a_score(terms: usize, more: usize)
    requires fuse_step::has_score_rule(terms), more >= terms,
    ensures fuse_step::has_score_rule(more),
{
}

proof fn a_ring_step_can_be_reversed(i: usize, count: usize)
    requires i < count,
    ensures
        measure_step::previous_rule(measure_step::following_rule(i, count), count) == i,
        measure_step::following_rule(measure_step::previous_rule(i, count), count) == i,
{
}

proof fn a_seen_seam_still_requires_boundary_reduction(west: bool, east: bool)
    ensures measure_step::use_boundary_rule(false, false,
        measure_step::seam_state_rule(true, true, west, east).0,
        measure_step::seam_state_rule(true, true, west, east).1),
{
}

proof fn a_transaction_setting_needs_a_read(snapshot: bool, clock: bool, timezone: bool)
    requires snapshot || clock || timezone,
    ensures control_step::needs_read_rule(false, control_step::transaction_setting_rule(snapshot, clock, timezone)),
{
}

proof fn parameter_order_does_not_affect_the_bound(bound: usize, a: usize, b: usize)
    ensures control_step::parameter_bound_rule(control_step::parameter_bound_rule(bound, a), b)
        == control_step::parameter_bound_rule(control_step::parameter_bound_rule(bound, b), a),
{
}

}
