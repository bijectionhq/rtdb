//! What the steps of the six production callers give together.

use crate::{candidate, equality_step, footprint_step, reply_step, selection::Head, scope_filter_step};
use vstd::prelude::*;

verus! {

/// A validated or fence-only answer must name the requested database twice, in the envelope and in the cut.
fn unsigned_claim_names_the_callers_database(
    envelope: &[u8], cut: &[u8; 16], expected: &[u8; 16], evidence: bool,
) {
    let header = reply_step::unsigned_header(envelope, expected, evidence);
    let bound = reply_step::same_database(cut.as_slice(), expected);
    assert(header is Bare && bound <==> envelope@ == expected@ && cut@ == expected@ && !evidence);
    assert(header is Bare && bound ==> envelope@ == cut@);
}

/// Equal positions from distinct ranges still advance their own sources.
fn a_seat_is_read_back<'a>(suffix: &'a [u8], place: &'a [u8], range: usize, other: usize) {
    let first = candidate::head_seat(suffix, place, range);
    let second = candidate::head_seat(suffix, place, other);
    let at = candidate::position_of(Some(first));
    let tied = candidate::position_of(Some(second));
    let source = candidate::range_of(Some(first));
    let peer = candidate::range_of(Some(second));
    assert(at == Some((suffix, place)) && tied == at);
    assert(source == Some(range) && peer == Some(other));
    assert((source == peer) == (range == other));
}

fn a_candidate_and_its_source_exist_together(head: Option<Head<'_>>) {
    let position = candidate::position_of(head);
    let range = candidate::range_of(head);
    assert((position is Some) == (head is Some));
    assert((range is Some) == (position is Some));
}

fn an_ended_range_offers_no_candidate(prefix: usize, key: &[u8]) {
    let ended = candidate::offered(None, prefix);
    let exact = candidate::offered(Some(key), key.len());
    assert(ended == Ok(None));
    assert(exact is Ok);
    if let Ok(offered) = exact {
        assert(offered is Some);
        if let Some(suffix) = offered { assert(suffix@.len() == 0); }
    }
}

/// An unsigned erased answer can carry neither half of a signed frame nor ancillary commit evidence.
fn an_unsigned_answer_lost_nothing<S, F>(
    position: u64, seal: Option<S>, frame: Option<F>, committed: bool, timed: bool,
) -> (out: reply_step::ErasedForm<S, F>)
    ensures
        out is Unsigned <==> (position > 0 && seal is None && frame is None && !committed && !timed),
        out is Malformed <==> (position == 0 || (
            (seal is None || frame is None) && (seal is Some || frame is Some || committed || timed)
        )),
        out matches reply_step::ErasedForm::Open(s, f) ==> seal == Some(s) && frame == Some(f),
{
    reply_step::erased_form(position, seal, frame, committed, timed)
}

/// A claim of no append can never turn an uncertain refusal into a definite one.
fn a_settled_refusal_does_not_speak_of_appends(
    recorded: bool, reason: bool, effect: i32, nothing: bool,
) -> (out: reply_step::Refusal)
    ensures
        out is NotApplied <==> (!recorded && reason && effect == 1 && !nothing),
        out is NothingAppended <==> (!recorded && reason && effect == 2 && nothing),
        out is MayHaveApplied <==> (!recorded && reason && effect == 2 && !nothing),
        nothing && effect == 1 ==> out is Malformed,
{
    reply_step::unrecorded_refusal(recorded, reason, effect, nothing)
}

/// A cut that misses no floor misses none that is lower, and neither does a later cut.
proof fn a_held_floor_stays_held<F>(position: u64, later: u64, least: u64, lower: u64, at: F)
    requires
        scope_filter_step::missed(position, Some((least, at))) is None,
        position <= later,
        lower <= least,
    ensures
        scope_filter_step::missed(later, Some((least, at))) is None,
        scope_filter_step::missed(position, Some((lower, at))) is None,
{
}

fn a_dropped_row_requires_a_builtin_to_reach_the_image_check(builtin: Option<u64>, column: Option<u64>, cells: u64) {
    let rule = scope_filter_step::row_rule(builtin, Some((true, column)));
    let image = scope_filter_step::image_candidate(rule, Some(cells));
    assert(image is Some <==> builtin is Some);
    assert(image matches Some((original, label)) ==> original == cells && label == builtin);
}

/// A scoped image that reaches the label lookup carries the original cells and the declaring column.
fn scoped_image_keeps_its_cells_and_column<V, C>(rule: scope_filter_step::RowRule<V>, put: Option<C>) {
    if let Some((cells, column)) = scope_filter_step::image_candidate(rule, put) {
        let hidden = scope_filter_step::hides_unlabelled(column.is_some(), true);
        assert(put == Some(cells));
        assert(!hidden ==> (rule matches scope_filter_step::RowRule::Governed(label) && column == Some(label)));
    }
}

/// A dropped declaration shows no image, whatever label column it named.
proof fn a_dropped_table_shows_no_image<V>(label: Option<V>)
    ensures scope_filter_step::image_label(scope_filter_step::rule(None, Some((true, label)))) is None,
{
}

/// The label that judges an event is the one that judges the image of its row, where an image is shown at all.
proof fn events_and_images_have_one_label<V>(builtin: Option<V>, definition: Option<(bool, Option<V>)>)
    ensures ({
        let rule = scope_filter_step::rule(builtin, definition);
        scope_filter_step::image_label(rule) is Some
            ==> scope_filter_step::image_label(rule) == Some(scope_filter_step::label_of(rule))
    }),
{
}

/// A sum that does not fit has the read evaluated again, also where a later one fits.
proof fn a_lost_sum_is_never_forgotten(met: bool, drifted: bool, so_far: bool, later: Option<i128>)
    ensures
        footprint_step::stale(met, drifted, footprint_step::all_fit(footprint_step::all_fit(so_far, None), later)),
{
}



/// Even a known equivalence class cannot discharge a nullable column's self-comparison.
fn implied_columns_are_distinct(same: bool, a: Option<usize>, b: Option<usize>) -> (out: bool)
    ensures out <==> !same && a is Some && a == b,
{
    equality_step::implies(same, equality_step::same_class(a, b))
}

/// Classes are an equivalence between the columns that have one.
proof fn classes_are_an_equivalence(a: Option<usize>, b: Option<usize>, c: Option<usize>)
    requires equality_step::shares(a, b), equality_step::shares(b, c),
    ensures equality_step::shares(b, a), equality_step::shares(a, c), equality_step::shares(a, a),
{
}

/// Both sides of an equation are positions that the schema gave.
proof fn an_equation_names_both_columns(one: Option<usize>, other: Option<usize>)
    ensures
        equality_step::joined(one, other) matches Some(pair) ==> one == Some(pair.0) && other == Some(pair.1),
        equality_step::joined(one, other) is None <==> one is None || other is None,
{
}

}
