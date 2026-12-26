//! Consequences of composing the shipped step contracts.

use crate::{record_spans_step as spans, series_step, storage_step, syntax_walk_step, trace_step};
use crate::{member_end_step::{HeldMember, ending}, roster_step::stays, standing::names_instance};
use vstd::prelude::*;

verus! {

fn eight_more_rows_cost_one_byte(rows: usize, boolean: bool)
    requires rows as int + 8 <= usize::MAX,
{
    let now = spans::bitmap_bytes(rows);
    let next = spans::bitmap_bytes(rows + 8);
    let scratch = spans::value_scratch(boolean, rows);
    assert(next == now + 1);
    assert(scratch == if boolean { now } else { 0usize });
}

fn each_alignment_is_a_whole_number_of_bitmap_bytes(bytes: usize, requested: usize) {
    if let Some(alignment) = spans::valid_alignment(requested) {
        let width = spans::width(alignment);
        let gap = spans::padding(bytes, alignment);
        assert(width == requested && gap < requested);
        assert((bytes as int + gap as int) % 8 == 0);
    }
}

proof fn nested_pairs_preserve_left_to_right_order<T>(a: T, b: T, c: T)
    ensures
        syntax_walk_step::pair(a, b) + seq![c] == seq![a] + syntax_walk_step::pair(b, c),
{
    assert(syntax_walk_step::pair(a, b) + seq![c] =~= seq![a] + syntax_walk_step::pair(b, c));
}

/// Only the exact node and instance can retain earlier evidence. No live lease can acquire it.
fn a_live_instance_cannot_name_another(
    same_node: bool, held: u128, stated: u128, ended: bool, expires_at_millis: i64, now: i64,
) {
    let live = stays(expires_at_millis, now);
    let named_instance = names_instance(same_node, held, stated);
    let out = ending(Some(HeldMember { named_instance, ended, expires_at_millis }), now);
    assert(live ==> !(out is Write));
    assert((!same_node || held != stated) ==> out is Refuse);
    assert(out is Keep <==> (same_node && held == stated && ended));
}

proof fn two_pulls_open_once()
    ensures trace_step::opening(false).1, !trace_step::opening(trace_step::opening(false).0).1,
{
}

proof fn a_funded_cursor_covers_the_name(name: usize)
    requires trace_step::reserved(name) <= usize::MAX,
    ensures trace_step::capped(name, 1024) + 1024 == trace_step::reserved(name),
{
}

proof fn a_disputed_range_survives_a_point_mask(first: i64, last: i64)
    requires first < last,
    ensures series_step::relevant_span(true, false) && series_step::depends_on(first, last, true),
{
}

proof fn an_unreadable_sweep_never_silences_a_loss<E>(position: u64, error: E)
    ensures storage_step::report_at(position, storage_step::confirmed(Err(error))) == Some(position),
{
}

}
