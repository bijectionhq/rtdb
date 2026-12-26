//! Consequences of composing the shipped step contracts.

use vstd::prelude::*;

verus! {



proof fn nested_pairs_preserve_left_to_right_order<T>(a: T, b: T, c: T)
    ensures
        syntax_walk_step::pair(a, b) + seq![c] == seq![a] + syntax_walk_step::pair(b, c),
{
    assert(syntax_walk_step::pair(a, b) + seq![c] =~= seq![a] + syntax_walk_step::pair(b, c));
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
