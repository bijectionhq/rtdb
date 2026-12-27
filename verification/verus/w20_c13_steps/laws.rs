//! Composition of the production decisions at their boundary cases.

use crate::{cold_tier_step, ended_copies_step, node_step, request_body_step, slice_step};
use vstd::prelude::*;

verus! {

proof fn a_child_range_stays_within_its_parent(a: usize, b: usize, c: usize, len: usize, depth: usize)
    requires slice_step::valid(a, c, len, depth), a <= b <= c,
    ensures
        slice_step::valid(a, b, len, depth),
        slice_step::valid(b, c, len, depth),
        slice_step::size((b - a) + (c - b)) == Some((c - a) as usize),
{
}

proof fn a_nonempty_reused_run_starts_at_zero(start: usize, end: usize, last: usize)
    requires slice_step::reusable(start, end, Some(last)),
    ensures start == 0, last == end,
{
}

proof fn an_unscoped_expiry_search_stops_at_its_first_hit()
    ensures
        ended_copies_step::keep_searching(false, false),
        !ended_copies_step::keep_searching(false, true),
        ended_copies_step::keep_searching(true, true),
{
}

proof fn inherited_memory_still_fits_a_page(execution: usize, layout: usize)
    requires node_step::fits_page(execution, layout),
    ensures node_step::fits_page(node_step::selected(None, execution as u64) as usize, layout),
{
}

proof fn a_stateless_reader_needs_flight(enabled: bool)
    ensures node_step::reader_ready(true, enabled) == enabled,
{
}

proof fn an_empty_message_finishes_at_its_prefix(prefix: usize)
    requires prefix > 0,
    ensures
        request_body_step::complete(request_body_step::charged(0, prefix) as usize, prefix, 0),
        !request_body_step::waiting(0, true),
        request_body_step::waiting(0, false),
{
}

proof fn a_whole_quantum_renews_the_timer(from: usize, quantum: usize)
    requires from + quantum <= usize::MAX,
    ensures request_body_step::progress(request_body_step::charged(from, quantum) as usize, from, quantum),
{
}

proof fn only_aged_dated_runs_above_level_zero_promote(level: u32, dated: bool, aged: bool)
    ensures cold_tier_step::promote(cold_tier_step::historical(level, dated), level, aged)
        == (level > 0 && dated && aged),
{
}

proof fn an_index_overrides_archive_sizing(accelerated: bool, staged: bool)
    requires accelerated || staged,
    ensures !cold_tier_step::archive(accelerated, staged, true),
{
}

}
