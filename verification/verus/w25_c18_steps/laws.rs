//! Consequences of combining the decisions used by the six callers.

use crate::{listed_deadlines_step, lost_mark_step, replaced_members_step, root_size_step, root_sizes_step};
use vstd::prelude::*;

verus! {

/// The rejection check and both possible drop orders use the same pair of handle identifiers.
fn a_free_handle_survives_the_other_release(live: u64, candidate: u64) {
    let free = replaced_members_step::keep_binding(live, candidate);
    let survives = replaced_members_step::keep_binding(candidate, live);
    let after_drop = replaced_members_step::keep_binding(candidate, candidate);
    assert(free == survives && !after_drop);
    let next = replaced_members_step::next_binding(candidate);
    let past_collision = replaced_members_step::keep_binding(live, next);
    assert(!free ==> past_collision);
    assert(candidate == u64::MAX ==> next == 0);
}

proof fn an_armed_slot_is_seen_no_later_than_a_fired_slot(time: i64)
    ensures listed_deadlines_step::seen(None) <= listed_deadlines_step::seen(Some(time)),
{
}

proof fn silence_stops_even_a_followed_read(known: Option<bool>)
    requires listed_deadlines_step::followed(known),
    ensures known == Some(true) && !listed_deadlines_step::can_read(0),
{
}

proof fn suppressing_a_repeat_does_not_hide_silence(undecided: bool, repeated: bool, erase: u64)
    requires lost_mark_step::suppressed(undecided, repeated),
    ensures lost_mark_step::visible(undecided, Some(erase)) == Some(erase),
{
}

proof fn different_databases_never_share_an_asker(cell: bool, domain: bool, pool: bool, a: u128, b: u128)
    requires a != b,
    ensures !replaced_members_step::can_ask_spec(cell, domain, pool, a, b),
{
}

proof fn both_handle_counters_wrap_without_reusing_the_current_id(id: u64)
    ensures
        replaced_members_step::successor(id) == root_sizes_step::advanced(id),
        root_sizes_step::advanced(id) != id,
{
}

proof fn two_open_roots_contribute_in_either_order(a: usize, b: usize)
    ensures root_sizes_step::peak(a, b) == root_sizes_step::peak(b, a),
{
}

proof fn a_saturated_gauge_cannot_grow(sample: usize)
    ensures root_sizes_step::peak(usize::MAX, sample) == usize::MAX,
{
}

proof fn the_total_covers_the_larger_part(a: usize, b: usize)
    ensures root_size_step::total(a, b) >= root_sizes_step::peak(a, b),
{
}

proof fn a_large_part_implies_a_memory_notice_without_room(a: usize, b: usize, threshold: usize)
    requires root_size_step::large(root_sizes_step::peak(a, b), threshold),
    ensures root_size_step::shortage(false, root_size_step::total(a, b), threshold),
{
    the_total_covers_the_larger_part(a, b);
}

}
