//! Consequences of composing the decisions made by the production callers.

use crate::{arrow_kernel_step, compiled_step, group_counts_step, key_watch_step, list_step, number_sum_step};
use vstd::prelude::*;

verus! {

proof fn comparable_inputs_agree_on_emptiness(schema: bool, left: usize, right: usize)
    requires compiled_step::comparable(schema, left, right),
    ensures compiled_step::nonempty(left) == compiled_step::nonempty(right),
{
}

proof fn the_first_double_obeys_the_first_decimal_rule(delta: i64, scale: u8, limit: u8)
    requires number_sum_step::permitted(scale, limit),
    ensures number_sum_step::double_admitted(0, delta)
        == (number_sum_step::permitted(scale, limit) && number_sum_step::starts(delta)),
{
}

proof fn a_withdrawal_needs_split_storage(held: u64, delta: i64)
    requires delta < 0, number_sum_step::double_admitted(held, delta),
    ensures held > 0,
{
}

proof fn a_roll_ends_the_failure(epoch: u64, segment: u128, next: u128)
    requires segment != next,
    ensures !key_watch_step::same_writer(epoch, segment, epoch, next),
{
}

proof fn expired_activity_leaves_only_moves(moves: usize, age: u128, window: u128)
    requires age >= window,
    ensures key_watch_step::remembered(moves, key_watch_step::recent(Some(age), window))
        <==> moves > 0,
{
}

proof fn a_continued_rule_is_live(dropped: bool, old_generation: u64, generation: u64, rule: Option<bool>)
    requires group_counts_step::continues(dropped, old_generation, generation, rule),
    ensures group_counts_step::live(dropped, rule is Some), old_generation == generation,
{
}

proof fn carrying_an_epoch_twice_keeps_the_first_basis(first: u64, next: u64)
    ensures group_counts_step::epoch(Some(group_counts_step::epoch(None, first)), next) == first,
{
}

proof fn every_payload_read_belongs_to_the_page(row: usize, len: usize, null: bool, read: usize)
    requires arrow_kernel_step::available(row, len), arrow_kernel_step::readable(row, null) == Some(read),
    ensures !null, read < len, compiled_step::nonempty(len),
{
}

proof fn a_widened_integer_still_has_its_value(n: i32)
    ensures arrow_kernel_step::widened(Some(n)) == Some(n as i64),
{
}

proof fn the_next_page_resumes_only_relation_ordinals(relation: bool, end: i64)
    ensures list_step::prior(list_step::ordinal(relation, end)) == if relation { end } else { 0 },
{
}

proof fn metadata_room_covers_the_field(base: usize, field: usize)
    requires list_step::fits(base + field + 8 * field),
    ensures list_step::fits(base + field),
{
}

}
