//! Composition laws for the production transitions.

use crate::{
    index_planning_step as planning, input_step as input, lineage_mask_step as mask,
    memory_step as memory, receipt_clock_step as clock, scan_tasks_step as scan,
};
use vstd::prelude::*;

verus! {

proof fn retirement_retries_only_an_unsettled_publication(applied: bool, already: bool)
    ensures planning::retry(Some(planning::settled(applied, already))) <==> (!applied && !already),
        !planning::retry(None),
{
}

proof fn a_second_pass_cannot_increase_the_first_pass(count: usize)
    ensures planning::pass_size(planning::pass_size(count)) == planning::pass_size(count),
{
}

proof fn a_short_final_part_reaches_eof(start: u64, size: u64)
    requires start < size, size - start <= 1_048_576,
    ensures input::end(start, input::chunk(start, size) as u64) == size,
        input::chunk(input::end(start, input::chunk(start, size) as u64) as u64, size) == 0,
{
}

proof fn covering_policies_need_no_change(held: (u64, u64, u32), asked: (u64, u64, u32))
    requires clock::covers(held, asked), clock::covers(asked, held),
    ensures !clock::needs_write(Some(held == asked)),
{
}

proof fn reopening_is_transitive(a: (u64, u64, u32), b: (u64, u64, u32), c: (u64, u64, u32))
    requires clock::covers(a, b), clock::covers(b, c),
    ensures clock::covers(a, c),
{
}

proof fn a_written_erase_takes_its_reflection_from_the_frame(position: u64)
    ensures mask::position_fields(position).0 == Some(position),
        mask::from_frame(mask::position_fields(position).1),
{
}

proof fn a_known_issuer_keeps_its_slot(index: u32, old_count: usize, new_count: usize)
    requires index < old_count <= new_count,
    ensures mask::slot(index, old_count) == mask::slot(index, new_count),
{
}

proof fn creation_excludes_a_second_writer(first: Seq<u8>, second: Seq<u8>)
    ensures memory::created(false, first) == Some(first),
        !memory::vacant(memory::created(false, first) is Some),
        memory::created(memory::created(false, first) is Some, second) is None,
{
}

proof fn both_replicas_start_usable()
    ensures !memory::disabled(memory::initial_key().1),
{
}

proof fn one_append_closes_that_offset(offset: usize, queued: usize, capacity: usize)
    requires scan::can_append(offset, queued, capacity),
    ensures queued < usize::MAX, !scan::can_append(offset, (queued + 1) as usize, capacity),
{
}

proof fn the_last_digit_ends_partitioning()
    ensures scan::child_depth(63) == Some(64), scan::child_depth(64) is None,
{
}

}
