//! Tasks that seal an append group.

use crate::{append_step, append_w29_step as append};
use vstd::prelude::*;

verus! {

/// The group averages at least four frames per planned task.
/// The last chunk can be shorter when the writer rounds the chunk size up.
proof fn an_offloaded_task_has_four_frames(parallel: bool, frames: usize, available: usize)
    requires append_step::can_offload(parallel, frames), available >= 1,
    ensures
        4 * append::tasks_of(frames as int, available as int) <= frames,
        append::tasks_of(frames as int, available as int) >= 1,
{
}

/// The runtime reports a nonzero worker count or no count at all.
fn offloaded_sealing_has_a_bounded_divisor(parallel: bool, frames: usize, reported: Option<usize>)
    requires reported matches Some(n) ==> n > 0,
{
    if !append_step::empty_group(frames) && append_step::offload(parallel, frames) {
        let available = append::seal_capacity(reported);
        assert(1 <= available <= 8);
        let tasks = append::seal_tasks(frames, available);
        proof { an_offloaded_task_has_four_frames(parallel, frames, available); }
        assert(parallel && 1 <= tasks <= 8 && 4 * tasks <= frames);
    }
}

/// A larger group never gets fewer tasks.
proof fn tasks_grow_with_the_group(fewer: int, more: int, available: int)
    requires 0 <= fewer <= more, available >= 1,
    ensures append::tasks_of(fewer, available) <= append::tasks_of(more, available),
{
}

}
