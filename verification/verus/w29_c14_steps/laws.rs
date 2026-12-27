//! Composition of the decisions on family transitions and sealed append groups.

use crate::{append_step, append_w29_step as append};
use vstd::prelude::*;

verus! {





/// A group that leaves the writer's own task gives at least four frames to each task.
proof fn an_offloaded_task_has_four_frames(parallel: bool, frames: usize, available: usize)
    requires append_step::can_offload(parallel, frames), available >= 1,
    ensures
        4 * append::tasks_of(frames as int, available as int) <= frames,
        append::tasks_of(frames as int, available as int) >= 1,
{
}

/// A larger group never gets fewer tasks.
proof fn tasks_grow_with_the_group(fewer: int, more: int, available: int)
    requires 0 <= fewer <= more, available >= 1,
    ensures append::tasks_of(fewer, available) <= append::tasks_of(more, available),
{
}

}
