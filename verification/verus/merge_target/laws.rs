// What the planner relies on when it stops merging at the target size.
use crate::neighbour_step::{self, alike_and_not_full};
use vstd::prelude::*;

verus! {

#[verifier::opaque]
spec fn total(sizes: Seq<u64>) -> int
    decreases sizes.len(),
{
    if sizes.len() == 0 { 0 } else { total(sizes.drop_last()) + sizes.last() }
}

proof fn total_below(sizes: Seq<u64>, target: u64)
    requires sizes.len() > 0, forall|i: int| 0 <= i < sizes.len() ==> #[trigger] sizes[i] < target,
    ensures total(sizes) < sizes.len() * target,
    decreases sizes.len(),
{
    reveal(total);
    let rest = sizes.drop_last();
    assert(sizes[sizes.len() - 1] < target);
    if rest.len() > 0 {
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] < target by { assert(rest[i] == sizes[i]); }
        total_below(rest, target);
    } else {
        assert(total(rest) == 0);
    }
    assert((rest.len() + 1) * target == rest.len() * target + target) by (nonlinear_arith);
}

/// Four neighbours that become one file have fewer bytes together than four full files would, so no chain of merges makes a file
/// that grows without an end.
fn four_merged_stay_below_four_targets(sizes: &[u64], target: u64) -> (out: bool)
    requires sizes@.len() == 4,
    ensures out ==> total(sizes@) < 4 * target,
{
    let out = neighbour_step::merge_together(sizes, target);
    proof { if out { total_below(sizes@, target); } }
    out
}

/// A full file is never merged with neighbours, whatever their sizes are.
fn a_full_file_is_left_alone(sizes: &[u64], target: u64, Ghost(full): Ghost<int>) -> (out: bool)
    requires 0 <= full < sizes@.len(), sizes@[full] >= target,
    ensures !out,
{
    neighbour_step::merge_together(sizes, target)
}

/// Neighbours of one size below the target do merge, so small files do not pile up.
fn small_neighbours_merge(sizes: &[u64], target: u64) -> (out: bool)
    requires
        forall|i: int, j: int| 0 <= i < sizes@.len() && 0 <= j < sizes@.len() ==> #[trigger] sizes@[i] == #[trigger] sizes@[j],
        forall|i: int| 0 <= i < sizes@.len() ==> #[trigger] sizes@[i] < target,
    ensures out,
{
    neighbour_step::merge_together(sizes, target)
}

/// A cold file that an erase patched, and that its size keeps out of every merge, is rewritten alone.
fn no_patched_file_waits_because_it_is_full(sizes: &[u64], target: u64, at: usize) -> (out: bool)
    requires at < sizes@.len(), sizes@[at as int] >= target,
    ensures out, !alike_and_not_full(sizes@, target),
{
    neighbour_step::rewritten_alone(true, true, true, sizes[at], target)
}

/// An erase that patched nothing in a file has it written again under no size.
fn an_erase_elsewhere_rewrites_no_file(older: bool, cold: bool, size: u64, target: u64) -> (out: bool)
    ensures !out,
{
    neighbour_step::rewritten_alone(older, false, cold, size, target)
}

/// A dated output passes the target by less than its last task, however many tasks the merge has.
fn an_output_passes_the_target_by_one_task_at_most(bytes: u64, task: u64, target: u64) -> (out: bool)
    ensures out ==> bytes + task <= target + task,
{
    neighbour_step::takes_another_task(bytes, target)
}

/// A new output takes the task that it was begun for, so no merge begins outputs without an end.
fn a_new_output_takes_its_task(target: u64) -> (out: bool)
    ensures out,
{
    neighbour_step::takes_another_task(0, target)
}

}
