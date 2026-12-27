// What one member of a decision group is decided on (`rtdb_writer` `decide_group`, `apply_held_copies`).
use crate::member_step::{brings_forward, fewer_rows, smaller_part};
use vstd::prelude::*;

verus! {

/// With nothing staged since the snapshot, only reads of the head's own cut are used. Another cut at the same position is
/// another branch.
pub fn unchanged_reads_belong_to_the_head(read_at: u64, mark: u64, same_cut: bool)
{
    let used = brings_forward(read_at, mark, same_cut, false);
    assert(used ==> same_cut);
}

/// Every try after a refusal is smaller, so the tries end, and no row or copy is lost between the two halves.
pub fn every_try_is_smaller(budget: u64, least: u64, rows: usize)
{
    let part = smaller_part(budget, least);
    assert(part matches Some(next) ==> next < budget);
    let kept = fewer_rows(rows);
    assert(kept matches Some(kept) ==> kept < rows && 0 < rows - kept);
}

}
