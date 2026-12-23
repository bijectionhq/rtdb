// What one member of a decision group is decided on (`rtdb_writer` `decide_group`, `apply_held_copies`).
use crate::member_step::{
    WindowCheck, append_ceiling, append_may_witness, brings_forward, ceiling_before, fewer_rows, smaller_part, window_check,
};
use vstd::prelude::*;

verus! {

/// A keeper that accepts the append at `raw` puts it at or before the time the member was granted, whatever it lags.
pub fn an_accepted_append_lies_by_its_assigned_time(assigned: i64, behind: i64, raw: i64)
    requires 0 <= behind,
{
    let ceiling = append_ceiling(assigned, behind);
    assert(i64::MIN < raw <= ceiling ==> raw + behind <= assigned);
}

/// A keeper that accepts a record at `raw` puts it before the claim on its objects ends, whatever it lags and however long
/// the writer was stopped. So no collector has taken them.
pub fn an_accepted_record_lies_within_its_claim(end: i64, behind: i64, raw: i64)
    requires 0 <= behind,
{
    let ceiling = ceiling_before(end, behind);
    assert(i64::MIN < raw <= ceiling ==> raw + behind < end);
}

/// Only a witness round gives the ceiling that an erase is stamped at.
pub fn a_member_that_may_erase_takes_a_round(append_witness: bool, erase_waits: bool)
{
    let bound = append_may_witness(append_witness, erase_waits, true);
    assert(!bound);
}

pub fn a_lower_bound_takes_a_round(upper_bound: bool)
{
    let check = window_check(true, upper_bound);
    assert(check is Stamped);
}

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
