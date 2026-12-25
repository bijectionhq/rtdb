//! A removal is called in time only if every file ends by its own deadline, behind the files before it.

use super::standing_step::{Owed, all_in_time, pace_of, total};
use vstd::prelude::*;

verus! {

/// REMOVAL-STANDING-1: of two files that are called in time, the second ends by its deadline though the bytes of the first are read
/// before it.
fn a_file_waits_for_the_one_before_it(first: Owed, second: Owed, now: i64, rate: u64) -> (out: bool)
    ensures out ==> now + (first.bytes + second.bytes) * 1_000_000 / pace_of(rate) <= second.erase_by,
{
    let mut order: Vec<Owed> = Vec::new();
    order.push(first);
    order.push(second);
    let out = all_in_time(order.as_slice(), now, rate);
    proof {
        reveal_with_fuel(total, 3);
        assert(order@[0] == first && order@[1] == second);
        assert(total(order@, 2) == first.bytes + second.bytes);
        if out { assert(super::standing_step::ends(order@, now, rate, 1) <= order@[1].erase_by); }
    }
    out
}

/// REMOVAL-STANDING-2: a removal that owes nothing is in time.
fn nothing_owed_is_in_time(now: i64, rate: u64) -> (out: bool)
    ensures out,
{
    let order: Vec<Owed> = Vec::new();
    all_in_time(order.as_slice(), now, rate)
}

}
