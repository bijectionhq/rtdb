// How long an ordered submission of the writer keeps being ordered again (`rtdb_writer` `Reordering`).
use crate::park_step::{next_round, park_room, room};
use vstd::prelude::*;

verus! {

/// A wait ends by the caller's own deadline. One that has passed leaves no wait.
proof fn a_wait_ends_by_the_callers_deadline(end: i64, now: i64, limit: u64)
    ensures
        0 <= room(Some(end), now, limit) <= limit,
        now <= end ==> now + room(Some(end), now, limit) <= end,
        end <= now ==> room(Some(end), now, limit) == 0,
{
}

/// A later look at the clock never moves the caller's deadline.
pub fn a_later_look_leaves_no_more_time(end: i64, now: i64, later: i64, limit: u64)
    requires now <= later <= end,
{
    let first = park_room(Some(end), now, limit);
    let second = park_room(Some(end), later, limit);
    assert(second <= first);
}

/// Every probe round leaves fewer, so a submission that never settles is refused after `most` of them.
pub fn probes_end(taken: u32, most: u32) {
    match next_round(taken, most) {
        Some(next) => { assert(most - next < most - taken); assert(next <= most); }
        None => { assert(most <= taken); }
    }
}

}
