use crate::member_log::{Facts, holds, joined, paid, settled};
use vstd::prelude::*;

verus! {

/// A job that still owes something keeps the log open, whichever other jobs are joined to it and in which order.
fn an_owing_job_keeps_the_log_open(first: Facts, owing: Facts, last: Facts)
    requires !paid(owing),
{
    let before = joined(first, owing);
    let all = joined(before, last);
    let done = settled(all);
    assert(!paid(before));
    assert(!done);
}

/// A log that owes nothing gives no reason to hold the receipt. The other direction needs the images too.
fn a_settled_log_gives_no_reason(facts: Facts, found: Option<(i64, u8)>)
{
    let done = settled(facts);
    let open = holds(facts, found);
    if done {
        assert(open is None);
    }
    if facts.frames_destroyed.is_none() {
        assert(open is Some);
        assert(!done);
    }
}

}
