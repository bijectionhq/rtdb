//! Which record can never give a page its time.

use crate::home_step::{Candidate, Pick, picks, shows_time_alone};
use vstd::prelude::*;

verus! {

fn a_partial_page_never_advances_time_alone(after: u64, limit: u64, top: u64) {
    let partial = shows_time_alone(true, after, limit, top);
    let complete = shows_time_alone(false, after, limit, top);
    assert(!partial);
    assert(complete <==> limit <= after < top);
}

/// A record of a version that a restore undid, or of one past the page, never gives the page's time.
fn an_undone_time_is_never_shown(record: Candidate, floor: u64, after: u64, through: u64) -> (out: Pick)
    requires
        record.undone || record.version > through,
    ensures
        !(out is Take),
{
    picks(record, floor, after, through)
}

}
