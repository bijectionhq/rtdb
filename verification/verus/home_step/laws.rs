//! Which record can never give a page its time.

use crate::home_step::{Candidate, Pick, picks};
use vstd::prelude::*;

verus! {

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
