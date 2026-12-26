//! Which record can never give a page its time.

use crate::home_step::{Candidate, Pick, archive_page, picks};
use vstd::prelude::*;

verus! {

fn keeper_refusal_needs_a_batch<T, E>(error: E, page: Vec<T>) {
    let answer = archive_page(Some(error), page);
    assert(answer is Err <==> page@.len() == 0);
    assert(answer is Err ==> answer == Err(error));
    assert(answer is Ok ==> answer == Ok(page));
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
