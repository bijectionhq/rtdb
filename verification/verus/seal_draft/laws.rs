//! Records that many callers write.

use crate::draft_step::*;
use vstd::prelude::*;

verus! {

/// What stands under a key after another caller wrote to it.
pub fn the_first_record_stays(stands: Option<u64>, writes: u64) -> (after: u64)
    ensures
        stands matches Some(first) ==> after == first,
        stands is None ==> after == writes,
{
    let same = match stands { Some(first) => Some(first == writes), None => None };
    match (once(same), stands) {
        (Once::First, _) => writes,
        (Once::Again | Once::Conflict, Some(first)) => first,
        (Once::Again | Once::Conflict, None) => writes,
    }
}

/// The line under which prepared seals are gone never falls, and no seal is prepared under it again.
pub fn no_draft_returns_below_the_line(kept_from: u64, keep_from: u64, predecessor: u64) -> (out: (u64, bool))
    ensures
        out.0 >= kept_from,
        out.0 >= keep_from,
        out.1 ==> predecessor >= out.0,
{
    let line = match retires(kept_from, keep_from) { Some(next) => next, None => kept_from };
    (line, may_prepare(line, predecessor))
}

}
