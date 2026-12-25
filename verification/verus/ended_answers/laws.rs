//! No answer that a reader may still redeem is deleted by the floor.

use super::ended::{Fate, fate};
use vstd::prelude::*;

verus! {

/// ENDED-ANSWERS-1: a pass for the floor deletes an answer only below it.
fn an_answer_that_stands_is_not_deleted(cut: Option<u64>, floor: u64) -> (deleted: bool)
    ensures deleted ==> (cut matches Some(at) && at < floor),
{
    matches!(fate(cut, floor, false), Fate::Retire)
}

/// ENDED-ANSWERS-2: a pass that ends early leaves nothing that has ended, since the cuts of the names that follow are no lower.
fn nothing_ended_is_left_behind(cut: Option<u64>, later: u64, floor: u64) -> (ends: bool)
    requires cut matches Some(at) ==> at <= later,
    ensures ends ==> later >= floor,
{
    matches!(fate(cut, floor, false), Fate::Stop)
}

/// ENDED-ANSWERS-3: a purge leaves out no answer unread.
fn a_purge_reads_what_stands(cut: Option<u64>, floor: u64) -> (seen: bool)
    ensures seen,
{
    matches!(fate(cut, floor, true), Fate::Retire | Fate::Ask(_))
}

}
