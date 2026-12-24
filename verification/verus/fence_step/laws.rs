// What a caller of a fence register learns of a failure, and the lineage that a rebuild leaves.
use crate::{register::Ruling, step::{Asked, Failure, Told, leaves_open, rebuilt, told}};
use vstd::prelude::*;

verus! {

/// FENCE-1: a write without an answer is never told as not applied.
fn a_write_without_an_answer_stays_open(wrote: bool) {
    let out = told(Asked::Write, Failure::Unanswered, wrote);
    assert(leaves_open(out, Failure::Unanswered));
}

/// FENCE-2: after a write of the same call no failure is told as not applied.
fn after_a_write_every_failure_stays_open(asked: Asked, failure: Failure) {
    let out = told(asked, failure, true);
    assert(leaves_open(out, failure));
}

/// FENCE-3: a read that fails before any write is told as not applied.
fn a_read_before_any_write_applied_nothing(failure: Failure) {
    let out = told(Asked::Read, failure, false);
    assert(!leaves_open(out, failure));
}

/// The epoch that stands after a rebuild judged `standing`.
fn after_rebuild(standing: Option<u64>, recovered: Option<u64>) -> (stands: Option<u64>)
    ensures
        standing matches Some(old) ==> (stands matches Some(now) && old <= now),
        recovered matches Some(new) ==> (stands matches Some(now) && new <= now),
        stands is None ==> standing is None && recovered is None,
        stands == standing || stands == recovered,
{
    match rebuilt(standing, recovered) {
        Ruling::Write(_) => recovered,
        Ruling::Keep | Ruling::Refuse(_) => standing,
    }
}

/// FENCE-4: two rebuilds of one lineage end with the same epoch in either order, and a repeat of the first writes nothing.
fn rebuilds_end_with_the_highest_epoch(standing: Option<u64>, first: Option<u64>, second: Option<u64>) {
    let one = after_rebuild(after_rebuild(standing, first), second);
    let other = after_rebuild(after_rebuild(standing, second), first);
    assert(one == other);
    let again = rebuilt(one, first);
    assert(!(again is Write));
}

}
