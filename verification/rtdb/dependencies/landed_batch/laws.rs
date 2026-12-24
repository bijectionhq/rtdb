//! What a batch says after several failures.

use crate::landed::{Failure, Landed, StoppedCause};
use crate::Lsn;
use vstd::prelude::*;

verus! {

/// A batch with one unknown group is never told as refused, whether the doubt comes before or behind a refusal.
fn one_doubt_is_never_a_refusal(at: Lsn, cause: StoppedCause, refused: u64, doubt: u64, last: u64) {
    let mut before: Landed<u64, u64> = Landed::open(at);
    before.fail(Failure::Unknown(doubt), cause);
    before.fail(Failure::Definite(refused), cause);
    let told = before.is_definite_initial_refusal();
    assert(!told);
    let mut behind: Landed<u64, u64> = Landed::open(at);
    behind.fail(Failure::Definite(refused), cause);
    assert(behind.at() is Refused);
    behind.fail(Failure::Unknown(doubt), cause);
    behind.fail(Failure::Definite(last), cause);
    let told = behind.is_definite_initial_refusal();
    assert(!told);
}

/// A group that a quorum holds stays in the batch through every later failure.
fn a_group_stays_held(batch: Landed<u64, u64>, failure: Failure<u64>, cause: StoppedCause)
    requires batch.held() matches Some(prefix) && prefix.last is Some,
{
    let ghost held = batch.held();
    let mut batch = batch;
    batch.fail(failure, cause);
    assert(batch.held() == held && batch.at() is Stopped);
}

}
