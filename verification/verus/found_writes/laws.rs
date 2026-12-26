//! A write that came to nothing on a basis that nobody confirmed is resolved again.

use crate::basis::{JudgedAt, judged_at};
use crate::found_step::{Came, Start, WriteReadMode, first_mode, found, resolution_basis, staged_failure, take_mode};
use vstd::prelude::*;

verus! {

/// FOUND-WRITES-1. On an unsettled basis only a resolution with writes, which the writer checks, or one that was stopped is kept.
fn nothing_found_on_an_unsettled_basis_is_kept(empty: bool) -> (at: JudgedAt)
    ensures at is Fresh == empty,
{
    judged_at(false, found(Came::Resolved { empty }))
}

/// A fresh read cannot repair a lost attachment or either cancellation signal.
fn staged_failure_reopens_only_without_a_stop(
    settled: bool, cancelled: bool, detached: bool, request_cancelled: bool,
) -> (at: JudgedAt)
    ensures at is Fresh <==> !settled && !cancelled && !detached && !request_cancelled,
{
    resolution_basis(settled, staged_failure(cancelled, detached, request_cancelled))
}

/// At most one read can be optimistic, even if its attempt never produced an outcome.
fn only_a_new_write_without_draws_can_try_once_locally(start: Start) -> (reads: (WriteReadMode, WriteReadMode))
    ensures
        reads.0 is Optimistic <==> start == (Start::New { draws: false }),
        reads.1 is Linearizable,
{
    let mut next = first_mode(start);
    let first = take_mode(&mut next);
    let retry = take_mode(&mut next);
    (first, retry)
}

}
