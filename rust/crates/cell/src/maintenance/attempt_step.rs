//! What one attempt leaves of the failures of a due item, and for how long the item failed when an operator may be told.
//!
//! The times are those that a node read off its wall clock when it settled an attempt, so a later one can be the smaller.
//! `verification/verus/due_tries` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::maintenance::backoff::{FailureStep, failures_after};
#[cfg(verus_keep_ghost)]
use crate::maintenance::backoff::failures_of;

/// The failures of an item since its last success: how many in a row, and when the first and the last one were settled.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Tries {
    pub(crate) failures: u8,
    pub(crate) first: Option<i64>,
    pub(crate) last: Option<i64>,
}

/// How an attempt ended for the failures of its item.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Tried {
    /// Nothing is decided: the item is claimed, waits, or its act still runs.
    Undecided,
    Succeeded,
    Failed { now: i64 },
}

#[cfg(verus_keep_ghost)]
verus! {

impl Tries {
    /// An item that failed knows since when, and one that did not fail has no time of a failure.
    pub(crate) open spec fn wf(self) -> bool {
        &&& (self.failures == 0) == self.first.is_none()
        &&& self.first.is_none() == self.last.is_none()
        &&& self.first.is_some() ==> self.first.unwrap() <= self.last.unwrap()
    }
}

} // verus!

/// The failures of an item that had `prior` once an attempt ended as `tried`.
///
/// A first failure that lies ahead of the clock was written by a wrong one, and nobody would be told until it is over. So the
/// item counts from now on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        prior.wf() ==> out.wf(),
        tried is Undecided ==> out == prior,
        tried is Succeeded ==> out.failures == 0 && out.first.is_none() && out.last.is_none(),
        tried matches Tried::Failed { now } ==> {
            &&& out.failures == failures_of(prior.failures, FailureStep::Failed)
            &&& out.last == Some(now)
            &&& out.first.is_some() && out.first.unwrap() <= now
            &&& prior.first.is_some() && prior.first.unwrap() <= now ==> out.first == prior.first
            &&& (prior.first.is_none() || prior.first.unwrap() > now) ==> out.first == Some(now)
        },
))]
pub(crate) fn tries_after(prior: Tries, tried: Tried) -> Tries {
    match tried {
        Tried::Undecided => prior,
        Tried::Succeeded => Tries { failures: failures_after(prior.failures, FailureStep::Succeeded), first: None, last: None },
        Tried::Failed { now } => {
            let first = match prior.first {
                Some(first) => if first <= now { first } else { now },
                None => now,
            };
            Tries { failures: failures_after(prior.failures, FailureStep::Failed), first: Some(first), last: Some(now) }
        }
    }
}

/// For how long an item failed, in milliseconds: `failing` at the attempt that was just settled, and `before` at the one that
/// failed before it. What an operator is told of lies between the two.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Failing {
    pub(crate) before: i64,
    pub(crate) failing: i64,
}

/// From `prior`, the failures before the attempt, and `after`, those with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= out.before <= out.failing,
        after.first.is_some() && after.last.is_some() && 0 <= after.last.unwrap() - after.first.unwrap() <= i64::MAX
            ==> out.failing == after.last.unwrap() - after.first.unwrap(),
        after.first.is_some() && after.last.is_some() && prior.last.is_some()
            && after.first.unwrap() <= prior.last.unwrap() <= after.last.unwrap()
            && after.last.unwrap() - after.first.unwrap() <= i64::MAX
            ==> out.before == prior.last.unwrap() - after.first.unwrap(),
        prior.last.is_none() ==> out.before == 0,
))]
pub(crate) fn failing_for(prior: Tries, after: Tries) -> Failing {
    let failing = match (after.first, after.last) {
        (Some(first), Some(last)) => between(first, last),
        _ => 0,
    };
    let before = match (after.first, prior.last) {
        (Some(first), Some(last)) => between(first, last),
        _ => 0,
    };
    Failing { before: if before < failing { before } else { failing }, failing }
}

/// The milliseconds from `from` to `to`, and none where `to` is the earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        to <= from ==> out == 0,
        to > from && to - from <= i64::MAX ==> out == to - from,
        to - from > i64::MAX ==> out == i64::MAX,
))]
fn between(from: i64, to: i64) -> i64 {
    let gap = to as i128 - from as i128;
    if gap <= 0 { 0 } else if gap > i64::MAX as i128 { i64::MAX } else { gap as i64 }
}

#[test]
fn a_failure_counts_from_the_first_one_and_from_the_one_before_it() {
    let none = Tries { failures: 0, first: None, last: None };
    let one = tries_after(none, Tried::Failed { now: 100 });
    assert_eq!(one, Tries { failures: 1, first: Some(100), last: Some(100) });
    assert_eq!(failing_for(none, one), Failing { before: 0, failing: 0 });
    let waited = tries_after(one, Tried::Undecided);
    let two = tries_after(waited, Tried::Failed { now: 900 });
    let three = tries_after(two, Tried::Failed { now: 5_000 });
    assert_eq!(failing_for(two, three), Failing { before: 800, failing: 4_900 });
    assert_eq!(tries_after(three, Tried::Succeeded), none);
    let set_back = tries_after(three, Tried::Failed { now: 40 });
    assert_eq!((set_back.first, set_back.last), (Some(40), Some(40)), "a first failure ahead of the clock begins anew");
}
