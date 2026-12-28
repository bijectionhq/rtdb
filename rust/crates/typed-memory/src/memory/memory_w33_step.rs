//! What the judge of a witness asks of each commit behind it, and at which instant time alone ends an answer.
//!
//! `verification/verus/w33_c02_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is the earlier of the instants that are there.
pub open spec fn earlier(one: Option<i64>, other: Option<i64>, out: Option<i64>) -> bool {
    match (one, other) {
        (Some(a), Some(b)) => out == Some(if a <= b { a } else { b }),
        (Some(a), None) => out == Some(a),
        (None, _) => out == other,
    }
}

}

/// A page of a total, and a total whose valid time moves, are judged at every valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (aggregate_page || moving == Some(true))))]
pub(super) fn judges_all_valid(aggregate_page: bool, moving: Option<bool>) -> bool {
    match moving {
        Some(true) => true,
        _ => aggregate_page,
    }
}

/// `folded` says of a retraction whether its row went into the kept count of the same total. A new entry has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (folded != Some(true))))]
pub(super) fn keeps_write(folded: Option<bool>) -> bool {
    match folded {
        Some(folded) => !folded,
        None => true,
    }
}

/// A total owns its boundary even when it records no end.
/// Only an absent total and an absent row scope require a walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match total { None => rows, Some(_) => total }),
))]
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.recordedBoundary
pub(super) fn recorded_boundary(total: Option<Option<i64>>, rows: Option<Option<i64>>) -> Option<Option<i64>> {
    match total {
        Some(boundary) => Some(boundary),
        None => rows,
    }
}

/// The time up to which a guard asks. A live witness asks for the first instant, whenever it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if guard { Some(now) } else { None })))]
// lean-link: unchanged_guard = RTDB.Transaction.GuardAnswers.guardLimit
pub(super) fn asked_until(guard: bool, now: i64) -> Option<i64> {
    if guard { Some(now) } else { None }
}

/// Whether the clock ended the answer by `now`, or an admission of a group did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (rechecked || (admission matches Some(at) && at <= now)),
))]
pub(super) fn clock_ended(rechecked: bool, admission: Option<i64>, now: i64) -> bool {
    match admission {
        Some(at) => rechecked || at <= now,
        None => rechecked,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures earlier(clock, admission, out)))]
pub(super) fn next_recheck(clock: Option<i64>, admission: Option<i64>) -> Option<i64> {
    match (clock, admission) {
        (Some(a), Some(b)) => if a <= b { Some(a) } else { Some(b) },
        (Some(a), None) => Some(a),
        (None, other) => other,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_explicitly_unbounded_scope_suppresses_the_expiry_walk() {
    assert_eq!(recorded_boundary(Some(None), Some(Some(3))), Some(None));
    assert_eq!(recorded_boundary(Some(Some(5)), Some(Some(3))), Some(Some(5)));
    assert_eq!(recorded_boundary(None, Some(None)), Some(None));
    assert_eq!(recorded_boundary(None, Some(Some(3))), Some(Some(3)));
    assert_eq!(recorded_boundary(None, None), None);
}
