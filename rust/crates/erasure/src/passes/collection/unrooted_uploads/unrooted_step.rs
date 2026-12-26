//! Which ended uploads wait for a published root, and when a pass looks at them again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Nobody can still write under the epoch of an upload.
pub(super) open spec fn over(epoch: u64, registered: u64, lapsed: bool) -> bool { epoch < registered || lapsed }

pub(super) open spec fn sooner(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(held) => if held <= next { held } else { next },
        None => next,
    }
}

}

/// The end of a lease as an instant. One past the last instant ends there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if expires <= i64::MAX { expires as int } else { i64::MAX as int },
))]
pub(super) fn lease_end(expires: u64) -> i64 {
    if expires <= i64::MAX as u64 { expires as i64 } else { i64::MAX }
}

/// Whether nobody can still write under the epoch of an upload: a later one is registered, or its lease has lapsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> over(epoch, registered, lapsed)))]
pub(super) fn lease_is_over(epoch: u64, registered: u64, lapsed: bool) -> bool {
    epoch < registered || lapsed
}

/// Whether only a missing root can still hold an upload. Epoch zero is the birth of a fork, which has its own rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> epoch != 0 && over(epoch, registered, lapsed)))]
pub(super) fn may_wait(epoch: u64, registered: u64, lapsed: bool) -> bool {
    epoch != 0 && lease_is_over(epoch, registered, lapsed)
}

/// The keeper time that a head tells. One before the epoch is told as none, so it covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> time >= 0,
    out matches Some(told) ==> told == time,
))]
pub(super) fn known_time(time: i64) -> Option<u64> {
    if time >= 0 { Some(time as u64) } else { None }
}

/// When a pass looks at an upload again: when it is due, or a margin from now where a pass has told of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures told ==> out == later, !told ==> out == due))]
pub(super) fn next_look(told: bool, due: i64, later: i64) -> i64 {
    if told { later } else { due }
}

/// The earlier of the look found so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sooner(held, next)))]
pub(super) fn earliest(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(held) if held <= next => held,
        _ => next,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_ended_upload_waits_and_the_birth_of_a_fork_does_not() {
        assert!(may_wait(3, 4, false) && may_wait(4, 4, true));
        assert!(!may_wait(4, 4, false) && !may_wait(0, 4, true));
        assert_eq!((lease_end(7), lease_end(u64::MAX)), (7, i64::MAX));
        assert_eq!((known_time(-1), known_time(0)), (None, Some(0)));
        assert_eq!((earliest(None, 5), earliest(Some(4), 5), earliest(Some(6), 5)), (5, 4, 5));
    }
}
