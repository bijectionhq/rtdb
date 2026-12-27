//! Which ended uploads wait for a published root, and when a pass looks at them again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An upload is due a root. That frees nothing: a late record of its writer is refused by a fence and by no lease.
// lean-link: unrooted_upload = RTDB.Erase.Unrooted.ended
pub open spec fn over(epoch: u64, registered: u64, lapsed: bool) -> bool { epoch < registered || lapsed }

// lean-link: unrooted_upload = RTDB.Erase.Unrooted.eligible
pub open spec fn waiting(epoch: u64, registered: u64, lapsed: bool) -> bool {
    epoch != 0 && over(epoch, registered, lapsed)
}

// lean-link: unrooted_upload = RTDB.Erase.Unrooted.revisit
pub open spec fn revisit_at(told: bool, due: i64, later: i64) -> i64 {
    if !told { due } else { later }
}

// lean-link: unrooted_upload = RTDB.Erase.Unrooted.earlier
pub open spec fn sooner(held: Option<i64>, next: i64) -> i64 {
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
pub fn lease_end(expires: u64) -> i64 {
    if expires <= i64::MAX as u64 { expires as i64 } else { i64::MAX }
}

/// Whether an upload is due a root: a later epoch is registered, or its lease has lapsed. A lapsed lease is no fence, so this
/// never permits a deletion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> over(epoch, registered, lapsed)))]
pub fn lease_is_over(epoch: u64, registered: u64, lapsed: bool) -> bool {
    epoch < registered || lapsed
}

/// Whether only a missing root can still hold an upload. Epoch zero is the birth of a fork, which has its own rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> waiting(epoch, registered, lapsed)))]
pub fn may_wait(epoch: u64, registered: u64, lapsed: bool) -> bool {
    epoch != 0 && lease_is_over(epoch, registered, lapsed)
}

/// Whether the head of the log has to tell that the writer of an upload is fenced: no later epoch is registered. Epoch zero is
/// the birth of a fork, which has its own rule.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> epoch != 0 && epoch >= registered))]
pub(super) fn asks_fence(epoch: u64, registered: u64) -> bool { epoch != 0 && epoch >= registered }

/// The keeper time that a head tells. One before the epoch is told as none, so it covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> time >= 0,
    out matches Some(told) ==> told == time,
))]
pub fn known_time(time: i64) -> Option<u64> {
    if time >= 0 { Some(time as u64) } else { None }
}

/// When a pass looks at an upload again: when it is due, or a margin from now where a pass has told of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == revisit_at(told, due, later),
    told ==> out == later,
    !told ==> out == due,
))]
pub fn next_look(told: bool, due: i64, later: i64) -> i64 {
    if told { later } else { due }
}

/// The earlier of the look found so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sooner(held, next)))]
pub fn earliest(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(held) if held <= next => held,
        _ => next,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reporting_one_overdue_upload_cannot_postpone_another() {
        let reported = next_look(true, -10, i64::MAX);
        let waiting = next_look(false, -1, i64::MAX);
        assert_eq!(reported, i64::MAX);
        assert_eq!(earliest(Some(reported), waiting), -1);
        assert_eq!(earliest(Some(waiting), reported), -1);
        assert_eq!(earliest(None, next_look(false, i64::MIN, 0)), i64::MIN);
    }

    #[test]
    fn an_ended_upload_waits_and_the_birth_of_a_fork_does_not() {
        assert!(may_wait(3, 4, false) && may_wait(4, 4, true));
        assert!(!may_wait(4, 4, false) && !may_wait(0, 4, true));
        assert!(asks_fence(4, 4) && !asks_fence(3, 4) && !asks_fence(0, 0));
        assert_eq!((lease_end(7), lease_end(u64::MAX)), (7, i64::MAX));
        assert_eq!((known_time(-1), known_time(0)), (None, Some(0)));
        assert_eq!((earliest(None, 5), earliest(Some(4), 5), earliest(Some(6), 5)), (5, 4, 5));
    }
}
