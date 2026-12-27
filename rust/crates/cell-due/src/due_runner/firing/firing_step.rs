//! How a fired act ends, which refusals still count, and the times that the runner reads and tells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an error of an act makes of its due.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    /// Another turn of the database is kept, so the time of the act has not come.
    NotYet,
    /// The database moves or resumes.
    Deferred,
    Failed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `minutes` is what is left of `millis` once the rest of a minute is dropped, toward zero.
pub open spec fn minutes_in(millis: int, minutes: int) -> bool {
    if millis >= 0 {
        minutes * 60_000 <= millis && millis < minutes * 60_000 + 60_000
    } else {
        minutes * 60_000 - 60_000 < millis && millis <= minutes * 60_000
    }
}

}

/// Whether an act that was stopped owes the rest: nothing that it answered without a failure ends its due.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!stopped_short || !went_on)))]
pub(super) fn owes_rest(stopped_short: bool, went_on: bool) -> bool {
    stopped_short && went_on
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotYet <==> turn_kept,
        out is Deferred <==> !turn_kept && unsettled,
))]
pub(super) fn refused_as(turn_kept: bool, unsettled: bool) -> Refused {
    if turn_kept {
        Refused::NotYet
    } else if unsettled {
        Refused::Deferred
    } else {
        Refused::Failed
    }
}

/// Whether refusals of which the last came at `last` still count at `now`: the shard was silent for less than `within`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last matches Some(last) && now - last < within),
))]
pub(super) fn still_counts(last: Option<i64>, now: i64, within: i64) -> bool {
    match last {
        Some(last) => (now as i128) - (last as i128) < (within as i128),
        None => false,
    }
}

/// How far two clocks of a cell lie apart at most, where one is `ahead` and the other `behind` by at most so much.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ahead + behind <= u64::MAX ==> out == ahead + behind,
        ahead + behind > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn clocks_apart(ahead: u64, behind: u64) -> u64 {
    if ahead <= u64::MAX - behind { ahead + behind } else { u64::MAX }
}

/// A count of microseconds in 64 bits. One that they do not hold is longer than any claim, and stays so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures micros <= u64::MAX ==> out == micros, micros > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn micros_held(micros: u128) -> u64 {
    if micros <= u64::MAX as u128 { micros as u64 } else { u64::MAX }
}

/// The time from `now` to `at`, negative once it is past.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        i64::MIN <= at - now && at - now <= i64::MAX ==> out == at - now,
        at - now > i64::MAX ==> out == i64::MAX,
        at - now < i64::MIN ==> out == i64::MIN,
))]
pub(super) fn time_left(at: i64, now: i64) -> i64 {
    let left = (at as i128) - (now as i128);
    if left > i64::MAX as i128 {
        i64::MAX
    } else if left < i64::MIN as i128 {
        i64::MIN
    } else {
        left as i64
    }
}

/// The whole minutes in a time of milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures minutes_in(millis as int, out as int)))]
pub(super) fn whole_minutes(millis: i64) -> i64 {
    if millis >= 0 {
        ((millis as u64) / 60_000) as i64
    } else {
        let past = (-(millis as i128)) as u64;
        -((past / 60_000) as i64)
    }
}

/// Whether a claim is spent for its holder. `holds` is none where the bounds of the clocks are not valid, which prove no claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holds != Some(true)))]
pub(super) fn is_spent(holds: Option<bool>) -> bool {
    match holds {
        Some(holds) => !holds,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= now, out >= requested, out == now || out == requested))]
pub(super) fn next_fire_at(requested: i64, now: i64) -> i64 {
    if requested < now { now } else { requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!escalated && !overdue)))]
pub(super) fn warns(escalated: bool, overdue: bool) -> bool {
    escalated || overdue
}
