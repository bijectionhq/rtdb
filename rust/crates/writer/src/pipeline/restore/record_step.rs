//! What a restore reads out of its record and its clocks: the times it goes back to, the fork it keeps, the answers it ends.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn agrees<T>(asked: Option<T>, bound: Option<T>) -> bool {
    asked is None || asked == bound
}

} // verus!

/// The time that a sealed record names for its cap. A restore to the beginning goes back to no recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        position == 0 ==> out is None,
        position > 0 ==> out == cut_time,
))]
pub(crate) fn expected_cap(position: u64, cut_time: Option<i64>) -> Option<i64> {
    if position > 0 { cut_time } else { None }
}

/// Whether a record keeps the fork that a request names. A request that names none takes any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> agrees(asked, bound),
))]
pub(crate) fn keeps_fork(asked: Option<u128>, bound: Option<u128>) -> bool {
    match asked {
        None => true,
        Some(fork) => match bound {
            Some(kept) => fork == kept,
            None => false,
        },
    }
}

/// The time of a cut, if it has one. The earliest time stands for a cut that no batch wrote.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        time == i64::MIN ==> out is None,
        time != i64::MIN ==> out == Some(time),
))]
pub(crate) fn recorded_time(time: i64) -> Option<i64> {
    if time == i64::MIN { None } else { Some(time) }
}

/// When a restore that starts `now` is looked at again. A clock at its end asks at its last time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= wait,
    ensures
        now + wait <= i64::MAX ==> out == now + wait,
        now + wait > i64::MAX ==> out == i64::MAX,
))]
pub(crate) fn review_at(now: i64, wait: i64) -> i64 {
    if now <= i64::MAX - wait { now + wait } else { i64::MAX }
}

/// The first version whose answers stay when both `floor` and `other` allow the ones below to end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= floor && out <= other,
        out == floor || out == other,
))]
pub(crate) fn first_kept(floor: u64, other: u64) -> u64 {
    if floor <= other { floor } else { other }
}

/// The time of a batch that was written by `limit`. A later one still holds its answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(time) ==> written == Some(time) && time <= limit,
        out is None ==> (written matches Some(time) ==> time > limit),
))]
pub(crate) fn lapsed(written: Option<i64>, limit: i64) -> Option<i64> {
    match written {
        Some(time) => if time <= limit { Some(time) } else { None },
        None => None,
    }
}
