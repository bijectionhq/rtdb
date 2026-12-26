//! Which cutoff bounds an answer stream, and what its gate does with it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cutoffs that hold at once.
pub enum Meet<T> {
    Unbounded,
    One(T),
    Both(T, T),
}

/// What the gate does with the timer of its stream.
pub enum TimerAct {
    Arm,
    Reset,
    Keep,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The first of two bounds that is there.
pub open spec fn first<T>(one: Option<T>, other: Option<T>) -> Option<T> {
    if one is Some { one } else { other }
}

/// What is absent cannot lapse.
pub open spec fn holds(live: Option<bool>) -> bool {
    live != Some(false)
}

/// A value that only a live stream tells.
pub open spec fn told<T>(live: bool, value: T) -> Option<T> {
    if live { Some(value) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        one is None && other is None ==> out is Unbounded,
        one matches Some(a) ==> (other is None ==> out == Meet::One(a)),
        other matches Some(b) ==> (one is None ==> out == Meet::One(b)),
        one matches Some(a) ==> (other matches Some(b) ==> out == Meet::Both(a, b)),
))]
pub(crate) fn meeting<T>(one: Option<T>, other: Option<T>) -> Meet<T> {
    match (one, other) {
        (None, None) => Meet::Unbounded,
        (Some(one), None) => Meet::One(one),
        (None, Some(other)) => Meet::One(other),
        (Some(one), Some(other)) => Meet::Both(one, other),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first(one, other),
))]
pub(crate) fn either<T>(one: Option<T>, other: Option<T>) -> Option<T> {
    match one {
        Some(bound) => Some(bound),
        None => other,
    }
}

/// `covers` compares the custody of an answer with the relayed cutoff, where both have a deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers == Some(false),
))]
pub(crate) fn falls_short(covers: Option<bool>) -> bool {
    match covers {
        Some(enough) => !enough,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holds(live),
))]
pub(crate) fn stands(live: Option<bool>) -> bool {
    match live {
        Some(live) => live,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(live, value),
))]
pub(crate) fn while_live<T>(live: bool, value: T) -> Option<T> {
    if !live { return None; }
    Some(value)
}

/// `armed` says whether the timer that is there already waits for the present cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Arm <==> armed is None,
        out is Reset <==> armed == Some(false),
        out is Keep <==> armed == Some(true),
))]
pub(crate) fn timer_act(armed: Option<bool>) -> TimerAct {
    match armed {
        None => TimerAct::Arm,
        Some(false) => TimerAct::Reset,
        Some(true) => TimerAct::Keep,
    }
}
