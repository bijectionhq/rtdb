//! What a node with a broken served log takes from each answer on its way out of the pool.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn whole_u64(millis: u128) -> u64 {
    if millis <= u64::MAX { millis as u64 } else { u64::MAX }
}

pub open spec fn still<T>(told: Option<(u64, T)>, number: u64) -> Option<T> {
    match told { Some(pair) => if pair.0 == number { Some(pair.1) } else { None }, None => None }
}

pub open spec fn has_left(end: Option<bool>) -> bool {
    end == Some(true)
}
}

/// Milliseconds as a word. A time that no word holds is the longest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == whole_u64(millis),
))]
pub(crate) fn told_millis(millis: u128) -> u64 {
    if millis <= u64::MAX as u128 { millis as u64 } else { u64::MAX }
}

/// Whether the break that stands now is the one that the node asks about.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (now == asked),
))]
pub(crate) fn is_same_break(now: u64, asked: u64) -> bool {
    asked == now
}

/// What is told of the break `number`, `None` once it is over or another one stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == still(told, number),
))]
pub(crate) fn standing<T>(told: Option<(u64, T)>, number: u64) -> Option<T> {
    match told { Some((now, lasted)) => if is_same_break(now, number) { Some(lasted) } else { None }, None => None }
}

/// Whether the node won the exit of its pool. An answer that nobody knows is no win.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answer == Some(true),
))]
pub(crate) fn exit_is_won(answer: Option<bool>) -> bool {
    match answer { Some(won) => won, None => false }
}

/// Whether the node goes on trying: no break was told, or it stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !has_left(end),
))]
pub(crate) fn tries_again(end: Option<bool>) -> bool {
    match end { Some(left) => !left, None => true }
}
