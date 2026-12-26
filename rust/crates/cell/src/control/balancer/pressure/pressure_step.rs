//! Journal sampling and the headroom needed to accept another database.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A clock reversal must remain negative even at the ends of the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        now - sampled > i64::MAX ==> out == i64::MAX,
        now - sampled < i64::MIN ==> out == i64::MIN,
        i64::MIN <= now - sampled <= i64::MAX ==> out == now - sampled,
))]
pub(super) fn elapsed(sampled: i64, now: i64) -> i64 {
    let span = now as i128 - sampled as i128;
    if span > i64::MAX as i128 { i64::MAX }
    else if span < i64::MIN as i128 { i64::MIN }
    else { span as i64 }
}

/// A page may also carry changes published after this observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> position > tip,
))]
pub(super) fn is_settled(position: u64, tip: u64) -> bool {
    position <= tip
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= largest, out >= incoming, out == largest || out == incoming,
))]
pub(super) fn larger(largest: u64, incoming: u64) -> u64 {
    if incoming > largest { incoming } else { largest }
}

/// Every live writer has to support the selected follower target.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= target, out <= offered, out == target || out == offered,
))]
pub(super) fn lower_target(target: u64, offered: u64) -> u64 {
    if offered < target { offered } else { target }
}
