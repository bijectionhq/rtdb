//! Ownership, settlement budget and seal retries for an ended node.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_settle(round: u8, limit: u8) -> bool {
    limit > round
}

pub open spec fn own_log(served: bool, probe: bool) -> bool { served || probe }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (local != ended),
))]
pub(crate) fn can_take_over(local: u128, ended: u128) -> bool {
    local != ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_served { served } else { probe },
))]
pub(crate) fn address<'a, T>(served: &'a T, probe: &'a T, is_served: bool) -> &'a T {
    if is_served { served } else { probe }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (can_settle(round, limit)),
))]
pub(crate) fn settle_more(round: u8, limit: u8) -> bool {
    round < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires round < u8::MAX,
    ensures out == round + 1,
))]
pub(crate) fn next_round(round: u8) -> u8 {
    round + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (replayed == served),
))]
pub(crate) fn same_served_log(replayed: u128, served: u128) -> bool {
    replayed == served
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writer == local),
))]
pub(crate) fn owns_head(writer: u128, local: u128) -> bool {
    writer == local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires waits < u8::MAX,
    ensures out == waits + 1,
))]
pub(crate) fn waited_once(waits: u8) -> u8 {
    waits + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (own_log(served, probe)),
))]
pub(crate) fn is_own_log(served: bool, probe: bool) -> bool {
    probe || served
}
