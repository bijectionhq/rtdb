//! What a pool's envelope decides from one summary: which nodes take placement, which samples of writers count, and the rates
//! that they give together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use vstd::arithmetic::mul::{lemma_mul_nonnegative, lemma_mul_upper_bound};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn placeable(live: u32, draining: u32) -> int {
    if live > draining { live - draining } else { 0 }
}

pub(super) open spec fn lower(left: u64, right: u64) -> u64 {
    if left <= right { left } else { right }
}

pub(super) open spec fn whole_submits(appends: u64, grouping: u64, scale: u64) -> int {
    (appends * grouping) / (scale as int)
}
}

/// How many live nodes take placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placeable(live, draining)))]
pub(super) fn placeable_nodes(live: u32, draining: u32) -> u32 {
    if live > draining { live - draining } else { 0 }
}

/// Whether a summary shows a node that takes placement. It shows none from its refresh deadline on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now < refresh_by && placeable(live, draining) > 0))]
pub(super) fn shows_placeable(now: i64, refresh_by: i64, live: u32, draining: u32) -> bool {
    now < refresh_by && live > draining
}

/// The number of nodes with one more, which stops at the largest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nodes < u32::MAX ==> out == nodes + 1,
        nodes == u32::MAX ==> out == nodes,
))]
pub(super) fn counted(nodes: u32) -> u32 {
    if nodes < u32::MAX { nodes + 1 } else { nodes }
}

/// Whether a view may state the capacity of a pool's writers: it covers every node and is fresh.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> complete && fresh))]
pub(super) fn states_capacity(complete: bool, fresh: bool) -> bool {
    complete && fresh
}

/// Whether the sample of a node's writer counts: the node takes placement, and the sample is valid past `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !draining && now < valid_until))]
pub(super) fn counts_sample(draining: bool, valid_until: i64, now: i64) -> bool {
    !draining && valid_until > now
}

/// Whether the observed grouping of a counted sample is still valid. It expires by its own time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now < valid_until))]
pub(super) fn counts_grouping(valid_until: i64, now: i64) -> bool {
    now < valid_until
}

/// The lower of two append rates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lower(left, right)))]
pub(super) fn lower_rate(left: u64, right: u64) -> u64 {
    if left <= right { left } else { right }
}

/// The lower of two groupings, or the one that was observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (left, right) {
        (Some(one), Some(other)) => Some(lower(one, other)),
        (Some(one), None) => Some(one),
        (None, _) => right,
    },
))]
pub(super) fn lower_grouping(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(one), Some(other)) => Some(lower_rate(one, other)),
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

/// The whole submits per second at `appends` a second and `grouping` submits in each `scale` appends, or the largest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires scale > 0,
    ensures
        whole_submits(appends, grouping, scale) <= u64::MAX ==> out == whole_submits(appends, grouping, scale),
        whole_submits(appends, grouping, scale) > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn submits_per_second(appends: u64, grouping: u64, scale: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        lemma_mul_nonnegative(appends as int, grouping as int);
        lemma_mul_upper_bound(appends as int, 0xffff_ffff_ffff_ffff, grouping as int, 0xffff_ffff_ffff_ffff);
    }
    let rate = (appends as u128) * (grouping as u128) / (scale as u128);
    if rate > u64::MAX as u128 { u64::MAX } else { rate as u64 }
}

/// The place of a hash among `2^53` equal ones, from 1 on, so that its share of them is a whole float above 0 and at most 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == bits / 2048 + 1,
        1 <= out <= 0x20_0000_0000_0000,
))]
pub(super) fn unit_place(bits: u64) -> u64 {
    bits / 2048 + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> nodes > 0 && enough,
    out == Some(false) <==> (nodes == 0 || !enough) && unreadable == 0,
    out is None <==> (nodes == 0 || !enough) && unreadable > 0,
))]
pub(crate) fn placement(nodes: u32, enough: bool, unreadable: u64) -> Option<bool> {
    if nodes > 0 && enough { Some(true) }
    else if unreadable == 0 { Some(false) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match sample {
        Some((until, grouping)) => if now < until { Some(grouping) } else { None },
        None => None,
    }),
))]
pub(crate) fn live_grouping(sample: Option<(i64, u64)>, now: i64) -> Option<u64> {
    match sample {
        Some((until, grouping)) => if counts_grouping(until, now) { Some(grouping) } else { None },
        None => None,
    }
}
