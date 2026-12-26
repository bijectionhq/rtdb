//! Fence write witnesses and the partial order used to join authority floors.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(order: Option<Ordering>) -> bool {
    order == Some(Ordering::Less) || order == Some(Ordering::Equal)
}

pub open spec fn pick(order: Option<Ordering>) -> Option<bool> {
    if order is None { None } else { Some(order != Some(Ordering::Less)) }
}

pub open spec fn admission(order: Option<Ordering>) -> Option<bool> {
    if order is None { None } else { Some(order == Some(Ordering::Equal) || order == Some(Ordering::Greater)) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (raise && !enrolling),
))]
pub(crate) fn unissued_raise(raise: bool, enrolling: bool) -> bool {
    raise && !enrolling
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left == right),
))]
pub(crate) fn same_ledger(left: u128, right: u128) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own && marker == current_marker && epoch == current_epoch),
))]
pub(crate) fn same_lineage(own: bool, marker: u64, epoch: u32, current_marker: u64, current_epoch: u32) -> bool {
    own && marker == current_marker && epoch == current_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper == Some(Ordering::Less) || upper == Some(Ordering::Equal)),
))]
pub(crate) fn seal_within(upper: Option<Ordering>) -> bool {
    matches!(upper, Some(Ordering::Less | Ordering::Equal))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fits(order)),
))]
pub(crate) fn stamp_fits(order: Option<Ordering>) -> bool {
    matches!(order, Some(Ordering::Less | Ordering::Equal))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (order == Some(Ordering::Greater)),
))]
pub(crate) fn swap_stamps(order: Option<Ordering>) -> bool {
    matches!(order, Some(Ordering::Greater))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pick(order),
))]
pub(crate) fn pick_left(order: Option<Ordering>) -> Option<bool> {
    match order {
        None => None,
        Some(Ordering::Less) => Some(false),
        Some(Ordering::Equal | Ordering::Greater) => Some(true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admission(order),
))]
pub(crate) fn meets_floor(order: Option<Ordering>) -> Option<bool> {
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(o) = order {
            match o { Ordering::Less | Ordering::Equal | Ordering::Greater => {} }
        }
    }
    pick_left(order)
}
