//! A direct conditional head write changes only the annex. A seal
//! and a create-only birth reach separate checks in the register.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        !ended && same_owner && same_feed && same_head
        && next.1 == current.1 && next.0 == current.0 + 1
    ),
))]
pub(super) fn accepts(
    current: (u64, u128),
    next: (u64, u128),
    ended: bool,
    same_owner: bool,
    same_feed: bool,
    same_head: bool,
) -> bool {
    !ended
        && same_owner
        && same_feed
        && same_head
        && next.1 == current.1
        && current.0.checked_add(1) == Some(next.0)
}
