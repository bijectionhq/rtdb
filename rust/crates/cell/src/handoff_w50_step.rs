//! The installed successor must advance both fences of a staged seat.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn advances(won: u64, head: u64, epoch: u64) -> bool {
    won > head && won > epoch
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (installed && advances(won, head, epoch)),
))]
pub(crate) fn successor(installed: bool, won: u64, head: u64, epoch: u64) -> bool {
    installed && head < won && epoch < won
}
