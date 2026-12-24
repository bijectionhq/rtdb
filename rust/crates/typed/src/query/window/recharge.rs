//! What the charge of an operator becomes when one held entry replaces another.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes that are charged before the entry is replaced, and those that are released after.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Recharge {
    pub(super) charged: u64,
    pub(super) released: u64,
}

/// Only the difference moves, so an operator that held `was` bytes for the entry holds `now` bytes for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.charged == 0 || out.released == 0,
        was + out.charged == now + out.released,
))]
pub(super) fn recharge(was: u64, now: u64) -> Recharge {
    if now > was { Recharge { charged: now - was, released: 0 } } else { Recharge { charged: 0, released: was - now } }
}
