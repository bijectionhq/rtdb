//! When a pool still holds segments. Verus area `w21_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One hold is enough to keep a pool from retiring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> listed != 0,
))]
pub(crate) fn holds_any(listed: usize) -> bool {
    listed > 0
}
