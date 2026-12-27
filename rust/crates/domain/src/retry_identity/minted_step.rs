//! The time from which a minted retry key counts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The horizon that a key minted for `horizon` has.
pub open spec fn minted(horizon: i64) -> i64 {
    if horizon >= 0 { horizon } else { 0 }
}

}

/// The horizon of a minted key. One before the epoch is taken as the epoch, which every admission refuses as expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == minted(horizon),
        out >= 0,
))]
pub(super) fn minted_horizon(horizon: i64) -> i64 {
    if horizon < 0 { 0 } else { horizon }
}
