//! Pool position framing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remaining == 0,
))]
pub(crate) fn body_complete(remaining: usize) -> bool {
    remaining == 0
}
