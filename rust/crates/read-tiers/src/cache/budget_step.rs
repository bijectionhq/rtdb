//! How the memory of a node is split between its reads and its decoded pages, and when a refused read asks again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most that decoded pages may take of a budget of `limit` bytes. Reads always have as much again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 2 * out <= limit, limit < 2 * out + 2))]
pub(super) fn decoded_share(limit: usize) -> usize {
    limit / 2
}

/// Whether a refused reservation is worth another try, after `freed` bytes of decoded pages were let go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> freed == 0))]
pub(super) fn tries_again(freed: usize) -> bool {
    freed > 0
}
