#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (remaining == 0)))]
pub(super) fn consumed(remaining: usize) -> bool {
    remaining == 0
}
