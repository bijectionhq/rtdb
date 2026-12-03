#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (authorized && source == base),
))]
pub(crate) fn can_publish(authorized: bool, source: u64, base: u64) -> bool {
    authorized && source == base
}
