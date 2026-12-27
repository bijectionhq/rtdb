//! Longest silence over the secondary buckets, before conversion to floating point.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn longest(held: (u64, u32), next: (u64, u32)) -> (u64, u32) {
    if held.0 > next.0 || (held.0 == next.0 && held.1 > next.1) { held } else { next }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == longest(held, next)))]
pub(super) fn longer(held: (u64, u32), next: (u64, u32)) -> (u64, u32) {
    if next.0 > held.0 || (next.0 == held.0 && next.1 >= held.1) { next } else { held }
}
