//! Framing of a pool seal carrying the activation, cell, pool and digest.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn seal_width() -> u64 { 4 }

pub open spec fn seal_shape(items: u64) -> bool { items == 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seal_width(),
))]
pub(super) fn seal_items() -> u64 {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seal_shape(items),
))]
pub(super) fn is_seal(items: u64) -> bool {
    items == 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if finished { Some(seal) } else { None },
))]
pub(super) fn finish_seal<T>(finished: bool, seal: T) -> Option<T> {
    if finished { Some(seal) } else { None }
}
