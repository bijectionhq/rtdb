//! The length passed to register validation after a nonempty body chunk.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reported_size(held: usize, chunk: usize) -> Option<i64> {
    if held + chunk <= usize::MAX && held + chunk <= i64::MAX {
        Some((held + chunk) as i64)
    } else {
        None
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires chunk > 0,
    ensures
        out == reported_size(held, chunk),
        out matches Some(size) ==> size > held,
))]
pub(super) fn extended_size(held: usize, chunk: usize) -> Option<i64> {
    if chunk > usize::MAX - held {
        return None;
    }
    let total = held + chunk;
    if total as u128 > i64::MAX as u128 {
        return None;
    }
    Some(total as i64)
}
