//! The decoder must consume the entire record or report the exact trailing byte count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn end_result(remaining: usize) -> Result<(), usize> {
    if remaining == 0 { Ok(()) } else { Err(remaining) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == end_result(remaining),
))]
pub(super) fn record_end(remaining: usize) -> Result<(), usize> {
    if remaining == 0 { return Ok(()); }
    Err(remaining)
}
