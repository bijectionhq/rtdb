//! Which bytes of an object are a staged page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A staged page is a whole object, so its bytes run from the start to the length that its reference records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start == 0, out.end == length))]
pub(super) fn page_bytes(length: u64) -> core::ops::Range<u64> {
    0..length
}
