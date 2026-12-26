//! When a cell has published grant roots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a version of the stream is a published set. Version zero is the empty predecessor that opens the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= version))]
pub(super) fn is_published(version: u64) -> bool {
    version != 0
}
