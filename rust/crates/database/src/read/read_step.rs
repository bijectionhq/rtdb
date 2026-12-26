//! When the replica behind a read follows its database no further.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a replica stopped: it ended by itself, or it latched a fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!ended && !faulted),
))]
pub(super) fn follows_no_further(ended: bool, faulted: bool) -> bool {
    ended || faulted
}
