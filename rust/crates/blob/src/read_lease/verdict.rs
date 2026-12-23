//! What a read under a lease concludes from the time that is left. Verus area `blob_lease`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a lease with `left` nanoseconds still admits a request. At its cutoff it admits none, and from then on the
/// absence of an object says nothing, because its deletion is allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left > 0)))]
pub(super) fn admits(left: u128) -> bool { left > 0 }
