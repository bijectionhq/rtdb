//! When the lease of a prepared index holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A lease holds while its stage lives, and only under a label that is not too long.
pub open spec fn leased(label: int, longest: int, live: bool) -> bool { live && label <= longest }

}

/// Whether a lease with a label of `label` bytes holds, where `live` says that its deadline is still to come.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leased(label as int, longest as int, live)))]
pub(super) fn lease_holds(label: usize, longest: usize, live: bool) -> bool {
    label <= longest && live
}
