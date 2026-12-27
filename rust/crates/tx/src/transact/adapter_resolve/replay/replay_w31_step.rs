//! What a recorded decision may hold beside the writes that its operations name.
//!
//! `verification/verus/w31_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Something of the record accounts for an effect: a stored row, a tally that is matched on its own, or a check of its kind.
pub open spec fn accounted(writes_row: bool, tally: bool, checked: bool) -> bool {
    writes_row || tally || checked
}
}

/// Whether a submission that only moves fences has no write. Any other one may have some.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (fence_only && writes > 0)))]
pub(super) fn fence_only_fits(fence_only: bool, writes: usize) -> bool {
    !fence_only || writes == 0
}

/// Whether nothing in the check of a record accounts for an effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !accounted(writes_row, tally, checked)))]
pub(super) fn is_stray(writes_row: bool, tally: bool, checked: bool) -> bool {
    !writes_row && !tally && !checked
}
