//! Whether a parked root ends the rewind whose end a receipt keeps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a root ends a rewind: it stands at the kept end, and it masks the packet there and no earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_end && last_masking == through))]
pub(super) fn ends_rewind(same_end: bool, last_masking: u64, through: u64) -> bool {
    same_end && last_masking == through
}
