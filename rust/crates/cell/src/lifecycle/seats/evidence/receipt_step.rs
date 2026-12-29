//! Receipt requirements for a parked log and its suspension cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> at == 0,
))]
pub(super) fn has_record(at: u64) -> bool {
    at > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !sealed && (at > 0 || version > 0),
))]
pub(super) fn cut_proven(sealed: bool, at: u64, version: u64) -> bool {
    sealed || (at == 0 && version == 0)
}
