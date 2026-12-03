#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A raw read cannot stand in for the survivor generation published after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_original && 0 < settled && settled <= served),
))]
pub(super) fn covers_closure_floor(same_original: bool, settled: u64, served: u64) -> bool {
    same_original && 0 < settled && settled <= served
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (canonical_start && canonical_end)))]
pub(super) fn admits_readmission_control(canonical_start: bool, canonical_end: bool) -> bool {
    canonical_start && canonical_end
}
