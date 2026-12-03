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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_original && served <= indexed)))]
pub(super) fn admits_raw_basis(same_original: bool, served: u64, indexed: u64) -> bool {
    same_original && served <= indexed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < close && close < observed && observed < floor && selected_with_floor && report_with_floor && digest_matches),
))]
pub(super) fn authenticates_selected_floor(
    close: u64, observed: u64, floor: u64, selected_with_floor: bool, report_with_floor: bool, digest_matches: bool,
) -> bool {
    0 < close && close < observed && observed < floor && selected_with_floor && report_with_floor && digest_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (canonical_start && canonical_end)))]
pub(super) fn admits_readmission_control(canonical_start: bool, canonical_end: bool) -> bool {
    canonical_start && canonical_end
}
