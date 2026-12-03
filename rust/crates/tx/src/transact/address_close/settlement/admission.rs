#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_original && 0 < written <= observed && 0 < generation <= observed && 0 < close < observed),
))]
pub(super) fn admits_presentation(same_original: bool, written: u64, generation: u64, close: u64, observed: u64) -> bool {
    same_original && written > 0 && written <= observed && generation > 0 && generation <= observed
        && close > 0 && close < observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (observed == Some(generation) && deciding == Some(generation)),
))]
pub(super) fn retains_observed_writer(generation: u64, observed: Option<u64>, deciding: Option<u64>) -> bool {
    matches!(observed, Some(writer) if writer == generation) && matches!(deciding, Some(writer) if writer == generation)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version == 1 || (replaying && version == 0))))]
pub(super) fn admits_selection_format(version: u8, replaying: bool) -> bool {
    version == 1 || (replaying && version == 0)
}
