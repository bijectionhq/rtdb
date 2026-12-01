#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (scheduled == retired)))]
pub(super) fn matches_retirement_epoch(scheduled: u64, retired: u64) -> bool {
    scheduled == retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (scheduled == retired && exact_cut && generation_incarnation == stream),
))]
pub(super) fn admits_retirement_readback(
    scheduled: u64, retired: u64, exact_cut: bool, generation_incarnation: u128, stream: u128,
) -> bool {
    matches_retirement_epoch(scheduled, retired) && exact_cut && generation_incarnation == stream
}
