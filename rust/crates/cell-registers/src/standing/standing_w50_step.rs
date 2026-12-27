//! Quarantine, epoch retirement and the exact parked extent of a Resume.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: parked_step = RTDB.Cell.Standing.liveStep
pub(super) open spec fn blocks_end_rule(quarantined: bool, seal: bool) -> bool {
    quarantined && seal
}

// lean-link: parked_step = RTDB.Cell.Standing.liveStep
pub(super) open spec fn retire_replaced_rule(prior: u64, replaced: u64) -> u64 {
    if replaced > prior { replaced } else { prior }
}

// lean-link: parked_step = RTDB.Cell.Standing.selectionMatches
pub(super) open spec fn selects_rule(
    same_fence: bool, version: u64, expected_version: u64,
    position: u64, expected_position: u64, verified: u64, held: u64,
) -> bool {
    same_fence && version == expected_version && position == expected_position && verified == held
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == blocks_end_rule(quarantined, seal),
))]
pub(super) fn blocks_end(quarantined: bool, seal: bool) -> bool {
    seal && quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retire_replaced_rule(prior, replaced),
))]
pub(super) fn retire_replaced(prior: u64, replaced: u64) -> u64 {
    if prior < replaced { replaced } else { prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selects_rule(same_fence, version, expected_version, position, expected_position, verified, held),
))]
pub(super) fn selects(
    same_fence: bool, version: u64, expected_version: u64,
    position: u64, expected_position: u64, verified: u64, held: u64,
) -> bool {
    same_fence && position == expected_position && version == expected_version && verified == held
}
