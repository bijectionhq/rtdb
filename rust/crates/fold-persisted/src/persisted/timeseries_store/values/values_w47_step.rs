//! A checkpoint cut must include the retained history and the last change of every block.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covers_history(floor: u64, latest: Option<u64>, through: u64) -> bool {
    floor <= through && match latest {
        Some(at) => at <= through,
        None => true,
    }
}

pub(super) open spec fn covers_block(last_change: u64, through: u64) -> bool {
    last_change <= through
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers_history(floor, latest, through)))]
pub(super) fn history_fits(floor: u64, latest: Option<u64>, through: u64) -> bool {
    if floor > through { return false; }
    match latest {
        Some(at) => at <= through,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covers_block(last_change, through)))]
pub(super) fn block_fits(last_change: u64, through: u64) -> bool {
    through >= last_change
}
