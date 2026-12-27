//! Repeated references to one series value must agree on its byte length.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn agrees(recorded: u64, observed: u64) -> bool {
    observed == recorded
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> agrees(recorded, observed)))]
pub(super) fn same_length(recorded: u64, observed: u64) -> bool {
    recorded == observed
}
