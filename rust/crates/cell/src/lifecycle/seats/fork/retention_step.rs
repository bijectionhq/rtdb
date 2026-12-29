//! Fork eligibility under the terminal lease and sealed floor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retention {
    Expired,
    Overlap,
    Retired,
    Retained,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Expired <==> lapsed,
    out is Overlap <==> !lapsed && !before,
    out is Retired <==> !lapsed && before && cut < floor,
    out is Retained <==> !lapsed && before && floor <= cut,
))]
pub(super) fn retention(lapsed: bool, before: bool, cut: u64, floor: u64) -> Retention {
    if lapsed { Retention::Expired }
    else if !before { Retention::Overlap }
    else if cut < floor { Retention::Retired }
    else { Retention::Retained }
}
