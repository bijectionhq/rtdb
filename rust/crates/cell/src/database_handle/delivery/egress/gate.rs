//! Pure Verus-verifiable answer-egress admission predicates.
//!
//! `verification/verus/retained_store_delivery` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == (!closed && cutoff_live && grants_live),
))]
pub(super) fn admits_egress(closed: bool, cutoff_live: bool, grants_live: bool) -> bool {
    !closed && cutoff_live && grants_live
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == (!closed && new_live && prior_live),
))]
pub(super) fn admits_restrict(closed: bool, new_live: bool, prior_live: bool) -> bool {
    !closed && new_live && prior_live
}
