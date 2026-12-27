//! Resume retires every epoch covered by the suspension or the observed head.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retirement(prior: u64, suspension: u64, head: u64) -> u64 {
    let held = if prior > suspension { prior } else { suspension };
    if held > head { held } else { head }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == retirement(prior, suspension, head),
        out >= prior, out >= suspension, out >= head,
        out == prior || out == suspension || out == head,
))]
pub(crate) fn retire_through(prior: u64, suspension: u64, head: u64) -> u64 {
    let retired = if prior < suspension { suspension } else { prior };
    if retired < head { head } else { retired }
}
