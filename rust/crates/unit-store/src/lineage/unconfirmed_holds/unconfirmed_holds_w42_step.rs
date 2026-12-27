//! The effect of handing one fence instance to an ended database's hold record.
//!
//! `verification/verus/w42_a07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Handoff {
    Known,
    Released,
    KeepUnits,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn accepts(known: bool, finalized: bool, action: Handoff) -> bool {
    match action {
        Handoff::Known => known,
        Handoff::Released => !known && finalized,
        Handoff::KeepUnits => !known && !finalized,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures accepts(known, finalized, out)))]
pub(super) fn handoff(known: bool, finalized: bool) -> Handoff {
    if known {
        Handoff::Known
    } else if finalized {
        Handoff::Released
    } else {
        Handoff::KeepUnits
    }
}
