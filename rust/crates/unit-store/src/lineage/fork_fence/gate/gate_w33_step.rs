//! When to renew a lease for an eraser and when a renewal has to open a lease first.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::gate_step::Lease;

pub(super) enum EraserAction {
    Read,
    Renew,
    Skip,
}

/// A read cannot rule out a late write whose answer never came.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Read) == (lease is Absent),
        (out is Renew) == super::gate_step::may_stand(lease),
        (out is Skip) == (lease is Ended),
))]
pub(super) fn eraser_action(lease: Lease) -> EraserAction {
    match lease {
        Lease::Absent => EraserAction::Read,
        Lease::Standing | Lease::Unanswered => EraserAction::Renew,
        Lease::Ended => EraserAction::Skip,
    }
}

/// With no local lease, only a live record of this epoch needs renewal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == Some((epoch, false))),
))]
pub(super) fn renew_observed(epoch: u64, observed: Option<(u64, bool)>) -> bool {
    match observed {
        Some((stored_epoch, ended)) => stored_epoch == epoch && !ended,
        None => false,
    }
}

/// Whether a renewal opens a lease before it reads the slot. Only a stored lease that has not ended needs none. One whose last
/// write has no answer is opened again, because nothing says which lease is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(lease is Standing)))]
pub(super) fn must_open(lease: Lease) -> bool {
    match lease {
        Lease::Standing => false,
        Lease::Absent | Lease::Ended | Lease::Unanswered => true,
    }
}
