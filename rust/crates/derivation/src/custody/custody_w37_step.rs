//! Which obligations may still have physical copies to clean up, and which of two failures is told.
//!
//! `verification/verus/w37_c03_steps` mounts this file and `rust/crates/derivation` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The objects that a phase may have left behind.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Debt {
    /// Staging that was neither prepared nor cleaned.
    Unsettled,
    Prepared { staged: bool },
    Clear,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn owed(debt: Debt, same_generation: bool) -> bool {
    match debt {
        Debt::Unsettled => true,
        Debt::Prepared { staged } => staged && same_generation,
        Debt::Clear => false,
    }
}

pub(super) open spec fn first<R>(live: Option<R>, cleanup: Option<R>) -> Option<R> {
    if live is Some { live } else { cleanup }
}

}

/// Whether an observation of the destination leaves copies to clean up. A staged publication is settled by its successor alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed(debt, same_generation)))]
pub(super) fn owes_cleanup(debt: Debt, same_generation: bool) -> bool {
    match debt {
        Debt::Unsettled => true,
        Debt::Prepared { staged } => staged && same_generation,
        Debt::Clear => false,
    }
}

/// The failure that is told. That of the live head comes before that of the cleanup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(live, cleanup)))]
pub(super) fn first_failure<R>(live: Option<R>, cleanup: Option<R>) -> Option<R> {
    match live {
        Some(reason) => Some(reason),
        None => cleanup,
    }
}
